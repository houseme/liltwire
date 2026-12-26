//! Local development runners. Bind the library entry points to protected
//! sessions for deployment outside a trusted host.
use crate::{
    DEADLINE, LOGOUT, World,
    client::{HEARTBEAT, HEARTBEAT_ACK, RENEW, RENEW_DENIED, RENEWED, ROOM_FULL},
    invalid,
    providers::Source,
};
#[cfg(feature = "adapters")]
use crate::{
    adapters::discovery::{WorldDiscovery, WorldRegistrar, WorldSource, WorldTarget},
    infrastructure::{GatewayAdapters, Registration},
};
use bytes::{BufMut, Bytes, BytesMut};
use liltwire::{Policy, Tcp, TcpConfig, TcpLimits, TcpListener, TcpSession};
use liltwire_gateway::{Backend, Config, Gateway, GatewayLimits, admin, wire::Message};
use serde::Deserialize;
use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{Instant, timeout},
};

const PROBE: &[u8] = b"LWA1/ready";
const READY: &[u8] = b"LWA1/available";

/// Loopback listener addresses and capacity for the development runners.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    /// Client-facing address shared by the monolith and split gateway.
    pub listen: SocketAddr,
    /// Trusted upstream address used for gateway traffic to a standalone World.
    pub world: SocketAddr,
    /// Read-only diagnostics listener for the gateway or monolith.
    pub gateway_admin: SocketAddr,
    /// Read-only diagnostics listener for a standalone World.
    pub world_admin: SocketAddr,
    /// Maximum concurrent service connections, between 1 and 65,535.
    pub capacity: usize,
}

impl AppConfig {
    /// Parse TOML and validate all endpoints before binding any sockets.
    pub fn load(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let config: Self =
            toml::from_str(&text).map_err(|e| io::Error::new(ErrorKind::InvalidInput, e))?;
        config.validate()?;
        Ok(config)
    }

    /// Reject invalid capacity, non-loopback addresses and duplicate fixed endpoints.
    pub fn validate(&self) -> io::Result<()> {
        if !(1..=65535).contains(&self.capacity) {
            return Err(invalid("capacity must be in 1..=65535"));
        }
        let endpoints = [
            self.listen,
            self.world,
            self.gateway_admin,
            self.world_admin,
        ];
        for (i, addr) in endpoints.iter().enumerate() {
            if !addr.ip().is_loopback() || (addr.port() != 0 && endpoints[..i].contains(addr)) {
                return Err(invalid(
                    "development servers require separate loopback addresses",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
enum Service {
    Monolith(World),
    World(World),
    Gateway(Gateway),
}

enum Discovery {
    Snapshot(Source),
    #[cfg(feature = "adapters")]
    Worlds(WorldSource),
}

impl Discovery {
    async fn load(
        &self,
        listen: SocketAddr,
        admin: SocketAddr,
    ) -> io::Result<crate::providers::DiscoverySnapshot> {
        match self {
            Self::Snapshot(source) => {
                let next = source.load(DEADLINE).await?;
                check_backends(&next.routes, listen, admin)?;
                Ok(next)
            }
            #[cfg(feature = "adapters")]
            Self::Worlds(source) => {
                source
                    .load_checked(DEADLINE, |routes| check_backends(routes, listen, admin))
                    .await
            }
        }
    }
}

/// A bound service and its diagnostics listener. Call `run_until` to begin serving.
pub struct Server {
    #[cfg(feature = "adapters")]
    capacity_metrics: Option<crate::capacity::CapacityMetrics>,
    #[cfg(feature = "commerce")]
    resident_monitor: Option<crate::maintenance::ResidentMonitor>,
    listener: TcpListener,
    admin: tokio::net::TcpListener,
    admin_tls: Option<admin::AdminTls>,
    service: Service,
    discovery: Option<Discovery>,
    #[cfg(feature = "adapters")]
    adapters: Option<Arc<GatewayAdapters>>,
    #[cfg(feature = "adapters")]
    registration: Option<Registration>,
    readiness: Vec<Box<dyn Fn() -> bool + Send + Sync>>,
    capacity: usize,
}

impl Server {
    /// Require TLS on the main socket of a monolith, Gateway or World. Set
    /// client_ca in the policy for mandatory mTLS. Load before serving.
    pub fn with_tls(mut self, policy: &liltwire_gateway::tls::ServerTls) -> io::Result<Self> {
        let limit = std::num::NonZeroUsize::new(self.capacity.min(64))
            .ok_or_else(|| invalid("invalid TLS capacity"))?;
        self.listener
            .set_tls(Arc::new(policy.build()?), limit, DEADLINE)?;
        Ok(self)
    }

    /// Protect the separate loopback diagnostics server using a dedicated
    /// server identity and mandatory client certificate verification.
    pub fn with_admin_tls(mut self, policy: &liltwire_gateway::tls::ServerTls) -> io::Result<Self> {
        self.admin_tls = Some(admin::AdminTls::new(policy)?);
        Ok(self)
    }

    /// Add a pre-sampled capacity snapshot to the existing metrics listener.
    #[cfg(feature = "adapters")]
    pub fn with_capacity_metrics(mut self, metrics: crate::capacity::CapacityMetrics) -> Self {
        self.capacity_metrics = Some(metrics);
        self
    }

    /// Export background task health on the existing metrics listener. To
    /// gate admission, also install an explicit [Self::readiness_probe].
    #[cfg(feature = "commerce")]
    pub fn with_resident_monitor(mut self, monitor: crate::maintenance::ResidentMonitor) -> Self {
        self.resident_monitor = Some(monitor);
        self
    }

    /// The same World serves the client directly with no backend socket.
    pub async fn monolith(config: &AppConfig, world: World) -> io::Result<Self> {
        Self::bind(config, Service::Monolith(world)).await
    }

    /// Start a standalone World accepting gateway control frames on a trusted link.
    pub async fn world(config: &AppConfig, world: World) -> io::Result<Self> {
        Self::bind(config, Service::World(world)).await
    }

    /// Bind a gateway that routes new clients to the single configured World.
    pub async fn gateway(config: &AppConfig) -> io::Result<Self> {
        config.validate()?;
        let gateway = Gateway::with_limits(
            Config {
                service: "game".into(),
                revision: 1,
                target: "world".into(),
                backends: [(
                    "world".into(),
                    Backend {
                        addr: config.world,
                        capacity: config.capacity,
                    },
                )]
                .into(),
                window_ms: 10000,
                max_pause_ms: 1000,
                parallelism: 1,
            },
            GatewayLimits {
                max_sessions: config.capacity,
                ..Default::default()
            },
        )?;
        Self::bind(config, Service::Gateway(gateway)).await
    }

    /// Read a full, versioned snapshot before serving. Only interchangeable
    /// backends may be load balanced. Stateful placements use serve_session_on.
    pub async fn gateway_with_source(config: &AppConfig, source: Source) -> io::Result<Self> {
        Self::discovered(config, Discovery::Snapshot(source)).await
    }

    /// Bind a scoped gateway for a trusted service route. Each connection's
    /// region and realm come from the verified login or reconnect identity.
    /// Keep a single target per scope for a process-local ticket issuer.
    /// This runner uses a fixed snapshot. Hosts with live control planes
    /// can apply [Gateway::reload_routes] directly on their own gateway.
    ///
    /// # Errors
    ///
    /// Rejects invalid routes, adapter policies and non-loopback backends.
    #[cfg(feature = "adapters")]
    pub async fn gateway_with_routes(
        config: &AppConfig,
        snapshot: crate::providers::DiscoverySnapshot,
        routes: liltwire_gateway::routing::WorldRoutes,
        route: u16,
        mut adapters: GatewayAdapters,
    ) -> io::Result<Self> {
        config.validate()?;
        check_backends(&snapshot.routes, config.listen, config.gateway_admin)?;
        let gateway = Gateway::with_routes(
            snapshot.routes,
            GatewayLimits {
                max_sessions: config.capacity,
                ..Default::default()
            },
            snapshot.discovery,
            routes,
        )?;
        let server = Self::bind(config, Service::Gateway(gateway.clone())).await?;
        check_backends(
            &gateway.config(),
            server.local_addr()?,
            server.admin_addr()?,
        )?;
        adapters.route = Some(route);
        server.with_gateway_adapters(adapters)
    }

    /// Refresh a pool of interchangeable Worlds from a custom directory.
    /// Development runners only accept loopback addresses.
    #[cfg(feature = "adapters")]
    pub async fn gateway_with_discovery(
        config: &AppConfig,
        discovery: Arc<dyn WorldDiscovery>,
    ) -> io::Result<Self> {
        Self::discovered(
            config,
            Discovery::Worlds(WorldSource::new("game", discovery)?),
        )
        .await
    }

    async fn discovered(config: &AppConfig, source: Discovery) -> io::Result<Self> {
        config.validate()?;
        let snapshot = source.load(config.listen, config.gateway_admin).await?;
        let gateway = snapshot.gateway(GatewayLimits {
            max_sessions: config.capacity,
            ..Default::default()
        })?;
        let mut server = Self::bind(config, Service::Gateway(gateway.clone())).await?;
        check_backends(
            &gateway.config(),
            server.local_addr()?,
            server.admin_addr()?,
        )?;
        server.discovery = Some(source);
        Ok(server)
    }

    /// Require a fast dependency probe for readiness. This leaves liveness unchanged.
    pub fn readiness_probe(mut self, ready: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.readiness.push(Box::new(ready));
        self
    }

    /// Verify each login at the gateway before forwarding it to the World.
    #[cfg(feature = "adapters")]
    pub fn with_gateway_adapters(mut self, adapters: GatewayAdapters) -> io::Result<Self> {
        if !matches!(self.service, Service::Gateway(_)) || self.adapters.is_some() {
            return Err(invalid("a gateway accepts one adapter configuration"));
        }
        adapters.validate()?;
        self.adapters = Some(Arc::new(adapters));
        Ok(self)
    }

    /// Configure verified upstream TLS for probes, admission and handoff.
    /// Configure the World with [Self::with_tls] or use a TLS listener and [World::serve_backend].
    pub fn with_backend_tls(self, client: liltwire::tls::TlsClient) -> io::Result<Self> {
        let Service::Gateway(gateway) = &self.service else {
            return Err(invalid("upstream TLS requires a gateway"));
        };
        gateway.set_backend_tls(client);
        Ok(self)
    }

    /// Attach a sticky account rollout to a fixed, verified gateway and return
    /// a shared control handle for versioned ramps and cutovers. Use trusted
    /// issuers for process-local tickets. Auto-refresh sources own their own
    /// revision sequence and cannot share this control path.
    #[cfg(feature = "adapters")]
    pub fn with_account_rollout(
        mut self,
        policy: liltwire_gateway::rollout::Rollout,
    ) -> io::Result<(Self, Gateway)> {
        let Service::Gateway(gateway) = self.service else {
            return Err(invalid("rollout requires a gateway"));
        };
        if self.adapters.is_none()
            || self.discovery.is_some()
            || policy.by != liltwire_gateway::rollout::SplitBy::Account
        {
            return Err(invalid(
                "account rollout requires verified logins and fixed routes",
            ));
        }
        let gateway = gateway.with_rollout(policy)?;
        self.service = Service::Gateway(gateway.clone());
        Ok((self, gateway))
    }

    /// Register a standalone World after startup. Health checks remain live
    /// during registration. Accept upstream traffic only after the first lease.
    /// Loss of its lease stops the service.
    #[cfg(feature = "adapters")]
    pub fn with_registrar(
        mut self,
        registrar: Arc<dyn WorldRegistrar>,
        world_id: &str,
        ttl: Duration,
        renew_interval: Duration,
    ) -> io::Result<Self> {
        if !matches!(self.service, Service::World(_)) || self.registration.is_some() {
            return Err(invalid("only one registrar per standalone World"));
        }
        let target = WorldTarget {
            world_id: world_id.into(),
            addr: self.local_addr()?,
            capacity: self.capacity,
        };
        target.validate()?;
        crate::adapters::discovery::validate_registration_timing(ttl, renew_interval)?;
        self.registration = Some(Registration {
            registrar,
            target,
            ttl,
            renew_interval,
        });
        Ok(self)
    }

    async fn bind(config: &AppConfig, service: Service) -> io::Result<Self> {
        config.validate()?;
        let (addr, admin) = if matches!(service, Service::World(_)) {
            (config.world, config.world_admin)
        } else {
            (config.listen, config.gateway_admin)
        };
        let limits = TcpLimits {
            connections: config.capacity + 1,
            ..Default::default()
        };
        let listener = Tcp::bind(addr, TcpConfig::plain().with_limits(limits)?).await?;
        let admin = tokio::net::TcpListener::bind(admin).await?;
        Ok(Self {
            listener,
            #[cfg(feature = "adapters")]
            capacity_metrics: None,
            #[cfg(feature = "commerce")]
            resident_monitor: None,
            admin,
            admin_tls: None,
            service,
            discovery: None,
            #[cfg(feature = "adapters")]
            adapters: None,
            #[cfg(feature = "adapters")]
            registration: None,
            readiness: Vec::new(),
            capacity: config.capacity,
        })
    }

    /// Return the actual bound address, including the port selected for a port-zero bind.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
    /// Return the diagnostics address for readiness, health and metrics queries.
    pub fn admin_addr(&self) -> io::Result<SocketAddr> {
        self.admin.local_addr()
    }

    /// Run service hooks and listeners until the stop future resolves.
    /// Signal a clean stop with `Ok(())` to allow up to five seconds for peers
    /// to finish. A stop error cancels connections immediately. Await this
    /// method to completion so module cleanup runs after the sessions exit.
    pub async fn run_until(self, stop: impl Future<Output = io::Result<()>>) -> io::Result<()> {
        let world = match &self.service {
            Service::World(world) | Service::Monolith(world) => {
                world.start().await?;
                Some(world.clone())
            }
            Service::Gateway(_) => None,
        };
        let result = self
            .run(async {
                match &world {
                    Some(world) => tokio::select! {
                        result = stop => result,
                        error = world.actor_exit() => Err(error),
                    },
                    None => stop.await,
                }
            })
            .await;
        // Finish all admitted sessions before unwinding modules, even if the
        // listener failed or the drain deadline forced task cancellation.
        let Some(world) = world else { return result };
        match (result, world.stop().await) {
            (Err(run), Err(cleanup)) => Err(io::Error::new(
                run.kind(),
                format!("server failed ({run}), module shutdown failed ({cleanup})"),
            )),
            (Err(error), _) | (_, Err(error)) => Err(error),
            _ => Ok(()),
        }
    }

    async fn run(self, stop: impl Future<Output = io::Result<()>>) -> io::Result<()> {
        let mut connections = JoinSet::new();
        let remote = match &self.service {
            Service::Gateway(gateway) => Some(gateway.clone()),
            _ => None,
        };
        let listen = self.local_addr()?;
        let admin_addr = self.admin_addr()?;
        #[cfg(feature = "adapters")]
        let mut registering = self.registration.is_some();
        #[cfg(not(feature = "adapters"))]
        let mut registering = false;
        let registered = tokio::sync::Notify::new();
        // Zero means not ready. Gateway readiness belongs to the exact
        // revision probed, even for changes applied through a control clone.
        let ready = Arc::new(AtomicU64::new(u64::from(remote.is_none() && !registering)));
        let check = ready.clone();
        let service = self.service.clone();
        let stats = self.service.clone();
        let readiness = Arc::new(self.readiness);
        let admin = admin::serve_with_policy(
            self.admin,
            self.admin_tls,
            move || {
                let revision = check.load(Relaxed);
                revision != 0
                    && match &service {
                        Service::Gateway(gateway) => gateway.revision() == revision,
                        Service::World(w) | Service::Monolith(w) => w.is_ready(),
                    }
                    && readiness.iter().all(|probe| probe())
            },
            move || {
                let output = match &stats {
                    Service::Gateway(gateway) => gateway.prometheus(),
                    Service::Monolith(w) | Service::World(w) => {
                        let s = w.stats();
                        let mut output = format!(
                            "liltwire_world_online {}\nliltwire_world_commands_total {}\nliltwire_world_failures_total {}\n\
                         liltwire_world_panics_total {}\nliltwire_world_timeouts_total {}\nliltwire_world_admissions_closed {}\n",
                            s.online,
                            s.calls,
                            s.failures,
                            s.panics,
                            s.timeouts,
                            u8::from(w.admissions_closed())
                        );
                        w.append_actor_metrics(&mut output);
                        output
                    }
                };
                #[cfg(feature = "adapters")]
                let mut output = output;
                #[cfg(feature = "adapters")]
                if let Some(metrics) = &self.capacity_metrics {
                    metrics.append_metrics(&mut output);
                }
                #[cfg(feature = "commerce")]
                if let Some(metrics) = &self.resident_monitor {
                    metrics.append_metrics(&mut output);
                }
                output
            },
        );
        let routes_changed = tokio::sync::Notify::new();
        let refresh = async {
            if let (Some(source), Some(gateway)) = (self.discovery, &remote) {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let update = source.load(listen, admin_addr).await.and_then(|next| {
                        let current = gateway.config();
                        if next.routes.service == current.service
                            && next.routes.revision == current.revision
                        {
                            return Ok(());
                        }
                        gateway.reload_discovery(next.routes, next.discovery)?;
                        // A successful probe for the previous revision is stale.
                        ready.store(0, Relaxed);
                        routes_changed.notify_one();
                        Ok(())
                    });
                    if let Err(e) = update {
                        tracing::warn!(kind=?e.kind(),"discovery unchanged");
                    }
                }
            }
            std::future::pending::<()>().await
        };
        #[cfg(feature = "adapters")]
        let route = self.adapters.as_ref().and_then(|options| options.route);
        #[cfg(not(feature = "adapters"))]
        let route = None;
        let probe = async {
            if let Some(gateway) = &remote {
                loop {
                    tokio::select! {
                        biased;
                        () = routes_changed.notified() => continue,
                        () = async {
                            ready.store(probe_pool(gateway, route).await, Relaxed);
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        } => {}
                    }
                }
            }
            std::future::pending::<()>().await
        };
        #[cfg(feature = "adapters")]
        let shutdown = tokio_util::sync::CancellationToken::new();
        #[cfg(feature = "adapters")]
        let worker = crate::infrastructure::supervise(
            self.registration,
            self.adapters.clone(),
            shutdown.clone(),
            &registered,
        );
        #[cfg(not(feature = "adapters"))]
        let worker = std::future::pending::<io::Result<()>>();
        tokio::pin!(stop, admin, probe, refresh, worker);
        let outcome = loop {
            tokio::select! {
                biased;
                result=&mut stop=>break result,
                result=&mut worker=>break result.and(Err(io::Error::other("adapter stopped unexpectedly"))),
                ()=registered.notified(), if registering=>{
                    registering = false;
                    ready.store(1, Relaxed);
                }
                result=&mut admin=>break result,
                ()=&mut probe=>unreachable!(),
                ()=&mut refresh=>unreachable!(),
                Some(result)=connections.join_next()=>{if let Err(e)=result { tracing::warn!(panicked=e.is_panic(), cancelled=e.is_cancelled(), "session task failed") }}
                accepted=self.listener.accept_with_addr(), if !registering && connections.len()<self.capacity=>{
                    let (stream, _peer)=match accepted {
                        Ok(stream)=>stream,
                        Err(e) if self.listener.requires_tls()=>{
                            tracing::debug!(kind=?e.kind(),"TLS connection rejected");
                            if !matches!(e.kind(),ErrorKind::InvalidData|ErrorKind::UnexpectedEof|ErrorKind::TimedOut|ErrorKind::ConnectionReset){
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                            continue;
                        }
                        Err(e)=>break Err(e),
                    };
                    let service=self.service.clone();
                    #[cfg(feature = "adapters")]
                    let adapters=self.adapters.clone().map(|options| (options,shutdown.child_token()));
                    connections.spawn(async move{
                        match service {
                            #[cfg(feature = "adapters")]
                            Service::Gateway(gateway) if let Some((options,cancel)) = adapters => options.serve(&gateway,stream,_peer.ip(),cancel).await,
                            Service::Gateway(gateway)=>gateway.serve_session(stream).await,
                            Service::World(world)=>world.serve_backend(stream).await,
                            Service::Monolith(world)=>world.serve(stream).await,
                        }
                    });
                }
            }
        };
        ready.store(0, Relaxed);
        match &self.service {
            Service::Gateway(gateway) => gateway.close_admissions(),
            Service::World(world) | Service::Monolith(world) => world.close_admissions(),
        }
        drop(self.listener);
        #[cfg(feature = "adapters")]
        shutdown.cancel();
        if let Err(err) = outcome {
            connections.shutdown().await;
            return Err(err);
        }
        let drain = async {
            let sessions = async { while connections.join_next().await.is_some() {} };
            #[cfg(feature = "adapters")]
            {
                let ((), result) = tokio::join!(sessions, worker);
                result
            }
            #[cfg(not(feature = "adapters"))]
            {
                sessions.await;
                io::Result::Ok(())
            }
        };
        let result = tokio::select! {
            result=&mut admin=>result,
            result=timeout(DEADLINE,drain)=>result.map_err(io::Error::from).flatten(),
        };
        connections.shutdown().await;
        result
    }
}

fn check_backends(config: &Config, listen: SocketAddr, admin: SocketAddr) -> io::Result<()> {
    if config.backends.len() > 64
        || config
            .backends
            .values()
            .any(|b| !b.addr.ip().is_loopback() || b.addr == listen || b.addr == admin)
    {
        return Err(invalid(
            "development discovery requires at most 64 separate loopback backends",
        ));
    }
    Ok(())
}

async fn probe_pool(gateway: &Gateway, route: Option<u16>) -> u64 {
    let (revision, addresses) = gateway.probe_targets(route);
    let mut probes = JoinSet::new();
    for addr in addresses {
        let gateway = gateway.clone();
        probes.spawn(async move {
            timeout(Duration::from_millis(500), probe_world(&gateway, addr)).await??;
            io::Result::Ok(addr)
        });
    }
    let mut responsive = std::collections::BTreeSet::new();
    while let Some(probe) = probes.join_next().await {
        if let Ok(Ok(addr)) = probe {
            responsive.insert(addr);
            if gateway.probes_ready(route, revision, &responsive) {
                return revision;
            }
        }
    }
    0
}

async fn probe_world(gateway: &Gateway, addr: SocketAddr) -> io::Result<()> {
    let mut link = gateway.connect_backend(addr).await?;
    link.try_send(Bytes::from_static(PROBE), Policy::Required)?;
    if link.recv().await?.as_deref() != Some(READY) {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(())
}

struct Peer {
    link: TcpSession,
    upstream: bool,
}

impl Peer {
    async fn finish(mut self, reply: Bytes) -> io::Result<()> {
        self.send(reply)?;
        // Let the gateway forward the final reply before backend EOF.
        if self.upstream {
            let _ = timeout(DEADLINE, self.link.recv()).await;
            return Ok(());
        }
        self.link.drain_until(Instant::now() + DEADLINE).await
    }

    fn send(&mut self, body: Bytes) -> io::Result<()> {
        let wire = if self.upstream {
            Message::Data(body).encode()?
        } else {
            body
        };
        self.link.try_send(wire, Policy::Required)?;
        Ok(())
    }

    async fn recv(&mut self) -> io::Result<Option<Message>> {
        let Some(body) = self.link.recv().await? else {
            return Ok(None);
        };
        if !self.upstream {
            return Ok(Some(Message::Data(body)));
        }
        Message::decode(body).map(Some)
    }

    // World state may belong to multiple players. The gateway must resume
    // this connection instead of trying to move just one player's state.
    async fn reject_freeze(&mut self) -> io::Result<()> {
        self.link
            .try_send(Message::Rejected.encode()?, Policy::Required)?;
        if timeout(DEADLINE, self.recv()).await?? != Some(Message::Resume) {
            return Err(ErrorKind::InvalidData.into());
        }
        self.link
            .try_send(Message::Resumed.encode()?, Policy::Required)?;
        Ok(())
    }
}

impl World {
    /// Serve one already protected or trusted, length-framed client session.
    pub async fn serve(&self, link: TcpSession) -> io::Result<()> {
        liltwire_observability::observe(
            liltwire_observability::Operation::Session,
            self.session(Peer {
                link,
                upstream: false,
            }),
        )
        .await
    }

    /// The existing Gateway connects with its versioned Attach/Data protocol.
    pub async fn serve_backend(&self, mut link: TcpSession) -> io::Result<()> {
        let first = self
            .handshake(link.recv())
            .await?
            .ok_or(ErrorKind::UnexpectedEof)?;
        let reply = if !self.is_ready() {
            Message::Rejected.encode()?
        } else if first.as_ref() == PROBE {
            Bytes::from_static(READY)
        } else if let Message::Attach { id, epoch } = Message::decode(first)? {
            use tracing::Instrument;
            link.try_send(Message::Attached.encode()?, Policy::Required)?;
            return liltwire_observability::observe(
                liltwire_observability::Operation::Session,
                self.session(Peer {
                    link,
                    upstream: true,
                })
                .instrument(tracing::debug_span!(
                    "world.upstream",
                    gateway.connection = id,
                    gateway.epoch = epoch
                )),
            )
            .await;
        } else {
            Message::Rejected.encode()?
        };
        link.try_send(reply, Policy::Required)?;
        link.drain_until(Instant::now() + DEADLINE).await
    }

    async fn session(&self, mut peer: Peer) -> io::Result<()> {
        let mut connection = self.connected()?;
        let login = self
            .handshake(async {
                loop {
                    match peer.recv().await? {
                        Some(Message::Data(login)) => {
                            #[cfg(feature = "adapters")]
                            self.check_ticket(&login).await?;
                            return io::Result::Ok(login);
                        }
                        Some(Message::Freeze) => peer.reject_freeze().await?,
                        _ => return Err(ErrorKind::InvalidData.into()),
                    }
                }
            })
            .await?;
        let (mut player, reply) = match self.authenticate(login, &mut connection) {
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                // The retry delay is a hint in milliseconds. It grants no seat
                // and does not extend a pending login ticket.
                let mut reply = BytesMut::with_capacity(5);
                reply.put_u8(ROOM_FULL);
                reply.put_u32_le(1000);
                return peer.finish(reply.freeze()).await;
            }
            result => result?,
        };
        peer.send(reply)?;
        let revoked = player.revoked(self);
        let idle = self.idle_timeout();
        let timer = tokio::time::sleep(idle.unwrap_or_default());
        tokio::pin!(revoked, timer);
        loop {
            let packet = tokio::select! {
                result = &mut revoked => return result,
                () = &mut timer, if idle.is_some() => return Err(ErrorKind::TimedOut.into()),
                packet = peer.recv() => match packet? {
                    None => return Ok(()),
                    Some(Message::Data(packet)) => packet,
                    Some(Message::Freeze) => {
                        peer.reject_freeze().await?;
                        continue;
                    }
                    _ => return Err(ErrorKind::InvalidData.into()),
                },
                event = player.events.recv() => {
                    let Some(event) = event else { return Ok(()) };
                    #[cfg(feature = "adapters")]
                    self.check_live(&player).await?;
                    if !player.current() { return Ok(()) }
                    peer.send(event)?;
                    continue;
                }
            };
            // A scheduled heartbeat cannot revive an expired connection when
            // both the timer and the packet become ready on the same poll.
            if idle.is_some() && Instant::now() >= timer.deadline() {
                return Err(ErrorKind::TimedOut.into());
            }
            if packet.as_ref() == [LOGOUT] {
                player.logout();
                return peer.finish(Bytes::from_static(&[0x83])).await;
            }
            let (response, active) = if packet.as_ref() == HEARTBEAT {
                #[cfg(feature = "adapters")]
                self.check_live(&player).await?;
                (Bytes::from_static(HEARTBEAT_ACK), true)
            } else if let Some(ticket) = packet.strip_prefix(RENEW) {
                #[cfg(feature = "adapters")]
                self.check_live(&player).await?;
                if ticket.len() != 32 {
                    return Err(ErrorKind::InvalidData.into());
                }
                match player.renew_ticket(ticket) {
                    Ok((next, ttl)) => {
                        let mut response = BytesMut::with_capacity(37);
                        response.put_u8(RENEWED);
                        response.put_u32_le(ttl);
                        response.extend_from_slice(&next);
                        (response.freeze(), true)
                    }
                    Err(e) if e.kind() == ErrorKind::PermissionDenied => {
                        (Bytes::from_static(RENEW_DENIED), false)
                    }
                    Err(e) => return Err(e),
                }
            } else {
                self.dispatch(&player, packet).await?
            };
            if !player.current() {
                return Ok(());
            }
            // Only qualifying inbound activity extends this deadline. Pushes
            // bypass this branch so a chatty server cannot keep an idle player alive.
            if active && let Some(idle) = idle {
                timer.as_mut().reset(Instant::now() + idle);
            }
            peer.send(response)?;
        }
    }
}
