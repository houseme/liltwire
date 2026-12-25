//! In-process gateway for one service pool. Each session uses one ordered
//! backend stream. Only endpoints speaking [wire] can participate in a move.
//!
//! Start with [Gateway::new] for a static target or [Gateway::with_discovery]
//! for interchangeable instances. Use [Placement] for a particular room.
//! See [routing] for per-region, realm and application route groups.
//! A [Binding] identifies a connection. The optional [authenticated] adapter
//! establishes the player identity separately on a trusted room backend.
//!
//! The registry assumes trusted backends and one gateway owner. Restarting
//! the process discards all session bindings and in-flight handoff decisions.

pub mod admin;
pub mod authenticated;
pub mod discovery;
pub mod identity;
pub mod rollout;
pub mod room;
pub mod routing;
mod session;
pub mod tls;
pub mod wire;

use liltwire::{FrameReader, FrameWriter, TcpConfig, TcpLimits, TcpSession};
use serde::Deserialize;
use session::{Link, Transfer};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    task::JoinSet,
    time::{Instant, timeout_at},
};
use wire::{MAX_TOTAL, Message};

/// Wait for Ctrl+C or, on Unix, SIGTERM. Use this in process entry points
/// to give the server's normal drain and cleanup path a chance to finish.
pub async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            signal = terminate.recv() => signal.ok_or_else(|| io::Error::other("termination signal stream closed")),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

/// One instance of the configured service. Capacity includes reservations.
#[derive(Clone, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Backend {
    /// Dedicated upstream endpoint. Two instance names cannot alias one address.
    pub addr: SocketAddr,
    /// Maximum occupied slots, including in-progress attachments and transfer reservations.
    pub capacity: usize,
}

/// One logical service, its admission target and its compatible instances.
#[derive(Clone, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Logical pool identity. A live reload cannot change this name.
    pub service: String,
    /// Monotonic revision used to reject stale reloads and explicit placements.
    pub revision: u64,
    /// Default destination for new sessions when discovery is disabled.
    pub target: String,
    /// Immutable definitions of all known instances, keyed by backend name.
    pub backends: BTreeMap<String, Backend>,
    /// Total retirement or migration deadline in milliseconds.
    pub window_ms: u64,
    /// Per-session budget from freezing the source through activating the target, in milliseconds.
    pub max_pause_ms: u64,
    /// Maximum number of simultaneous moves in one drain operation.
    pub parallelism: usize,
}

/// Admission policy shared by all transports and route revisions.
/// Each optional per-session rate allows one second of burst capacity.
/// A client exceeding either budget is disconnected before forwarding.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct GatewayLimits {
    /// Includes pending backend attachments. Migration reservations use only
    /// backend capacity, so a full gateway can still evacuate an instance.
    pub max_sessions: usize,
    /// Optional message rate per connection, with up to one second of burst credit.
    pub messages_per_second: Option<u32>,
    /// Counts client payload bytes, excluding framing and gateway control data.
    pub bytes_per_second: Option<u64>,
}

impl Default for GatewayLimits {
    fn default() -> Self {
        Self {
            max_sessions: 5_000,
            messages_per_second: None,
            bytes_per_second: None,
        }
    }
}

impl GatewayLimits {
    /// Reject zero session capacity or zero rates. Omit a rate to disable its limit.
    pub fn validate(&self) -> io::Result<()> {
        if self.max_sessions == 0
            || self.messages_per_second == Some(0)
            || self.bytes_per_second == Some(0)
        {
            return Err(invalid("gateway limits must be positive"));
        }
        Ok(())
    }
}

/// Registry gauges and process-local totals shared by all gateway clones.
/// Traffic counters are sampled independently. They count application payloads
/// accepted into the next queue, without implying network delivery.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GatewayStats {
    /// True once the process has permanently sealed all new admissions.
    pub admissions_closed: bool,
    /// Live registrations including sessions awaiting upstream attachment.
    pub active_sessions: usize,
    /// Current registrations with an outstanding handoff plan.
    pub moving_sessions: usize,
    /// Instances isolated pending reconciliation of ownership or release.
    pub uncertain_backends: usize,
    /// Successful registrations, including any later backend attach failures.
    pub admitted_sessions: u64,
    /// New registrations refused by the gateway or target admission policy.
    pub rejected_sessions: u64,
    /// Registered sessions terminated for client traffic exceeding a budget.
    pub rate_limited_sessions: u64,
    /// Application messages admitted to upstream queues from clients.
    pub client_messages: u64,
    /// Payload bytes corresponding to admitted client messages.
    pub client_bytes: u64,
    /// Application replies admitted to frontend queues.
    pub server_messages: u64,
    /// Payload bytes corresponding to admitted replies.
    pub server_bytes: u64,
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, reason)
}

fn busy(reason: &'static str) -> io::Error {
    io::Error::new(ErrorKind::WouldBlock, reason)
}

impl Config {
    /// Parse and validate a route table as standalone TOML without the runner's outer settings.
    pub fn parse(input: &str) -> io::Result<Self> {
        let config: Self =
            toml::from_str(input).map_err(|e| io::Error::new(ErrorKind::InvalidInput, e))?;
        config.validate()?;
        Ok(config)
    }

    /// Check instance identity, address uniqueness, usable slot counts and migration budgets.
    pub fn validate(&self) -> io::Result<()> {
        if self.service.trim().is_empty()
            || self.revision == 0
            || !self.backends.contains_key(&self.target)
        {
            return Err(invalid("missing service, revision or admission target"));
        }
        if self.parallelism == 0
            || self.max_pause_ms == 0
            || self.max_pause_ms > self.window_ms
            || Instant::now().checked_add(self.window()).is_none()
        {
            return Err(invalid("invalid migration limits"));
        }
        let mut addresses = BTreeSet::new();
        for (name, backend) in &self.backends {
            if name.trim().is_empty()
                || backend.addr.port() == 0
                || backend.addr.ip().is_unspecified()
                || !addresses.insert(backend.addr)
                || !(1..=Semaphore::MAX_PERMITS).contains(&backend.capacity)
            {
                return Err(invalid("invalid backend name, address, alias or capacity"));
            }
        }
        Ok(())
    }

    fn window(&self) -> Duration {
        Duration::from_millis(self.window_ms)
    }
}

/// Process-local connection identity and the current owner generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    /// Local connection identifier that survives a successful handoff.
    pub id: u64,
    /// Current upstream instance name.
    pub backend: String,
    /// Session generation to supply as a precondition for a move.
    pub epoch: u64,
}

/// Trusted host's room placement at a specific routing revision. Resolve the
/// room's authoritative owner before admission, never accept a client-chosen
/// backend name. The game host must still check its lease and membership.
#[derive(Clone, Copy, Debug)]
pub struct Placement<'a> {
    /// Gateway configuration revision against which the host resolved this placement.
    pub revision: u64,
    /// Exact destination required by the application. Pinned sessions cannot
    /// fall back or participate in individual session handoff.
    pub backend: &'a str,
}

struct Entry {
    binding: Binding,
    route: Option<routing::RouteKey>,
    pinned: bool,
    commands: mpsc::Sender<Transfer>,
}

struct BackendSlots {
    permits: Arc<Semaphore>,
    admitted: u64,
}

impl BackendSlots {
    fn new(capacity: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(capacity)),
            admitted: 0,
        }
    }
}

struct Registry {
    config: Config,
    pool: Option<discovery::Pool>,
    routes: Option<routing::WorldRoutes>,
    rollout: Option<rollout::Rollout>,
    next_id: u64,
    admissions_closed: bool,
    rejected_sessions: u64,
    sessions: BTreeMap<u64, Entry>,
    slots: BTreeMap<String, BackendSlots>,
    // Incoming reservations count too. A target cannot itself retire mid-transfer.
    moving: BTreeMap<u64, (String, String)>,
    sealed: BTreeMap<String, Instant>,
    uncertain: BTreeSet<String>,
    watching: BTreeSet<String>,
}

impl Registry {
    fn address(&self, name: &str) -> io::Result<SocketAddr> {
        self.config
            .backends
            .get(name)
            .map(|b| b.addr)
            .ok_or_else(|| invalid("unknown backend"))
    }

    fn reserve(&self, name: &str) -> io::Result<OwnedSemaphorePermit> {
        if self.sealed.contains_key(name) || self.uncertain.contains(name) {
            return Err(busy("backend is not accepting sessions"));
        }
        self.slots
            .get(name)
            .ok_or_else(|| invalid("unknown backend"))?
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| busy("backend is full"))
    }

    // A migration must never serve as a half-open probe.
    fn slot(&self, name: &str) -> io::Result<OwnedSemaphorePermit> {
        self.check_destination(name)?;
        self.reserve(name)
    }
}

struct Inner {
    state: Mutex<Registry>,
    backend_tls: Mutex<Option<Arc<liltwire::tls::TlsClient>>>,
    transport: TcpConfig,
    limits: GatewayLimits,
    rate_limited_sessions: AtomicU64,
    client_messages: AtomicU64,
    client_bytes: AtomicU64,
    server_messages: AtomicU64,
    server_bytes: AtomicU64,
}

/// Cloning a gateway shares its session registry, limits and retirement state.
#[derive(Clone)]
pub struct Gateway(Arc<Inner>);

/// Releases the registration even if its socket task is cancelled.
struct Registration {
    gateway: Gateway,
    id: u64,
    slot: OwnedSemaphorePermit,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut state = self.gateway.lock();
        if let Some(entry) = state.sessions.remove(&self.id)
            && let Some(pool) = &mut state.pool
        {
            pool.cancel_probe(&entry.binding.backend, self.id);
        }
    }
}

// Prepared under one short registry lock. Never wait for I/O with this lock held.
struct Plan {
    gateway: Gateway,
    old: Binding,
    target: String,
    addr: SocketAddr,
    deadline: Instant,
    pause: Duration,
    slot: OwnedSemaphorePermit,
    commands: mpsc::Sender<Transfer>,
    quarantine: Quarantine,
}

// If a transfer future is cancelled, Plan::drop isolates exactly those
// participants whose last state transition is still unconfirmed.
enum Quarantine {
    None,
    Source,
    Both,
}

struct WatchGuard<'a>(&'a Gateway, &'a str);

impl Drop for WatchGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().watching.remove(self.1);
    }
}

impl Drop for Plan {
    fn drop(&mut self) {
        let mut state = self.gateway.lock();
        state.moving.remove(&self.old.id);
        if !matches!(self.quarantine, Quarantine::None) {
            state.uncertain.insert(self.old.backend.clone());
        }
        if matches!(self.quarantine, Quarantine::Both) {
            state.uncertain.insert(self.target.clone());
        }
    }
}

impl Plan {
    // Only the owning session calls this, while the source is frozen and the
    // target has acknowledged the snapshot. No old owner can resume after it.
    fn commit(
        &mut self,
        registration: &mut Registration,
        pause_end: Instant,
        reply: &oneshot::Sender<io::Result<()>>,
    ) -> io::Result<()> {
        let mut state = self.gateway.lock();
        if Instant::now() >= pause_end || reply.is_closed() {
            return Err(ErrorKind::TimedOut.into());
        }
        if state.sealed.contains_key(&self.target) || state.uncertain.contains(&self.target) {
            return Err(busy("target retired during preparation"));
        }
        state.check_destination(&self.target)?;
        state.check_rollout_move(&self.old.backend, &self.target)?;
        let Registry {
            sessions, routes, ..
        } = &mut *state;
        let entry = sessions
            .get_mut(&self.old.id)
            .ok_or_else(|| invalid("session closed"))?;
        if entry.binding != self.old {
            return Err(invalid("stale ownership"));
        }
        entry.check_move(routes.as_ref(), &self.target)?;
        // The plan now holds the old owner's slot until cleanup finishes.
        // The new owner keeps its reserved slot without a release/reacquire gap.
        std::mem::swap(&mut registration.slot, &mut self.slot);
        self.quarantine = Quarantine::Both;
        entry.binding.backend.clone_from(&self.target);
        entry.binding.epoch += 1;
        Ok(())
    }

    async fn run(self) -> io::Result<()> {
        let deadline = self.deadline;
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        let reply = async move {
            let mut link = Link::connect(&self.gateway, self.addr).await?;
            link.send(Message::Reserve {
                id: self.old.id,
                epoch: self.old.epoch + 1,
            })?;
            link.expect(Message::Ready).await?;
            let (tx, rx) = oneshot::channel();
            let sender = self.commands.clone();
            sender
                .try_send(Transfer {
                    plan: self,
                    target: link,
                    reply: tx,
                })
                .map_err(|_| busy("session no longer accepts a transfer"))?;
            rx.await
                .map_err(|_| io::Error::other("session ended during migration"))?
        };
        let outcome = timeout_at(deadline, reply).await?;
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        outcome
    }
}

impl Gateway {
    /// Create a static routing pool with the default shared admission policy.
    pub fn new(config: Config) -> io::Result<Self> {
        Self::with_limits(config, GatewayLimits::default())
    }

    /// Validate both policies and allocate the shared registration and backend slot budgets.
    pub fn with_limits(config: Config, limits: GatewayLimits) -> io::Result<Self> {
        config.validate()?;
        limits.validate()?;
        let slots = config
            .backends
            .iter()
            .map(|(name, b)| (name.clone(), BackendSlots::new(b.capacity)))
            .collect();
        let transport = TcpConfig::plain().with_limits(TcpLimits {
            // Each open or reserved link already holds a bounded backend slot.
            // A separate, smaller default cap would prevent a full pool draining.
            connections: Semaphore::MAX_PERMITS,
            max_frame: MAX_TOTAL,
            write_bytes_per_connection: 2 * MAX_TOTAL,
            ..TcpLimits::default()
        })?;
        Ok(Self(Arc::new(Inner {
            state: Mutex::new(Registry {
                config,
                pool: None,
                routes: None,
                rollout: None,
                slots,
                next_id: 0,
                admissions_closed: false,
                rejected_sessions: 0,
                sessions: BTreeMap::new(),
                moving: BTreeMap::new(),
                sealed: BTreeMap::new(),
                uncertain: BTreeSet::new(),
                watching: BTreeSet::new(),
            }),
            backend_tls: Mutex::new(None),
            transport,
            limits,
            rate_limited_sessions: AtomicU64::new(0),
            client_messages: AtomicU64::new(0),
            client_bytes: AtomicU64::new(0),
            server_messages: AtomicU64::new(0),
            server_bytes: AtomicU64::new(0),
        })))
    }

    /// Require verified TLS for new upstream connections, including migrations.
    /// Install before serving. Replacing the client rotates credentials for
    /// subsequent connections without interrupting established sessions.
    pub fn set_backend_tls(&self, client: liltwire::tls::TlsClient) {
        *self
            .0
            .backend_tls
            .lock()
            .expect("backend TLS lock poisoned") = Some(Arc::new(client));
    }

    /// Connect a trusted backend address under the same transport policy as attach.
    /// The caller must bound the complete connection attempt with a deadline.
    pub async fn connect_backend(&self, addr: SocketAddr) -> io::Result<TcpSession> {
        let tls = self
            .0
            .backend_tls
            .lock()
            .expect("backend TLS lock poisoned")
            .clone();
        let config = self.0.transport.clone();
        match tls {
            Some(client) => client.connect(addr, config).await,
            None => liltwire::Tcp::connect(addr, config).await,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.0.state.lock().expect("gateway registry poisoned")
    }

    /// Copy the current bindings for inspection. They can change before a subsequent move.
    pub fn sessions(&self) -> Vec<Binding> {
        self.lock()
            .sessions
            .values()
            .map(|e| e.binding.clone())
            .collect()
    }

    /// Constant-time snapshot without cloning the session list.
    pub fn stats(&self) -> GatewayStats {
        let state = self.lock();
        GatewayStats {
            admissions_closed: state.admissions_closed,
            active_sessions: state.sessions.len(),
            moving_sessions: state.moving.len(),
            uncertain_backends: state.uncertain.len(),
            admitted_sessions: state.next_id,
            rejected_sessions: state.rejected_sessions,
            rate_limited_sessions: self.0.rate_limited_sessions.load(Relaxed),
            client_messages: self.0.client_messages.load(Relaxed),
            client_bytes: self.0.client_bytes.load(Relaxed),
            server_messages: self.0.server_messages.load(Relaxed),
            server_bytes: self.0.server_bytes.load(Relaxed),
        }
    }

    /// Return a snapshot of the current routes without retaining the registry lock.
    pub fn config(&self) -> Config {
        self.lock().config.clone()
    }

    /// Read the current routing revision without copying the backend table.
    pub fn revision(&self) -> u64 {
        self.lock().config.revision
    }

    /// Permanently stop new registrations across all clones, including after
    /// route reloads. Existing sessions and migrations continue normally.
    pub fn close_admissions(&self) {
        self.lock().admissions_closed = true;
    }

    /// Publish a newer revision atomically. Add new instances under distinct
    /// names. Existing identities, their capacities and addresses remain fixed.
    pub fn reload(&self, config: Config) -> io::Result<()> {
        self.install(config, None, None, None)
    }

    fn install(
        &self,
        config: Config,
        discovery: Option<discovery::Discovery>,
        routes: Option<routing::WorldRoutes>,
        rollout: Option<rollout::Rollout>,
    ) -> io::Result<()> {
        config.validate()?;
        let mut state = self.lock();
        if discovery.is_some() != state.pool.is_some() || routes.is_some() != state.routes.is_some()
        {
            return Err(invalid("cannot change discovery mode on reload"));
        }
        if config.revision <= state.config.revision
            || config.service != state.config.service
            || state.sealed.contains_key(&config.target)
            || state.uncertain.contains(&config.target)
            || state
                .config
                .backends
                .iter()
                .any(|(key, old)| config.backends.get(key) != Some(old))
        {
            return Err(invalid(
                "stale revision, unavailable target or changed backend identity",
            ));
        }
        if let Some(policy) = &rollout {
            state.check_rollout(policy, &config, discovery.as_ref())?;
        }
        for (name, b) in &config.backends {
            state
                .slots
                .entry(name.clone())
                .or_insert_with(|| BackendSlots::new(b.capacity));
        }
        if let (Some(pool), Some(discovery)) = (&mut state.pool, discovery) {
            pool.policy = discovery;
        }
        state.config = config;
        state.routes = routes;
        if rollout.is_some() {
            state.rollout = rollout;
        }
        Ok(())
    }

    /// Relay a host-admitted frontend (plain trusted stream, legacy after KEY,
    /// or TLS). The gateway owns the stream until this future exits.
    pub async fn serve_session(&self, front: TcpSession) -> io::Result<()> {
        self.serve_front(session::Front::Stream(Box::new(front)), None, None)
            .await
    }

    /// Pin an admitted player to the room owner. Never fall back to a different
    /// instance on overload, stale placement or a failed circuit probe.
    pub async fn serve_session_on(
        &self,
        front: TcpSession,
        placement: Placement<'_>,
    ) -> io::Result<()> {
        self.serve_front(
            session::Front::Stream(Box::new(front)),
            None,
            Some(placement),
        )
        .await
    }

    /// Relay message-oriented transports. Each channel item is one application payload.
    pub async fn serve_messages(
        &self,
        incoming: mpsc::Receiver<bytes::Bytes>,
        outgoing: mpsc::Sender<bytes::Bytes>,
    ) -> io::Result<()> {
        self.serve_front(
            session::Front::Messages {
                incoming,
                outgoing,
                attached: None,
            },
            None,
            None,
        )
        .await
    }

    /// Relay an unpinned session and notify the host after the World accepts
    /// Attach. Supply a key only for a scoped gateway. Keep the input channel
    /// empty until admission succeeds. The deadline bounds attachment only.
    /// Dropping the relay releases its slot.
    ///
    /// # Errors
    ///
    /// Routing and attachment errors close the signal without notifying the
    /// host. A dropped signal receiver aborts the relay before forwarding.
    pub async fn serve_messages_with_attach(
        &self,
        incoming: mpsc::Receiver<bytes::Bytes>,
        outgoing: mpsc::Sender<bytes::Bytes>,
        route: Option<routing::RouteKey>,
        deadline: Instant,
        attached: oneshot::Sender<()>,
    ) -> io::Result<()> {
        self.serve_messages_with_placement(incoming, outgoing, route, None, deadline, attached)
            .await
    }

    /// Like [Self::serve_messages_with_attach], with an optional exact selection
    /// from [Self::resolve_account] or a verified reconnect owner. Registration
    /// rechecks placement revision, scope, health and slot availability.
    pub async fn serve_messages_with_placement(
        &self,
        incoming: mpsc::Receiver<bytes::Bytes>,
        outgoing: mpsc::Sender<bytes::Bytes>,
        route: Option<routing::RouteKey>,
        placement: Option<Placement<'_>>,
        deadline: Instant,
        attached: oneshot::Sender<()>,
    ) -> io::Result<()> {
        self.serve_front(
            session::Front::Messages {
                incoming,
                outgoing,
                attached: Some((deadline, attached)),
            },
            route,
            placement,
        )
        .await
    }

    /// Message-transport equivalent of [Gateway::serve_session_on].
    pub async fn serve_messages_on(
        &self,
        incoming: mpsc::Receiver<bytes::Bytes>,
        outgoing: mpsc::Sender<bytes::Bytes>,
        placement: Placement<'_>,
    ) -> io::Result<()> {
        self.serve_front(
            session::Front::Messages {
                incoming,
                outgoing,
                attached: None,
            },
            None,
            Some(placement),
        )
        .await
    }

    async fn serve_front(
        &self,
        front: session::Front,
        route: Option<routing::RouteKey>,
        placement: Option<Placement<'_>>,
    ) -> io::Result<()> {
        let (tx, rx) = mpsc::channel(1);
        let (registration, addr) = {
            let mut state = self.lock();
            let id = state
                .next_id
                .checked_add(1)
                .ok_or_else(|| io::Error::other("id exhaustion"))?;
            let (backend, slot) = if state.admissions_closed {
                Err(busy("gateway admissions closed"))
            } else if state.sessions.len() >= self.0.limits.max_sessions {
                Err(busy("gateway is full"))
            } else {
                state.admit(id, route, placement)
            }
            .inspect_err(|_| state.rejected_sessions = state.rejected_sessions.saturating_add(1))?;
            let addr = state.address(&backend)?;
            state.next_id = id;
            state
                .slots
                .get_mut(&backend)
                .expect("reserved backend")
                .admitted += 1;
            let binding = Binding {
                id,
                epoch: 1,
                backend,
            };
            state.sessions.insert(
                id,
                Entry {
                    binding,
                    route,
                    pinned: placement.is_some(),
                    commands: tx,
                },
            );
            (
                Registration {
                    gateway: self.clone(),
                    id,
                    slot,
                },
                addr,
            )
        };
        // A session measurement spans upstream Attach through relay shutdown.
        // Admission failures have no registered lifetime and are counted separately.
        liltwire_observability::observe(
            liltwire_observability::Operation::Session,
            session::run(registration, front, addr, rx),
        )
        .await
    }

    fn plan(
        &self,
        state: &mut Registry,
        id: u64,
        epoch: u64,
        target: &str,
        deadline: Instant,
        slot: OwnedSemaphorePermit,
    ) -> io::Result<Plan> {
        let entry = state
            .sessions
            .get(&id)
            .ok_or_else(|| invalid("unknown connection"))?;
        if entry.binding.epoch != epoch || epoch == u64::MAX || entry.binding.backend == target {
            return Err(invalid("stale epoch or same backend"));
        }
        entry.check_move(state.routes.as_ref(), target)?;
        state.check_rollout_move(&entry.binding.backend, target)?;
        if state.moving.contains_key(&id) {
            return Err(busy("session already moving"));
        }
        let addr = state.address(target)?;
        state
            .moving
            .insert(id, (entry.binding.backend.clone(), target.into()));
        Ok(Plan {
            gateway: self.clone(),
            old: entry.binding.clone(),
            target: target.into(),
            addr,
            deadline,
            pause: Duration::from_millis(state.config.max_pause_ms),
            slot,
            commands: entry.commands.clone(),
            quarantine: Quarantine::None,
        })
    }

    /// Move one specific connection generation. No reconnect or client KEY
    /// renegotiation is required.
    ///
    /// # Errors
    ///
    /// Rejects pinned or stale bindings and unavailable or out-of-scope
    /// destinations before freezing.
    /// A later error may follow a committed switch. Check [Self::sessions]
    /// and [Self::backend_stats] before deciding on further action.
    pub async fn move_session(&self, id: u64, expected_epoch: u64, target: &str) -> io::Result<()> {
        let plan = {
            let mut state = self.lock();
            let deadline = Instant::now() + state.config.window();
            let slot = state.slot(target)?;
            self.plan(&mut state, id, expected_epoch, target, deadline, slot)?
        };
        plan.run().await
    }

    /// Permanently close source admissions, then transfer all current owners
    /// with fixed parallelism. A repeated request cannot extend the deadline.
    ///
    /// # Errors
    ///
    /// Pinned owners or out-of-scope moves fail before sealing.
    /// Reservation, transfer or deadline failures after sealing leave the
    /// source sealed. Completed moves remain committed. This operation alone
    /// never grants shutdown permission to the backend.
    pub async fn drain(&self, source: &str, target: &str) -> io::Result<usize> {
        let deadline = self.seal(source, target)?;
        self.retire(source, target, deadline).await
    }

    fn seal(&self, source: &str, target: &str) -> io::Result<Instant> {
        let start = Instant::now();
        let mut state = self.lock();
        state.address(source)?;
        state.address(target)?;
        if source == target || state.sealed.contains_key(target) || state.uncertain.contains(target)
        {
            return Err(invalid("unavailable or identical evacuation target"));
        }
        state.check_destination(target)?;
        state.check_rollout_move(source, target)?;
        // A rejected route or pinned owner must not seal its source.
        for entry in state
            .sessions
            .values()
            .filter(|e| e.binding.backend == source)
        {
            entry.check_move(state.routes.as_ref(), target)?;
        }
        let deadline = start + state.config.window();
        let deadline = *state.sealed.entry(source.to_owned()).or_insert(deadline);
        if state.config.target == source {
            state.config.target = target.into();
        }
        Ok(deadline)
    }

    async fn retire(&self, source: &str, target: &str, deadline: Instant) -> io::Result<usize> {
        // Plan::drop takes the registry lock. Drop the lock first, including
        // when preparing a later member of the batch returns an error.
        let mut jobs = Vec::new();
        let parallelism = {
            let mut state = self.lock();
            if state.uncertain.contains(source)
                || state
                    .moving
                    .values()
                    .any(|(a, b)| a == source || b == source)
            {
                return Err(busy("source has an unresolved migration"));
            }
            // Claim the entire batch before starting any cutover.
            let ids: Vec<_> = state
                .sessions
                .values()
                .filter(|e| e.binding.backend == source)
                .map(|e| (e.binding.id, e.binding.epoch))
                .collect();
            let slots = ids
                .iter()
                .map(|_| state.slot(target))
                .collect::<io::Result<Vec<_>>>()?;
            let parallelism = state.config.parallelism;
            jobs.reserve(ids.len());
            for ((id, epoch), slot) in ids.into_iter().zip(slots) {
                jobs.push(self.plan(&mut state, id, epoch, target, deadline, slot)?);
            }
            parallelism
        };
        let count = jobs.len();
        let work = async move {
            let mut tasks = JoinSet::new();
            let mut failure = None;
            let mut remaining = jobs.into_iter();
            loop {
                while tasks.len() < parallelism && failure.is_none() {
                    let Some(job) = remaining.next() else { break };
                    tasks.spawn(job.run());
                }
                let Some(result) = tasks.join_next().await else {
                    break;
                };
                if let Err(err) = result.map_err(io::Error::other).and_then(|r| r) {
                    failure.get_or_insert(err);
                }
            }
            failure.map_or(Ok(()), Err)
        };
        timeout_at(deadline, work).await??;
        let state = self.lock();
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        if state.uncertain.contains(source)
            || state.sessions.values().any(|e| e.binding.backend == source)
            || state
                .moving
                .values()
                .any(|(a, b)| a == source || b == source)
        {
            return Err(busy("source is not empty"));
        }
        Ok(count)
    }

    /// A control stream can only retire its own configured instance. The
    /// transport must be trusted. No client frame can enter this path.
    pub async fn watch_backend(&self, source: &str, target: &str) -> io::Result<usize> {
        let address = {
            let mut state = self.lock();
            let addr = state.address(source)?;
            state.address(target)?;
            if source == target {
                return Err(invalid("target must differ from source"));
            }
            if !state.watching.insert(source.to_owned()) {
                return Err(busy("watcher already registered"));
            }
            addr
        };
        let _watch = WatchGuard(self, source);
        // Send directly on a dedicated control socket, without a background
        // queue that might emit a stop permission after dropping this future.
        let io_timeout = Duration::from_secs(5);
        let tls = self
            .0
            .backend_tls
            .lock()
            .expect("backend TLS lock poisoned")
            .clone();
        if let Some(client) = tls {
            let stream = tokio::time::timeout(io_timeout, client.connect_stream(address)).await??;
            return self.watch_stream(stream, source, target, io_timeout).await;
        }
        let stream =
            tokio::time::timeout(io_timeout, tokio::net::TcpStream::connect(address)).await??;
        stream.set_nodelay(true)?;
        self.watch_stream(stream, source, target, io_timeout).await
    }

    async fn watch_stream(
        &self,
        stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        source: &str,
        target: &str,
        io_timeout: Duration,
    ) -> io::Result<usize> {
        let (read, write) = tokio::io::split(stream);
        let mut reader = FrameReader::new(read, 64, io_timeout)?;
        let mut writer = FrameWriter::new(write, 64, io_timeout)?;
        writer.send(&Message::Watch.encode()?).await?;
        let notice = reader.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
        if Message::decode(notice)? != Message::Drain {
            return Err(invalid("expected drain notice"));
        }
        let deadline = self.seal(source, target)?;
        let count = self.retire(source, target, deadline).await?;
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        timeout_at(deadline, async {
            writer.send(&Message::SafeToStop.encode()?).await?;
            let ack = reader.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
            if Message::decode(ack)? != Message::StopAccepted {
                return Err(invalid("missing stop acknowledgement"));
            }
            io::Result::Ok(())
        })
        .await??;
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        Ok(count)
    }
}
