//! Optional Gateway and World adapters. Attach these to [crate::Server] before
//! startup. All admission decisions fail closed. The World still authenticates
//! the original frame and owns its local reconnect tickets and input sequences.

use crate::{
    DEADLINE, MAX_BODY, PUSH, SessionPhase,
    adapters::{
        Identity, SessionId,
        admission::{AdmissionController, AdmissionDecision, AdmissionStage},
        discovery::{WorldRegistrar, WorldTarget, run_registration_with_ready},
        messaging::{PushRequest, PushTransport, SessionControl, SessionControlTransport},
        online::{
            DuplicateLoginMode, OnlineAdmission, OnlineAdmissionPolicy, OnlineDirectory,
            SessionLease,
        },
        state::{AccountVersionStore, ReplayStore},
    },
    client::ROOM_FULL,
    invalid,
};
use bytes::{BufMut, Bytes, BytesMut};
use futures_util::future::BoxFuture;
use liltwire::{Policy, TcpSession};
use liltwire_gateway::{Gateway, routing::RouteKey};
use std::{
    collections::HashMap,
    io::{self, ErrorKind},
    net::IpAddr,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{broadcast, mpsc, oneshot},
    time::{Instant, sleep_until, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;

/// Trusted result of validating a login or reconnect frame.
pub struct VerifiedLogin {
    /// The authorized account, character, region, realm and revocation generation.
    pub identity: Identity,
    /// Stable, unique ticket ID and authenticated absolute expiry. Required when
    /// a replay store is installed. Never use raw credentials as the ID.
    pub ticket: Option<(String, SystemTime)>,
}

/// A best-effort transition for a single gateway connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GatewayEvent {
    /// Fresh even on a reconnect.
    pub session_id: SessionId,
    /// Connected, authenticated or closed.
    pub phase: SessionPhase,
    /// Retained at close only if the World confirmed login.
    pub identity: Option<Identity>,
}

struct Peer {
    identity: Identity,
    cancel: CancellationToken,
    pushes: mpsc::Sender<PushRequest>,
}

/// Independent capability slots for one gateway replica. Keep the same policy
/// across replicas of a realm. Each replica needs a distinct gateway ID.
pub struct GatewayAdapters {
    gateway_id: String,
    pub(crate) route: Option<u16>,
    verify: Box<dyn Fn(Bytes) -> BoxFuture<'static, io::Result<VerifiedLogin>> + Send + Sync>,
    peers: Mutex<HashMap<SessionId, Peer>>,
    events: OnceLock<broadcast::Sender<GatewayEvent>>,
    /// Evaluated in order on the peer IP, then again on the authenticated identity.
    pub admission: Vec<Arc<dyn AdmissionController>>,
    /// Minimum account versions checked at login and on every renewal interval.
    pub versions: Option<Arc<dyn AccountVersionStore>>,
    /// Shared single-use tickets. The store must support release on a full realm.
    pub replay: Option<Arc<dyn ReplayStore>>,
    /// Atomic admission, live leases and duplicate login fencing.
    pub directory: Option<Arc<dyn OnlineDirectory>>,
    /// Defaults to rejection. Replacing a connection also requires a control bus.
    pub duplicate: DuplicateLoginMode,
    /// Optional hard connection limits indexed by (region, realm).
    pub realm_capacity: HashMap<(u32, u32), usize>,
    /// Whole milliseconds between 1 ms and 365 days.
    pub lease_ttl: Duration,
    /// Poll versions and renew ownership before the lease expires.
    pub renew_interval: Duration,
    /// Incoming application events for this replica.
    pub push: Option<Arc<dyn PushTransport>>,
    /// Incoming session kicks and version revocations, plus outgoing kicks.
    pub control: Option<Arc<dyn SessionControlTransport>>,
}

impl GatewayAdapters {
    /// Supply a verifier for the complete first frame, including the login (1)
    /// or resume (2) tag. Authenticate both purposes against trusted state, or
    /// reject the unsupported one. Never authorize the cleartext player ID alone.
    /// The verifier must not consume or log the ticket.
    pub fn new<F>(gateway_id: &str, verify: impl Fn(Bytes) -> F + Send + Sync + 'static) -> Self
    where
        F: Future<Output = io::Result<VerifiedLogin>> + Send + 'static,
    {
        Self {
            gateway_id: gateway_id.into(),
            route: None,
            verify: Box::new(move |frame| Box::pin(verify(frame))),
            peers: Mutex::default(),
            events: OnceLock::new(),
            admission: Vec::new(),
            versions: None,
            replay: None,
            directory: None,
            duplicate: DuplicateLoginMode::RejectNew,
            realm_capacity: HashMap::new(),
            lease_ttl: Duration::from_secs(45),
            renew_interval: Duration::from_secs(15),
            push: None,
            control: None,
        }
    }

    /// Subscribe before binding. Reconcile lagged receivers with the directory.
    pub fn subscribe_sessions(&self) -> broadcast::Receiver<GatewayEvent> {
        self.events
            .get_or_init(|| broadcast::channel(256).0)
            .subscribe()
    }

    pub(crate) fn validate(&self) -> io::Result<()> {
        if !(1..=64).contains(&self.gateway_id.len())
            || !self
                .gateway_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || self.renew_interval < Duration::from_millis(1)
            || self.renew_interval >= self.lease_ttl
            || self.lease_ttl > Duration::from_secs(365 * 86400)
            || !self.lease_ttl.subsec_nanos().is_multiple_of(1_000_000)
            || self.realm_capacity.iter().any(|(&(region, realm), &cap)| {
                region == 0 || realm == 0 || !(1..=u32::MAX as usize).contains(&cap)
            })
            || (!self.realm_capacity.is_empty() && self.directory.is_none())
            || (self.duplicate == DuplicateLoginMode::KickExisting
                && (self.directory.is_none() || self.control.is_none()))
        {
            return Err(invalid(
                "invalid gateway ID, lease, capacity or duplicate login policy",
            ));
        }
        Ok(())
    }

    fn deliver(&self, request: PushRequest) -> io::Result<()> {
        if request.event_id == 0 || request.payload.len() > MAX_BODY {
            return Err(ErrorKind::InvalidData.into());
        }
        let peers = self.peers.lock().expect("gateway peers poisoned");
        if let Some(peer) = peers.get(&request.session_id)
            && peer.pushes.try_send(request).is_err()
        {
            // One slow connection must not stop the shared subscriber.
            peer.cancel.cancel();
        }
        Ok(())
    }

    fn control(&self, command: SessionControl) -> io::Result<()> {
        let peers = self.peers.lock().expect("gateway peers poisoned");
        match command {
            SessionControl::Kick { session_id } => {
                if let Some(peer) = peers.get(&session_id) {
                    peer.cancel.cancel();
                }
            }
            SessionControl::Revoke {
                account_id,
                min_generation,
            } => {
                for peer in peers.values() {
                    if peer.identity.account_id == account_id
                        && peer.identity.generation < min_generation
                    {
                        peer.cancel.cancel();
                    }
                }
            }
        }
        Ok(())
    }

    async fn subscribe(&self, shutdown: CancellationToken) -> io::Result<()> {
        let pushes = async {
            if let Some(bus) = &self.push {
                bus.subscribe_push(&self.gateway_id, shutdown.clone(), &|msg| self.deliver(msg))
                    .await?;
                if !shutdown.is_cancelled() {
                    return Err(io::Error::other("push subscriber stopped unexpectedly"));
                }
            } else {
                shutdown.cancelled().await;
            }
            Ok(())
        };
        let controls = async {
            if let Some(bus) = &self.control {
                bus.subscribe_control(&self.gateway_id, shutdown.clone(), &|cmd| self.control(cmd))
                    .await?;
                if !shutdown.is_cancelled() {
                    return Err(io::Error::other("control subscriber stopped unexpectedly"));
                }
            } else {
                shutdown.cancelled().await;
            }
            Ok(())
        };
        tokio::try_join!(pushes, controls)?;
        Ok(())
    }

    async fn check(&self, stage: AdmissionStage) -> io::Result<()> {
        for controller in &self.admission {
            if !matches!(controller.check(stage).await?, AdmissionDecision::Allow) {
                return Err(ErrorKind::PermissionDenied.into());
            }
        }
        Ok(())
    }

    async fn current(&self, id: Identity) -> io::Result<()> {
        if let Some(store) = &self.versions
            && store.minimum_generation(id.account_id).await? > id.generation
        {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    async fn release(&self, login: &VerifiedLogin, owner: SessionId) -> io::Result<()> {
        if let (Some(store), Some((id, expiry))) = (&self.replay, &login.ticket) {
            store.release(id, *expiry, owner).await?;
        }
        Ok(())
    }

    async fn verify_login(
        &self,
        gateway: &Gateway,
        front: &mut TcpSession,
        peer: IpAddr,
        owner: SessionId,
    ) -> io::Result<(Bytes, VerifiedLogin, Option<RouteKey>)> {
        self.check(AdmissionStage::Connect(peer)).await?;
        let frame = front.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
        if !matches!(
            (frame.first(), frame.len()),
            (Some(1), 2..=4097) | (Some(2), 41)
        ) {
            return Err(ErrorKind::InvalidData.into());
        }
        let login = (self.verify)(frame.clone()).await?;
        login.identity.validate()?;
        if frame[0] == 2 && frame[1..9] != login.identity.user_id.to_le_bytes() {
            return Err(ErrorKind::PermissionDenied.into());
        }
        self.check(AdmissionStage::Authenticated(login.identity))
            .await?;
        self.current(login.identity).await?;
        let key = self.route.map(|route| RouteKey {
            region_id: login.identity.region_id,
            realm_id: login.identity.realm_id,
            route,
        });
        gateway.check_admission(key)?;
        if let Some(store) = &self.replay {
            let (id, expiry) = login.ticket.as_ref().ok_or(ErrorKind::PermissionDenied)?;
            if !store.reserve_for(id, *expiry, owner).await? {
                return Err(ErrorKind::PermissionDenied.into());
            }
        }
        Ok((frame, login, key))
    }

    // Start each deadline before the request: network delay consumes the lease.
    async fn maintain(
        &self,
        id: Identity,
        lease: &mut Option<SessionLease>,
        mut sent: Instant,
    ) -> io::Result<()> {
        loop {
            sleep_until(sent + self.renew_interval).await;
            let deadline = sent + self.lease_ttl;
            sent = Instant::now();
            if sent >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
            timeout_at(deadline, async {
                self.current(id).await?;
                if let (Some(directory), Some(lease)) = (&self.directory, lease.as_mut()) {
                    *lease = directory
                        .renew(lease, self.lease_ttl)
                        .await?
                        .ok_or(ErrorKind::PermissionDenied)?;
                }
                io::Result::Ok(())
            })
            .await??;
            if Instant::now() >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
        }
    }

    /// Serve a host-protected stream using the same Gateway relay as the
    /// development server. Supervision of push and control requires a bound server.
    pub(crate) async fn serve(
        &self,
        gateway: &Gateway,
        mut front: TcpSession,
        peer: IpAddr,
        cancel: CancellationToken,
    ) -> io::Result<()> {
        let session_id = SessionId::new_v4();
        let mut connection = Connection {
            gateway: self,
            login_deadline: Instant::now() + DEADLINE,
            event: GatewayEvent {
                session_id,
                phase: SessionPhase::Connected,
                identity: None,
            },
        };
        connection.publish();
        let (frame, login, route) = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            login = timeout_at(connection.login_deadline, self.verify_login(gateway, &mut front, peer, session_id)) => login??,
        };
        let id = login.identity;
        // A preflight cannot reserve the last slot or prove reachability.
        // Wait for Attach before displacing any writer. No login bytes have
        // entered the relay yet, so a failed attach can release this attempt.
        let (incoming, rx) = mpsc::channel(16);
        let (tx, outgoing) = mpsc::channel(16);
        let (signal, attached) = oneshot::channel();
        let mut upstream = Box::pin(gateway.serve_messages_with_attach(
            rx,
            tx,
            route,
            connection.login_deadline,
            signal,
        ));
        let admission = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(ErrorKind::Interrupted.into()),
            result = &mut upstream => result.and(Err(ErrorKind::UnexpectedEof.into())),
            result = attached => result.map_err(|_| io::Error::from(ErrorKind::UnexpectedEof)),
        };
        if let Err(error) = admission {
            drop(upstream);
            timeout(DEADLINE, self.release(&login, session_id)).await??;
            return Err(error);
        }
        let (pushes, events) = mpsc::channel(16);
        self.peers.lock().expect("gateway peers poisoned").insert(
            session_id,
            Peer {
                identity: id,
                cancel: cancel.clone(),
                pushes,
            },
        );
        // Reserve before any destructive replacement. Only roll back on an
        // explicit refusal. An interrupted acquire may already have committed.
        let sent = Instant::now();
        let mut lease = None;
        let mut displaced = Vec::new();
        if let Some(directory) = &self.directory {
            let policy = OnlineAdmissionPolicy {
                duplicate: self.duplicate,
                realm_capacity: self
                    .realm_capacity
                    .get(&(id.region_id, id.realm_id))
                    .copied(),
            };
            let result = timeout_at(
                (sent + self.lease_ttl).min(connection.login_deadline),
                directory.acquire(session_id, &self.gateway_id, id, self.lease_ttl, policy),
            )
            .await??;
            match result {
                OnlineAdmission::Duplicate => {
                    drop(upstream);
                    timeout(DEADLINE, self.release(&login, session_id)).await??;
                    return Err(ErrorKind::AlreadyExists.into());
                }
                OnlineAdmission::RealmFull { retry_after } => {
                    drop(upstream);
                    timeout(DEADLINE, self.release(&login, session_id)).await??;
                    let mut reply = BytesMut::with_capacity(5);
                    reply.put_u8(ROOM_FULL);
                    reply.put_u32_le(retry_after.as_millis().clamp(1, u32::MAX as u128) as u32);
                    front.try_send(reply.freeze(), Policy::Required)?;
                    return front.drain_until(Instant::now() + DEADLINE).await;
                }
                OnlineAdmission::Accepted {
                    lease: active,
                    displaced: previous,
                } => {
                    lease = Some(active);
                    displaced = previous;
                }
            }
        }
        let result = tokio::select! {
            biased;
            () = cancel.cancelled() => Ok(()),
            result = self.maintain(id, &mut lease, sent) => result,
            // Drop the backend slot before waiting on directory cleanup.
            result = upstream => result,
            result = connection.relay(front, frame, login, (incoming, outgoing), displaced, events) => result,
        };
        if let (Some(directory), Some(lease)) = (&self.directory, lease) {
            timeout(DEADLINE, directory.unregister(&lease)).await??;
        }
        result
    }
}

struct Connection<'a> {
    gateway: &'a GatewayAdapters,
    login_deadline: Instant,
    event: GatewayEvent,
}

impl Connection<'_> {
    // Wait for the World to confirm the same player before forwarding commands
    // or queued pushes. Both sides stop when the session loses its lease.
    async fn relay(
        &mut self,
        mut front: TcpSession,
        frame: Bytes,
        login: VerifiedLogin,
        (incoming, mut outgoing): (mpsc::Sender<Bytes>, mpsc::Receiver<Bytes>),
        displaced: Vec<SessionLease>,
        mut events: mpsc::Receiver<PushRequest>,
    ) -> io::Result<()> {
        let session_id = self.event.session_id;
        let id = login.identity;
        let welcome = timeout_at(self.login_deadline, async {
            if Instant::now() >= self.login_deadline {
                return Err(ErrorKind::TimedOut.into());
            }
            if let Some(bus) = &self.gateway.control {
                for old in displaced {
                    bus.send_control(
                        &old.gateway_id,
                        SessionControl::Kick {
                            session_id: old.session_id,
                        },
                    )
                    .await?;
                }
            }
            incoming
                .try_send(frame)
                .map_err(|_| ErrorKind::BrokenPipe)?;
            let reply: Bytes = outgoing.recv().await.ok_or(ErrorKind::UnexpectedEof)?;
            if reply.len() == 5 && reply[0] == ROOM_FULL {
                self.gateway.release(&login, session_id).await?;
                return Ok(reply);
            }
            if !matches!(reply.len(), 65 | 69)
                || reply[0] != 0x81
                || reply[1..9] != id.user_id.to_le_bytes()
            {
                return Err(io::Error::from(ErrorKind::PermissionDenied));
            }
            self.gateway.current(id).await?;
            if let Some(directory) = &self.gateway.directory
                && !directory.session(session_id).await?.is_some_and(|lease| {
                    lease.identity == id && lease.gateway_id == self.gateway.gateway_id
                })
            {
                return Err(ErrorKind::PermissionDenied.into());
            }
            self.event.identity = Some(id);
            self.event.phase = SessionPhase::Authenticated;
            self.publish();
            Ok(reply)
        })
        .await??;
        let refused = welcome[0] == ROOM_FULL;
        front.try_send(welcome, Policy::Required)?;
        if refused {
            return front.drain_until(Instant::now() + DEADLINE).await;
        }
        loop {
            tokio::select! {
                frame=front.recv()=>match frame? {
                    Some(body)=>incoming.try_send(body).map_err(|_|ErrorKind::WouldBlock)?,
                    None=>return Ok(()),
                },
                reply=outgoing.recv()=>{
                    front.try_send(reply.ok_or(ErrorKind::UnexpectedEof)?,Policy::Required)?;
                }
                Some(push)=events.recv()=>{
                    let mut packet=BytesMut::with_capacity(3+push.payload.len());
                    packet.put_u8(PUSH);
                    packet.put_u16_le(push.event_id);
                    packet.extend_from_slice(&push.payload);
                    front.try_send(packet.freeze(),Policy::Required)?;
                }
            }
        }
    }

    fn publish(&self) {
        if let Some(tx) = self.gateway.events.get() {
            let _ = tx.send(self.event);
        }
    }
}

impl Drop for Connection<'_> {
    fn drop(&mut self) {
        self.gateway
            .peers
            .lock()
            .expect("gateway peers poisoned")
            .remove(&self.event.session_id);
        self.event.phase = SessionPhase::Closed;
        self.publish();
    }
}

pub(crate) struct Registration {
    pub registrar: Arc<dyn WorldRegistrar>,
    pub target: WorldTarget,
    pub ttl: Duration,
    pub renew_interval: Duration,
}

pub(crate) async fn supervise(
    registration: Option<Registration>,
    adapters: Option<Arc<GatewayAdapters>>,
    shutdown: CancellationToken,
    registered: &tokio::sync::Notify,
) -> io::Result<()> {
    if let Some(r) = registration {
        run_registration_with_ready(
            r.registrar.as_ref(),
            r.target,
            r.ttl,
            r.renew_interval,
            shutdown,
            || registered.notify_one(),
        )
        .await
    } else if let Some(options) = adapters {
        options.subscribe(shutdown).await
    } else {
        shutdown.cancelled().await;
        Ok(())
    }
}
