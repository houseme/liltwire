//! Assemble one immutable dispatch table and bind requests to authenticated sessions.
mod actors;

#[cfg(feature = "adapters")]
use crate::adapters::messaging::{PushTarget, PushTargetResolver, PushTransport};
use crate::middleware::{Handler, Hook, Layer, Lifecycle, Middleware, Next, Phase, PlayerInfo};
use crate::{DEADLINE, Failure, PUSH, REPLY, decode, encode, invalid};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::FutureExt;
use liltwire_gateway::{
    authenticated,
    identity::{
        Identity, LoginTicket, PlayerSession, SessionRegistry, TicketPolicy, VerifiedPlayer,
    },
};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    any::Any,
    collections::BTreeMap,
    io,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{broadcast, mpsc},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

/// A nonzero stable ID, a diagnostic name and the two sides of a command.
///
/// [`Client::call`](crate::Client::call) sends the ID and the Postcard request.
/// The peer does not receive the Rust type or [`Self::NAME`]. Keep field order
/// and types compatible on both sides. For an incompatible reply, register
/// a new ID alongside the old one while clients migrate.
pub trait Route {
    /// Stable nonzero wire ID unique within the World.
    const ID: u16;
    /// Unique diagnostic name validated when the route is registered.
    const NAME: &'static str;
    /// Postcard input decoded only after admission checks and middleware.
    type Request: Serialize + DeserializeOwned + Send + 'static;
    /// Postcard result delivered on successful completion of a call.
    type Response: Serialize + DeserializeOwned + Send + 'static;
}

/// A push has a separate ID namespace from request/response routes.
pub trait Event: Serialize + DeserializeOwned {
    /// Nonzero event discriminator in the independent push namespace.
    const ID: u16;
}

type Guard = Box<dyn Fn(&Context) -> Result<(), Failure> + Send + Sync>;
type Verify = Box<dyn Fn(&[u8]) -> io::Result<VerifiedPlayer> + Send + Sync>;
enum Login {
    Credential(Verify),
    Ticket(TicketPolicy),
}

#[derive(Default)]
struct Presence {
    online: BTreeMap<u64, (u64, mpsc::Sender<Bytes>)>,
    // A replaced connection may still be executing after its successor left.
    // Keep a weak entry until the last generation drops its lane.
    lanes: BTreeMap<u64, Weak<tokio::sync::Mutex<()>>>,
    accepting: bool,
    // Count even replaced sessions until their handler and hooks finish.
    active: usize,
}

// No allocation until a filter adds a value. Context clones share the immutable chain.
struct Extension<T: ?Sized = dyn Any + Send + Sync> {
    parent: Option<Arc<Extension>>,
    value: T,
}

/// Authenticated metadata supplied by the World, never by the request payload.
#[derive(Clone)]
pub struct Context {
    /// World-local transport ID, also exposed through [World::subscribe_sessions].
    pub connection: u64,
    /// Issuer-verified identity in ticket mode. A legacy verifier supplies only the player.
    pub identity: Option<Identity>,
    /// Authenticated player that issued this command.
    pub player: u64,
    /// Generation active when dispatch constructed this context.
    pub generation: u64,
    /// Room or service scope authorized by the World.
    pub room: u64,
    /// Client input sequence accepted for this command.
    pub sequence: u64,
    /// Opcode used to select the registered handler.
    pub route: u16,
    /// Registered diagnostic name for this opcode.
    pub route_name: &'static str,
    /// Local dispatch start, including waits for the player lane and World permit.
    pub started_at: Instant,
    extensions: Option<Arc<Extension>>,
    runtime: Weak<Runtime>,
}

impl Context {
    /// Recheck the writer after waiting in a service queue. This is a
    /// point-in-time check. Fence external writes at commit time as well.
    pub fn is_current(&self) -> bool {
        self.runtime.upgrade().is_some_and(|runtime| {
            runtime.registry.online_generation(self.player) == Some(self.generation)
        })
    }

    /// Check the shared account floor and then the local writer generation
    /// after waiting for a queue or external service. This is a sampled check.
    /// A durable effect must still fence its own commit and handle retries.
    #[cfg(feature = "adapters")]
    pub async fn revalidate(&self) -> Result<(), Failure> {
        let world = World(self.runtime.upgrade().ok_or(Failure::Stale)?);
        if let Some(id) = self.identity {
            world
                .check_generation(id)
                .await
                .map_err(|e| match e.kind() {
                    io::ErrorKind::PermissionDenied => Failure::Stale,
                    io::ErrorKind::TimedOut => Failure::Timeout,
                    _ => Failure::Internal,
                })?;
        }
        if world.online_generation(self.player) != Some(self.generation) {
            return Err(Failure::Stale);
        }
        Ok(())
    }

    /// Borrow the nearest value of this type supplied by upstream [Next::run_with].
    /// Lookup walks the command's extensions from newest to oldest.
    pub fn extension<T: Send + Sync + 'static>(&self) -> Option<&T> {
        let mut current = self.extensions.as_deref();
        while let Some(entry) = current {
            if let Some(value) = entry.value.downcast_ref() {
                return Some(value);
            }
            current = entry.parent.as_deref();
        }
        None
    }

    pub(crate) fn with_extension<T: Send + Sync + 'static>(&self, value: T) -> Self {
        Self {
            extensions: Some(Arc::new(Extension {
                value,
                parent: self.extensions.clone(),
            })),
            ..self.clone()
        }
    }

    /// Resolve an authorized audience and enqueue a typed push on its gateways.
    /// Callers choose the scope and authorize every recipient. Success counts
    /// queued deliveries. A failure may follow partial delivery.
    #[cfg(feature = "adapters")]
    pub async fn push_to<E: Event + Sync>(
        &self,
        target: &PushTarget,
        value: &E,
    ) -> Result<usize, Failure> {
        if E::ID == 0 {
            return Err(Failure::Invalid);
        }
        let runtime = self.runtime.upgrade().ok_or(Failure::Stale)?;
        let (bus, resolver) = runtime.app.push.as_ref().ok_or(Failure::Internal)?;
        self.revalidate().await?;
        let payload = encode(value)?;
        bus.push(resolver.as_ref(), target, E::ID, &payload)
            .await
            .map_err(|error| match error.kind() {
                io::ErrorKind::InvalidInput => Failure::Invalid,
                io::ErrorKind::TimedOut => Failure::Timeout,
                io::ErrorKind::WouldBlock => Failure::Busy,
                io::ErrorKind::NotConnected => Failure::Stale,
                _ => Failure::Internal,
            })
    }

    /// Queue a best-effort event to an online player in this World. The game
    /// decides who may receive it. No unbounded waiting on slow subscribers.
    ///
    /// # Errors
    ///
    /// Returns [Failure::Busy] on a full queue and [Failure::Stale] for a
    /// replaced sender or an absent recipient. A successful enqueue supplies
    /// no delivery acknowledgement.
    pub fn push<E: Event>(&self, player: u64, value: &E) -> Result<(), Failure> {
        if E::ID == 0 {
            return Err(Failure::Invalid);
        }
        let body = encode(value)?;
        let mut data = BytesMut::with_capacity(body.len() + 3);
        data.put_u8(PUSH);
        data.put_u16_le(E::ID);
        data.extend_from_slice(&body);
        let runtime = self.runtime.upgrade().ok_or(Failure::Stale)?;
        let peers = runtime.peers.lock().map_err(|_| Failure::Internal)?;
        // Revocation can precede cleanup of the old transport's push queue.
        if runtime.registry.online_generation(self.player) != Some(self.generation) {
            return Err(Failure::Stale);
        }
        let (generation, out) = peers.online.get(&player).ok_or(Failure::Stale)?;
        if runtime.registry.online_generation(player) != Some(*generation) {
            return Err(Failure::Stale);
        }
        out.try_send(data.freeze()).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Failure::Busy,
            mpsc::error::TrySendError::Closed(_) => Failure::Stale,
        })
    }
}

/// A group of routes and lifecycle hooks mounted together during World construction.
pub trait Module {
    /// Populate a temporary registry. Returning an error prevents the entire module from mounting.
    fn register(self, routes: &mut Routes) -> io::Result<()>;
}

struct Registered {
    name: &'static str,
    handler: Handler,
    layers: Vec<Box<dyn Layer>>,
}

/// Registration table populated by modules before the server starts accepting players.
#[derive(Default)]
pub struct Routes {
    entries: BTreeMap<u16, Registered>,
    actors: BTreeMap<&'static str, Arc<actors::Managed>>,
    hooks: Vec<Box<dyn Hook>>,
    pending: Vec<(u16, &'static str, Box<dyn Layer>)>,
}

impl Routes {
    /// Bind a typed request and response pair to a handler, rejecting duplicate IDs and names.
    ///
    /// The World serializes dispatch for one player. Different players can
    /// enter the same handler concurrently. Capture a shared room handle in
    /// the closure and clone it per call if the future needs to own it.
    /// Derive the caller from [`Context::player`]. A handler that needs the
    /// result of a queued mutation should wait for the owner's reply.
    ///
    /// # Errors
    ///
    /// Registration rejects ID zero, blank names and conflicts in this module.
    /// [`WorldBuilder::mount`] checks conflicts across modules. During a call,
    /// malformed Postcard input fails before the handler runs. A reply that cannot be
    /// encoded within 32 KiB returns [`Failure::Internal`] after the handler
    /// has run and does not undo its effects.
    pub fn register<R: Route, F, Fut>(&mut self, handler: F) -> io::Result<()>
    where
        F: Fn(Context, R::Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R::Response, Failure>> + Send + 'static,
    {
        if R::ID == 0 || R::NAME.trim().is_empty() || self.conflict(R::ID, R::NAME) {
            return Err(invalid("empty or conflicting route ID/name"));
        }
        let run: Handler = Box::new(move |ctx, bytes| {
            let request = match decode(&bytes) {
                Ok(value) => value,
                Err(e) => return Box::pin(async move { Err(e) }),
            };
            let result = handler(ctx, request);
            Box::pin(async move { encode(&result.await?).map_err(|_| Failure::Internal) })
        });
        self.entries.insert(
            R::ID,
            Registered {
                name: R::NAME,
                handler: run,
                layers: vec![],
            },
        );
        Ok(())
    }

    /// Install a module's lifecycle at its position in the mount order.
    pub fn lifecycle(&mut self, hook: impl Lifecycle) {
        self.hooks.push(Box::new(hook));
    }

    /// Bind a filter by route ID and name. Checked when building the World.
    pub fn route_middleware<R: Route>(&mut self, layer: impl Middleware) {
        self.pending.push((R::ID, R::NAME, Box::new(layer)));
    }

    fn conflict(&self, id: u16, name: &str) -> bool {
        self.entries.contains_key(&id) || self.entries.values().any(|entry| entry.name == name)
    }
}

/// Assemble routes, admission checks and lifecycle hooks for a single authorization scope.
pub struct WorldBuilder {
    #[cfg(feature = "adapters")]
    versions: Option<Arc<dyn crate::adapters::state::AccountVersionStore>>,
    #[cfg(feature = "adapters")]
    account_recheck: Option<Duration>,
    #[cfg(feature = "moderation")]
    moderation: Option<Arc<crate::moderation::ModerationService>>,
    #[cfg(feature = "adapters")]
    push: Option<(Arc<dyn PushTransport>, Arc<dyn PushTargetResolver>)>,
    routes: Routes,
    guards: Vec<Guard>,
    layers: Vec<Box<dyn Layer>>,
    login: Login,
    idle: Option<Duration>,
    room: u64,
}

impl WorldBuilder {
    fn new(room: u64, login: Login, idle: Option<Duration>) -> Self {
        Self {
            #[cfg(feature = "adapters")]
            versions: None,
            #[cfg(feature = "adapters")]
            account_recheck: None,
            #[cfg(feature = "moderation")]
            moderation: None,
            #[cfg(feature = "adapters")]
            push: None,
            room,
            login,
            idle,
            routes: Routes::default(),
            guards: vec![],
            layers: vec![],
        }
    }

    /// Require a shared generation floor for issuance, login, resume and live activity.
    /// Use [World::issue_checked] for this World and the same store on every gateway.
    #[cfg(feature = "adapters")]
    pub fn account_versions(
        mut self,
        versions: Arc<dyn crate::adapters::state::AccountVersionStore>,
    ) -> io::Result<Self> {
        if !matches!(self.login, Login::Ticket(_)) {
            return Err(invalid("account versions require a ticketed World"));
        }
        self.versions = Some(versions);
        Ok(self)
    }

    /// Recheck the shared generation even on quiet connections. Losing a
    /// control notice cannot keep an idle writer indefinitely. Defaults to
    /// 15 seconds with [Self::account_versions]. Requires that store and an
    /// interval of at least one millisecond. Validated by [Self::build].
    #[cfg(feature = "adapters")]
    pub fn account_recheck_interval(mut self, period: Duration) -> Self {
        self.account_recheck = Some(period);
        self
    }

    /// Check authoritative sanctions before both ticket redemption and resume.
    /// Configure IP checks on the Gateway and device checks at the issuer.
    #[cfg(feature = "moderation")]
    pub fn moderation(
        mut self,
        service: Arc<crate::moderation::ModerationService>,
    ) -> io::Result<Self> {
        if !matches!(self.login, Login::Ticket(_)) {
            return Err(invalid("moderation requires verified ticket identities"));
        }
        self.moderation = Some(service);
        Ok(self)
    }

    /// Enable [Context::push_to] independently of local [Context::push].
    #[cfg(feature = "adapters")]
    pub fn push_transport(
        mut self,
        transport: Arc<dyn PushTransport>,
        resolver: Arc<dyn PushTargetResolver>,
    ) -> Self {
        self.push = Some((transport, resolver));
        self
    }

    /// Close idle clients after this much time without a successful command,
    /// heartbeat or renewal. Push traffic cannot keep an inactive player online.
    /// Validation occurs in [Self::build]. This timeout is independent of
    /// ticket lifetime, transport deadlines and the disconnected seat's grace.
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle = Some(timeout);
        self
    }

    /// Registration is atomic per module. Invalid modules leave no partial routes.
    ///
    /// # Errors
    ///
    /// Propagates [`Module::register`] errors. A module must register at least
    /// one route. Its route IDs, route names and managed actor names must not
    /// collide with earlier mounts. External work performed by the module is
    /// outside this check. Use [`Routes::lifecycle`] for startup work.
    pub fn mount(mut self, module: impl Module) -> io::Result<Self> {
        let mut pending = Routes::default();
        module.register(&mut pending)?;
        if pending.entries.is_empty()
            || pending
                .actors
                .keys()
                .any(|name| self.routes.actors.contains_key(name))
            || pending
                .entries
                .iter()
                .any(|(id, entry)| self.routes.conflict(*id, entry.name))
        {
            return Err(invalid("empty module or conflicting routes or actors"));
        }
        self.routes.actors.append(&mut pending.actors);
        self.routes.entries.append(&mut pending.entries);
        self.routes.hooks.append(&mut pending.hooks);
        self.routes.pending.append(&mut pending.pending);
        Ok(self)
    }

    /// Run a fast authorization or admission check before decoding each command.
    pub fn guard(
        mut self,
        check: impl Fn(&Context) -> Result<(), Failure> + Send + Sync + 'static,
    ) -> Self {
        self.guards.push(Box::new(check));
        self
    }

    /// Install an outer filter. Guards run first, then all global filters,
    /// then route-specific filters, each in registration order.
    pub fn middleware(mut self, layer: impl Middleware) -> Self {
        self.layers.push(Box::new(layer));
        self
    }

    /// Attach a filter to one route. The global filters run first.
    pub fn route_middleware<R: Route>(mut self, layer: impl Middleware) -> Self {
        self.routes.route_middleware::<R>(layer);
        self
    }

    /// Append lifecycle callbacks in startup order. Shutdown unwinds them in reverse.
    pub fn lifecycle(mut self, hook: impl Lifecycle) -> Self {
        self.routes.lifecycle(hook);
        self
    }

    /// Capacity includes disconnected players in the reconnect window.
    ///
    /// A World without lifecycle hooks accepts clients immediately. When
    /// testing a module with hooks, call [`World::start`] before opening a
    /// [local client](World::local_client) and [`World::stop`] after logout.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty route table, a mismatched middleware
    /// binding, a zero scope or capacity, or invalid idle, ticket or grace limits.
    pub fn build(mut self, capacity: usize, grace: Duration) -> io::Result<World> {
        if self.room == 0 || self.routes.entries.is_empty() {
            return Err(invalid(
                "World requires a nonzero room and at least one route",
            ));
        }
        // Resolve after every mount so filters may precede the module they
        // target. Checking the name prevents accidental capture by a reused ID.
        for (id, name, layer) in std::mem::take(&mut self.routes.pending) {
            self.routes
                .entries
                .get_mut(&id)
                .filter(|entry| entry.name == name)
                .ok_or_else(|| invalid("middleware references an unknown or mismatched route"))?
                .layers
                .push(layer);
        }
        if self
            .idle
            .is_some_and(|d| d.is_zero() || tokio::time::Instant::now().checked_add(d).is_none())
        {
            return Err(invalid("invalid session idle timeout"));
        }
        #[cfg(feature = "adapters")]
        if self.account_recheck.is_some_and(|period| {
            self.versions.is_none()
                || period < Duration::from_millis(1)
                || tokio::time::Instant::now().checked_add(period).is_none()
        }) {
            return Err(invalid("invalid account generation recheck policy"));
        }
        let registry = match &self.login {
            Login::Credential(_) => SessionRegistry::new(capacity, grace)?,
            Login::Ticket(policy) => SessionRegistry::ticketed(capacity, grace, *policy)?,
        };
        let accepting = self.routes.hooks.is_empty();
        Ok(World(Arc::new(Runtime {
            app: self,
            registry,
            peers: Mutex::new(Presence {
                accepting,
                ..Default::default()
            }),
            sessions: OnceLock::new(),
            admissions_closed: CancellationToken::new(),
            next_connection: AtomicU64::new(1),
            phase: tokio::sync::Mutex::new(if accepting {
                Phase::Running
            } else {
                Phase::New
            }),
            calls: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            panics: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            execution: tokio::sync::Semaphore::new(64),
        })))
    }
}

struct Runtime {
    app: WorldBuilder,
    admissions_closed: CancellationToken,
    registry: SessionRegistry,
    peers: Mutex<Presence>,
    sessions: OnceLock<broadcast::Sender<SessionEvent>>,
    next_connection: AtomicU64,
    phase: tokio::sync::Mutex<Phase>,
    calls: AtomicU64,
    failed: AtomicU64,
    panics: AtomicU64,
    timeouts: AtomicU64,
    // Global concurrency is independent of player ID distribution.
    execution: tokio::sync::Semaphore,
}

/// Shared application runtime. Clones share player ownership, dispatch lanes and statistics.
#[derive(Clone)]
pub struct World(Arc<Runtime>);

/// A transport has its own lifetime even if another writer takes over the player.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionPhase {
    /// Waiting for the first login or reconnect frame.
    Connected,
    /// Login or resume was admitted.
    Authenticated,
    /// The session task ended, possibly before authentication.
    Closed,
}

/// A local, best-effort notification. Closed retains the authenticated identity
/// and says nothing about other connections, including a newer generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionEvent {
    /// Unique within this World until restart.
    pub connection: u64,
    /// Transition observed for this connection.
    pub phase: SessionPhase,
    /// Set only after successful authentication.
    pub player: Option<PlayerInfo>,
    /// Set only for successful ticket-based authentication.
    pub identity: Option<Identity>,
}

pub(crate) struct Connection<'a> {
    runtime: &'a Runtime,
    event: SessionEvent,
}

impl Connection<'_> {
    fn publish(&self) {
        if let Some(tx) = self.runtime.sessions.get() {
            let _ = tx.send(self.event);
        }
    }
}

impl Drop for Connection<'_> {
    fn drop(&mut self) {
        self.event.phase = SessionPhase::Closed;
        self.publish();
    }
}

/// Point-in-time presence and cumulative command counters for one World.
#[derive(Debug, Clone, Copy)]
pub struct WorldStats {
    /// Players currently registered for pushes, excluding disconnected seats in their grace period.
    pub online: usize,
    /// Dispatch attempts counted before awaiting the command deadline.
    pub calls: u64,
    /// Completed dispatches that returned a failure, including deadline expiry.
    pub failures: u64,
    /// Command-chain unwinds converted into internal failures.
    pub panics: u64,
    /// Dispatch deadline expirations, including time waiting for a lane.
    pub timeouts: u64,
}

pub(crate) struct Player {
    connection: u64,
    session: PlayerSession,
    // Fields drop in declaration order: release this before Online prunes the weak entry.
    lane: Arc<tokio::sync::Mutex<()>>,
    _online: Online,
    pub(crate) events: mpsc::Receiver<Bytes>,
}
impl Player {
    pub(crate) fn current(&self) -> bool {
        self.session.is_current()
    }
    pub(crate) fn logout(self) {
        self.session.logout();
    }
    pub(crate) fn revoked<'a>(
        &self,
        world: &'a World,
    ) -> impl Future<Output = io::Result<()>> + Send + use<'a> {
        let revoked = self.session.revoked();
        #[cfg(feature = "adapters")]
        let identity = self.session.identity();
        async move {
            #[cfg(feature = "adapters")]
            if let Some(id) = identity
                && world.0.app.versions.is_some()
            {
                let period = world
                    .0
                    .app
                    .account_recheck
                    .unwrap_or(Duration::from_secs(15));
                let monitor = async {
                    loop {
                        tokio::time::sleep(period).await;
                        world.check_generation(id).await?;
                    }
                };
                return tokio::select! {
                    () = revoked => Ok(()),
                    result = monitor => result,
                };
            }
            #[cfg(not(feature = "adapters"))]
            let _ = world;
            revoked.await;
            Ok(())
        }
    }
    pub(crate) fn renew_ticket(&mut self, presented: &[u8]) -> io::Result<([u8; 32], u32)> {
        let ttl = self.session.renew_ticket(presented)?;
        Ok((*self.session.ticket(), ttl))
    }
}
struct Online {
    info: Option<PlayerInfo>,
    connected_hooks: usize,
    runtime: Arc<Runtime>,
}
impl Drop for Online {
    fn drop(&mut self) {
        let mut peers = self.runtime.peers.lock().unwrap();
        if let Some(info) = self.info
            && peers
                .lanes
                .get(&info.player)
                .is_some_and(|lane| lane.strong_count() == 0)
        {
            peers.lanes.remove(&info.player);
        }
        if let Some(info) = self.info
            && peers
                .online
                .get(&info.player)
                .is_some_and(|entry| entry.0 == info.generation)
        {
            peers.online.remove(&info.player);
            // Hooks may query presence. Keep this task counted as active until
            // they return, but release the registry lock before calling them.
            drop(peers);
            for hook in self.runtime.app.routes.hooks[..self.connected_hooks]
                .iter()
                .rev()
            {
                // A destructor may already be unwinding a different hook.
                // Always finish the remaining cleanup and release the active count.
                if std::panic::catch_unwind(AssertUnwindSafe(|| hook.disconnected(info))).is_err() {
                    tracing::error!("player disconnect hook panicked");
                }
            }
            peers = self.runtime.peers.lock().unwrap();
        }
        peers.active -= 1;
    }
}

impl World {
    /// The verifier supplies an authorized player ID and the last applied
    /// sequence from trusted state. Never block the runtime in this callback.
    pub fn builder(
        room: u64,
        verify: impl Fn(&[u8]) -> io::Result<VerifiedPlayer> + Send + Sync + 'static,
    ) -> WorldBuilder {
        WorldBuilder::new(room, Login::Credential(Box::new(verify)), None)
    }

    /// Accept only short-lived one-use login grants issued by this World.
    /// The default idle timeout is 90 seconds. All clones share the same
    /// ticket store and revocation floors, which are lost on restart.
    pub fn ticketed(room: u64, policy: TicketPolicy) -> WorldBuilder {
        WorldBuilder::new(room, Login::Ticket(policy), Some(Duration::from_secs(90)))
    }

    /// Verify a complete first frame for [crate::infrastructure::GatewayAdapters].
    /// This read-only check is suitable for a co-located issuer, or on the
    /// trusted issuer side of an authenticated lookup. The World rechecks and
    /// spends the ticket only at final admission.
    ///
    /// # Errors
    ///
    /// Rejects malformed, stale and mismatched login or reconnect frames.
    #[cfg(feature = "adapters")]
    pub fn verify_ticket(&self, frame: &[u8]) -> io::Result<crate::infrastructure::VerifiedLogin> {
        if self.admissions_closed() {
            return Err(io::ErrorKind::NotConnected.into());
        }
        let (player, ticket) = match frame {
            [1, ticket @ ..] if ticket.len() == 32 => (None, ticket),
            [2, rest @ ..] if rest.len() == 40 => (Some((&rest[..8]).get_u64_le()), &rest[8..]),
            _ => return Err(io::ErrorKind::PermissionDenied.into()),
        };
        let (identity, key, expiry) =
            self.0
                .registry
                .inspect_ticket(ticket, self.0.app.room, player)?;
        Ok(crate::infrastructure::VerifiedLogin {
            identity,
            ticket: Some((key, expiry)),
        })
    }

    #[cfg(feature = "identity")]
    pub(crate) fn ticket_room(&self) -> Option<u64> {
        matches!(self.0.app.login, Login::Ticket(_)).then_some(self.0.app.room)
    }

    /// Issue after checking the account, scope, character and room membership.
    /// Pass a trusted applied input watermark. Refuses credential-based Worlds.
    ///
    /// # Errors
    ///
    /// Returns [io::ErrorKind::PermissionDenied] for a mismatched scope or
    /// revoked identity and [io::ErrorKind::WouldBlock] when pending grants
    /// reach capacity. A grant alone does not reserve a player seat.
    pub fn issue_login(&self, identity: Identity, last_sequence: u64) -> io::Result<LoginTicket> {
        #[cfg(feature = "adapters")]
        if self.0.app.versions.is_some() {
            return Err(io::ErrorKind::Unsupported.into());
        }
        self.issue(identity, last_sequence)
    }

    /// Issue a ticket after consulting the configured shared revocation floor.
    pub async fn issue_checked(
        &self,
        identity: Identity,
        last_sequence: u64,
    ) -> io::Result<LoginTicket> {
        #[cfg(feature = "adapters")]
        self.check_generation(identity).await?;
        self.issue(identity, last_sequence)
    }

    fn issue(&self, identity: Identity, last_sequence: u64) -> io::Result<LoginTicket> {
        if self.admissions_closed() {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.0
            .registry
            .issue_login(identity, self.0.app.room, last_sequence)
    }

    /// Raise the account floor in this World. Older grants and disconnected
    /// seats are invalidated and active connections are signalled to close.
    /// Already running effects require the host's own commit-time checks.
    /// The return value counts removed player seats, excluding pending grants.
    /// A lower or equal floor has no effect.
    pub fn revoke_before(&self, account_id: u64, generation: u64) -> io::Result<usize> {
        self.0.registry.revoke_before(account_id, generation)
    }

    pub(crate) fn idle_timeout(&self) -> Option<Duration> {
        self.0.app.idle
    }

    /// Observe future transitions without delaying session tasks. After 256
    /// unread events a receiver may report Lagged. Reconcile with the live
    /// registry before treating a Closed event as a player going offline.
    pub fn subscribe_sessions(&self) -> broadcast::Receiver<SessionEvent> {
        self.0
            .sessions
            .get_or_init(|| broadcast::channel(256).0)
            .subscribe()
    }

    /// Sample the current writer for a player. A disconnected seat is offline.
    pub fn online_generation(&self, player: u64) -> Option<u64> {
        self.0.registry.online_generation(player)
    }

    pub(crate) fn connected(&self) -> io::Result<Connection<'_>> {
        let connection = self
            .0
            .next_connection
            .try_update(Relaxed, Relaxed, |n| n.checked_add(1))
            .map_err(|_| io::Error::other("connection ID exhausted"))?;
        let link = Connection {
            runtime: &self.0,
            event: SessionEvent {
                connection,
                phase: SessionPhase::Connected,
                player: None,
                identity: None,
            },
        };
        link.publish();
        Ok(link)
    }

    /// Start lifecycle hooks once across all clones. No hooks means direct use
    /// remains valid without explicit startup. On failure the World is retired.
    pub async fn start(&self) -> io::Result<()> {
        let mut phase = self.0.phase.lock().await;
        if self.admissions_closed() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if matches!(*phase, Phase::Running) {
            return Ok(());
        }
        if let Err(error) = phase.start(&self.0.app.routes.hooks).await {
            self.close_admissions();
            self.close_pending_actors().await?;
            return Err(error);
        }
        if self.admissions_closed() {
            phase.stop(&self.0.app.routes.hooks).await?;
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.0.peers.lock().unwrap().accepting = true;
        Ok(())
    }

    /// Permanently close new logins, resumes and ticket issuance on every clone.
    /// Pending handshakes wake up immediately. Already admitted players can finish
    /// commands and log out. Call [Self::stop] after they have left.
    pub fn close_admissions(&self) {
        self.0.admissions_closed.cancel();
    }

    /// True once this World has started draining or stopped.
    pub fn admissions_closed(&self) -> bool {
        self.0.admissions_closed.is_cancelled()
    }

    pub(crate) async fn handshake<T>(
        &self,
        operation: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        tokio::select! {
            biased;
            () = self.0.admissions_closed.cancelled() => Err(io::ErrorKind::NotConnected.into()),
            result = timeout(DEADLINE, operation) => result?,
        }
    }

    /// Lifecycle hooks are running, including while existing sessions drain.
    /// Use [Self::is_ready] for current admission availability.
    pub fn is_running(&self) -> bool {
        self.0.peers.lock().unwrap().accepting
    }

    /// Call after draining sessions. If clients remain, returns WouldBlock.
    /// After cancellation call stop again to finish pending cleanup. The
    /// interrupted hook can run again, so its cleanup must tolerate retries.
    pub async fn stop(&self) -> io::Result<()> {
        let mut phase = self.0.phase.lock().await;
        {
            let mut peers = self.0.peers.lock().unwrap();
            if peers.active != 0 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            peers.accepting = false;
        }
        self.close_admissions();
        let pending = self.close_pending_actors().await;
        pending.and(phase.stop(&self.0.app.routes.hooks).await)
    }

    /// Look up a registered command name without scanning the route list.
    pub fn route_name(&self, id: u16) -> Option<&'static str> {
        self.0.app.routes.entries.get(&id).map(|entry| entry.name)
    }

    /// Iterate the installed route IDs and names in ascending ID order.
    pub fn routes(&self) -> impl Iterator<Item = (u16, &'static str)> + '_ {
        self.0
            .app
            .routes
            .entries
            .iter()
            .map(|(&id, entry)| (id, entry.name))
    }

    /// Sample online presence and command totals without synchronizing a whole simulation tick.
    pub fn stats(&self) -> WorldStats {
        WorldStats {
            online: self.0.peers.lock().unwrap().online.len(),
            calls: self.0.calls.load(Relaxed),
            failures: self.0.failed.load(Relaxed),
            panics: self.0.panics.load(Relaxed),
            timeouts: self.0.timeouts.load(Relaxed),
        }
    }

    #[cfg(feature = "adapters")]
    pub(crate) async fn check_generation(&self, id: Identity) -> io::Result<()> {
        if let Some(store) = &self.0.app.versions {
            let floor = timeout(DEADLINE, store.minimum_generation(id.account_id)).await??;
            if id.generation < floor {
                self.revoke_before(id.account_id, floor)?;
                return Err(io::ErrorKind::PermissionDenied.into());
            }
        }
        Ok(())
    }

    #[cfg(feature = "adapters")]
    pub(crate) async fn check_live(&self, player: &Player) -> io::Result<()> {
        if let Some(id) = player.session.identity() {
            self.check_generation(id).await?;
        }
        if !player.current() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    #[cfg(feature = "adapters")]
    pub(crate) async fn check_ticket(&self, login: &[u8]) -> io::Result<()> {
        if self.0.app.versions.is_some() {
            self.check_generation(self.verify_ticket(login)?.identity)
                .await?;
        }
        #[cfg(feature = "moderation")]
        if let Some(service) = &self.0.app.moderation {
            service
                .check_identity(self.verify_ticket(login)?.identity)
                .await?;
        }
        Ok(())
    }

    pub(crate) fn authenticate(
        &self,
        first: Bytes,
        link: &mut Connection<'_>,
    ) -> io::Result<(Player, Bytes)> {
        let app = &self.0.app;
        // A stop must not tear down module resources used by the verifier.
        // No player is visible and no hook is fired until verification succeeds.
        {
            let mut peers = self.0.peers.lock().unwrap();
            if !peers.accepting || self.admissions_closed() || !self.actors_ready() {
                return Err(io::ErrorKind::NotConnected.into());
            }
            peers.active += 1;
        }
        let mut online = Online {
            info: None,
            connected_hooks: 0,
            runtime: self.0.clone(),
        };
        let (session, welcome) = match &app.login {
            Login::Credential(verify) => {
                authenticated::handshake(first, app.room, &self.0.registry, verify)?
            }
            Login::Ticket(_) => authenticated::ticket_handshake(first, app.room, &self.0.registry)?,
        };
        let (tx, events) = mpsc::channel(16);
        let mut peers = self.0.peers.lock().unwrap();
        // A resume on another link may already have won the race between
        // authentication and joining the online map.
        if !session.is_current() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let lane = match peers.lanes.get(&session.player()).and_then(Weak::upgrade) {
            Some(lane) => lane,
            None => {
                let lane = Arc::new(tokio::sync::Mutex::new(()));
                peers.lanes.insert(session.player(), Arc::downgrade(&lane));
                lane
            }
        };
        peers
            .online
            .insert(session.player(), (session.generation(), tx));
        let info = PlayerInfo {
            player: session.player(),
            generation: session.generation(),
            room: session.room(),
        };
        online.info = Some(info);
        drop(peers);
        for hook in &app.routes.hooks {
            if std::panic::catch_unwind(AssertUnwindSafe(|| hook.connected(info))).is_err() {
                // The peer never received its welcome or reconnect credential.
                session.logout();
                return Err(io::Error::other("player connect hook panicked"));
            }
            online.connected_hooks += 1;
        }
        link.event.phase = SessionPhase::Authenticated;
        link.event.identity = session.identity();
        link.event.player = Some(info);
        link.publish();
        Ok((
            Player {
                connection: link.event.connection,
                session,
                lane,
                _online: online,
                events,
            },
            welcome,
        ))
    }

    pub(crate) async fn dispatch(
        &self,
        player: &Player,
        mut data: Bytes,
    ) -> io::Result<(Bytes, bool)> {
        if data.len() < 10 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let started_at = Instant::now();
        let seq = data.get_u64_le();
        let route = data.get_u16_le();
        let session = &player.session;
        // Consume the ID before queuing. A timeout while waiting for another
        // command must not allow this command to run again on reconnect.
        let admitted = session.submit(seq, || Ok(()))?;
        let execute = async {
            if !admitted {
                return Err(Failure::Stale);
            }
            let _guard = player.lane.lock().await;
            let _permit = self
                .0
                .execution
                .acquire()
                .await
                .map_err(|_| Failure::Internal)?;
            // Waiting for an earlier call can span a reconnect. Recheck before
            // running any user guard or dispatching a stale command.
            if !session.is_current() {
                return Err(Failure::Stale);
            }
            #[cfg(feature = "adapters")]
            self.check_live(player).await.map_err(|e| {
                if e.kind() == io::ErrorKind::PermissionDenied {
                    Failure::Stale
                } else {
                    Failure::Busy
                }
            })?;
            let entry = self
                .0
                .app
                .routes
                .entries
                .get(&route)
                .ok_or(Failure::UnknownRoute)?;
            // Only use the registered static name. Never expose a raw frame,
            // connection identity or untrusted opcode as a telemetry label.
            #[cfg(feature = "otlp")]
            {
                let span = tracing::Span::current();
                if span.has_field("dispatch.wait_us") {
                    span.record("route.name", entry.name);
                    span.record("dispatch.wait_us", started_at.elapsed().as_micros() as u64);
                }
            }
            let ctx = Context {
                connection: player.connection,
                identity: session.identity(),
                player: session.player(),
                generation: session.generation(),
                room: session.room(),
                sequence: seq,
                route,
                route_name: entry.name,
                started_at,
                extensions: None,
                runtime: Arc::downgrade(&self.0),
            };
            for guard in &self.0.app.guards {
                guard(&ctx)?;
            }
            let result = Next {
                ctx: &ctx,
                session,
                global: &self.0.app.layers,
                local: &entry.layers,
                handler: &entry.handler,
            }
            .run(data)
            .await?;
            // The account can be revoked while a handler is suspended. Keep
            // the final check inside the same lane and original deadline.
            #[cfg(feature = "adapters")]
            if self.0.app.versions.is_some() {
                ctx.revalidate().await?;
            }
            Ok(result)
        };
        self.0.calls.fetch_add(1, Relaxed);
        let result =
            liltwire_observability::observe(liltwire_observability::Operation::Command, async {
                // Keep the command in its lane and under the same deadline.
                // An unwinding guard, filter or handler fails only this call.
                let result = match timeout(DEADLINE, AssertUnwindSafe(execute).catch_unwind()).await
                {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => {
                        let count = self.0.panics.fetch_add(1, Relaxed).wrapping_add(1);
                        if count.is_power_of_two() {
                            tracing::error!(count, "command handler panicked");
                        }
                        Err(Failure::Internal)
                    }
                    Err(_) => {
                        let count = self.0.timeouts.fetch_add(1, Relaxed).wrapping_add(1);
                        if count.is_power_of_two() {
                            tracing::warn!(count, "command deadline elapsed");
                        }
                        Err(Failure::Timeout)
                    }
                };
                #[cfg(feature = "otlp")]
                if let Err(kind) = &result {
                    tracing::Span::current().record("error.type", tracing::field::debug(kind));
                }
                result
            })
            .await;
        let mut out = BytesMut::with_capacity(12 + result.as_ref().map_or(0, Bytes::len));
        out.put_u8(REPLY);
        out.put_u64_le(seq);
        out.put_u16_le(route);
        let success = result.is_ok();
        match result {
            Ok(body) => {
                out.put_u8(0);
                out.extend_from_slice(&body);
            }
            Err(e) => {
                self.0.failed.fetch_add(1, Relaxed);
                out.put_u8(e as u8);
            }
        }
        Ok((out.freeze(), success))
    }
}
