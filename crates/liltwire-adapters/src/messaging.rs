//! Directed pushes, session control and best-effort cache invalidation.
//!
//! Use one active subscriber per gateway ID and transport. Subscribers own no
//! background tasks. Run them until shutdown and recheck the exact session ID
//! at dispatch. A queued push never confers authorization to read game data.
//! Invalidation may be lost. Reload durable state after a gap or reconnect.

use crate::{
    SessionId,
    online::{OnlineDirectory, SessionLease, validate_group},
    valid_name,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    io::{self, ErrorKind},
    sync::{Arc, Mutex},
};
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;

#[cfg(feature = "redis")]
mod streams;
#[cfg(feature = "redis")]
pub use streams::{RedisBus, StreamConfig, SubscriptionStats};

/// Matches the application event payload budget before framing.
const MAX_PAYLOAD: usize = 32 * 1024;

/// Fast synchronous sink. Return success for duplicates and stale sessions.
/// An error leaves a Redis stream entry pending for redelivery. An in-process
/// or invalidation handler error stops that ephemeral subscription.
pub type Handler<'a, T> = dyn Fn(T) -> io::Result<()> + Send + Sync + 'a;

/// A single resolved delivery. Include application deduplication data in
/// the payload whenever duplicate delivery would matter.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushRequest {
    /// The exact session eligible for this event.
    pub session_id: SessionId,
    /// Nonzero event ID in the application push namespace.
    pub event_id: u16,
    /// Encoded event, up to 32 KiB.
    pub payload: Vec<u8>,
}

impl fmt::Debug for PushRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PushRequest")
            .field("session_id", &self.session_id)
            .field("event_id", &self.event_id)
            .field("payload_len", &self.payload.len())
            .finish()
    }
}

/// A control message for one gateway. Both variants are idempotent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionControl {
    /// Disconnect only this lease.
    Kick {
        /// A replacement session must have a different ID.
        session_id: SessionId,
    },
    /// Disconnect sessions that predate an account generation increase.
    Revoke {
        /// Account to recheck.
        account_id: u64,
        /// First generation still valid.
        min_generation: u64,
    },
}

/// Publish after a committed write. Subscribers filter namespaces and may
/// suppress their own source ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Invalidation {
    /// Cache namespace or schema version.
    pub namespace: String,
    /// Stable publisher identifier.
    pub source: String,
    /// Player to evict or reload.
    pub user_id: u64,
}

fn require(valid: bool) -> io::Result<()> {
    if valid {
        Ok(())
    } else {
        Err(ErrorKind::InvalidInput.into())
    }
}

trait Message {
    fn validate(&self) -> io::Result<()>;
}

impl Message for PushRequest {
    fn validate(&self) -> io::Result<()> {
        require(
            !self.session_id.is_nil() && self.event_id != 0 && self.payload.len() <= MAX_PAYLOAD,
        )
    }
}

impl Message for SessionControl {
    fn validate(&self) -> io::Result<()> {
        require(match self {
            Self::Kick { session_id } => !session_id.is_nil(),
            Self::Revoke {
                account_id,
                min_generation,
            } => *account_id != 0 && *min_generation != 0,
        })
    }
}

impl Message for Invalidation {
    fn validate(&self) -> io::Result<()> {
        require(valid_name(&self.namespace) && valid_name(&self.source) && self.user_id != 0)
    }
}

/// Application-authorized push audience.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PushTarget {
    /// One globally unique lease.
    Session(SessionId),
    /// All live devices of a player.
    User {
        /// Region of the authenticated player.
        region_id: u32,
        /// Realm in which the player ID is unique.
        realm_id: u32,
        /// Nonzero player ID. All its live sessions are eligible.
        user_id: u64,
    },
    /// Up to 1024 player IDs. Repeated IDs are resolved once.
    Users {
        /// Region shared by every recipient in the batch.
        region_id: u32,
        /// Realm shared by the listed players.
        realm_id: u32,
        /// Nonempty batch of nonzero IDs. The limit is checked before deduplication.
        user_ids: Vec<u64>,
    },
    /// Current members of a named group.
    Group {
        /// Region containing the target group.
        region_id: u32,
        /// Limit membership resolution to this realm.
        realm_id: u32,
        /// Group name previously supplied to [`OnlineDirectory::track_group`].
        group: String,
    },
}

/// Resolve ownership independently of the delivery transport.
#[async_trait]
pub trait PushTargetResolver: Send + Sync {
    /// Returns live leases as observed during resolution. Membership may
    /// change before delivery. Propagate directory failures to the caller.
    async fn resolve(&self, target: &PushTarget) -> io::Result<Vec<SessionLease>>;
}

/// Query the same directory used for admission and heartbeat.
#[derive(Clone)]
pub struct OnlineDirectoryTargetResolver(Arc<dyn OnlineDirectory>);

impl OnlineDirectoryTargetResolver {
    /// Retain a shared directory handle.
    pub fn new(directory: Arc<dyn OnlineDirectory>) -> Self {
        Self(directory)
    }
}

#[async_trait]
impl PushTargetResolver for OnlineDirectoryTargetResolver {
    async fn resolve(&self, target: &PushTarget) -> io::Result<Vec<SessionLease>> {
        match target {
            PushTarget::Session(id) => {
                require(!id.is_nil())?;
                Ok(self.0.session(*id).await?.into_iter().collect())
            }
            PushTarget::User {
                region_id,
                realm_id,
                user_id,
            } => {
                require(*region_id != 0 && *realm_id != 0 && *user_id != 0)?;
                self.0.user_sessions(*region_id, *realm_id, *user_id).await
            }
            PushTarget::Users {
                region_id,
                realm_id,
                user_ids,
            } => {
                require(
                    *region_id != 0
                        && *realm_id != 0
                        && (1..=1024).contains(&user_ids.len())
                        && !user_ids.contains(&0),
                )?;
                let mut leases = Vec::new();
                for &id in user_ids.iter().collect::<BTreeSet<_>>() {
                    leases.extend(self.0.user_sessions(*region_id, *realm_id, id).await?);
                }
                Ok(leases)
            }
            PushTarget::Group {
                region_id,
                realm_id,
                group,
            } => {
                require(*region_id != 0 && *realm_id != 0)?;
                validate_group(group)?;
                self.0.group_sessions(*region_id, *realm_id, group).await
            }
        }
    }
}

/// Publish events directly to the gateway that owns a lease.
#[async_trait]
pub trait PushTransport: Send + Sync {
    /// Enqueue one delivery. Success does not acknowledge client receipt.
    async fn send_push(&self, gateway_id: &str, request: PushRequest) -> io::Result<()>;

    /// Resolve and enqueue one delivery per live session. Returns the count
    /// on success. An error may follow partial delivery to the audience.
    async fn push(
        &self,
        resolver: &dyn PushTargetResolver,
        target: &PushTarget,
        event_id: u16,
        payload: &[u8],
    ) -> io::Result<usize> {
        require(event_id != 0 && payload.len() <= MAX_PAYLOAD)?;
        let leases = resolver.resolve(target).await?;
        let count = leases.len();
        for lease in leases {
            self.send_push(
                &lease.gateway_id,
                PushRequest {
                    session_id: lease.session_id,
                    event_id,
                    payload: payload.to_vec(),
                },
            )
            .await?;
        }
        Ok(count)
    }

    /// Consume this gateway's queue until cancellation or failure.
    async fn subscribe_push(
        &self,
        gateway_id: &str,
        shutdown: CancellationToken,
        handler: &Handler<'_, PushRequest>,
    ) -> io::Result<()>;
}

/// Dedicated control queue, independent of regular push traffic.
#[async_trait]
pub trait SessionControlTransport: Send + Sync {
    /// Send a targeted, idempotent lifecycle change.
    async fn send_control(&self, gateway_id: &str, control: SessionControl) -> io::Result<()>;
    /// Consume this gateway's control queue until cancellation or failure.
    async fn subscribe_control(
        &self,
        gateway_id: &str,
        shutdown: CancellationToken,
        handler: &Handler<'_, SessionControl>,
    ) -> io::Result<()>;
}

/// Ephemeral cache hints, including fan-out to all live subscribers.
#[async_trait]
pub trait InvalidationBus: Send + Sync {
    /// Publish without waiting for any acknowledgements.
    async fn invalidate(&self, hint: Invalidation) -> io::Result<()>;
    /// Reload from authoritative state on gaps. A lagged in-memory subscriber
    /// exits with an error. Redis Pub/Sub can miss messages silently.
    async fn subscribe_invalidations(
        &self,
        shutdown: CancellationToken,
        handler: &Handler<'_, Invalidation>,
    ) -> io::Result<()>;
}

type Queues<T> = Mutex<HashMap<String, mpsc::Sender<T>>>;

/// In-process ephemeral queues. Share one bus via an Arc across all local
/// producers and consumers. Each directed queue supports one active receiver.
pub struct MemoryBus {
    capacity: usize,
    pushes: Queues<PushRequest>,
    controls: Queues<SessionControl>,
    hints: broadcast::Sender<Invalidation>,
}

impl MemoryBus {
    /// Set the per-gateway queue size and broadcast history, 1 to 65,536.
    pub fn new(capacity: usize) -> io::Result<Self> {
        require((1..=65_536).contains(&capacity))?;
        Ok(Self {
            capacity,
            pushes: Mutex::default(),
            controls: Mutex::default(),
            hints: broadcast::channel(capacity).0,
        })
    }

    fn send<T: Message>(queues: &Queues<T>, gateway: &str, item: T) -> io::Result<()> {
        require(valid_name(gateway))?;
        item.validate()?;
        let queues = queues.lock().map_err(|_| ErrorKind::Other)?;
        queues
            .get(gateway)
            .ok_or(ErrorKind::NotConnected)?
            .try_send(item)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => ErrorKind::WouldBlock.into(),
                mpsc::error::TrySendError::Closed(_) => ErrorKind::NotConnected.into(),
            })
    }

    async fn subscribe<T>(
        &self,
        queues: &Queues<T>,
        gateway: &str,
        shutdown: CancellationToken,
        handler: &Handler<'_, T>,
    ) -> io::Result<()> {
        require(valid_name(gateway))?;
        let mut receiver = {
            let mut queues = queues.lock().map_err(|_| ErrorKind::Other)?;
            queues.retain(|_, tx| !tx.is_closed());
            if queues.contains_key(gateway) {
                return Err(ErrorKind::AlreadyExists.into());
            }
            let (tx, rx) = mpsc::channel(self.capacity);
            queues.insert(gateway.into(), tx);
            rx
        };
        while let Some(Some(item)) = shutdown.run_until_cancelled(receiver.recv()).await {
            handler(item)?;
        }
        Ok(())
    }
}

#[async_trait]
impl PushTransport for MemoryBus {
    async fn send_push(&self, gateway_id: &str, request: PushRequest) -> io::Result<()> {
        Self::send(&self.pushes, gateway_id, request)
    }
    async fn subscribe_push(
        &self,
        gateway_id: &str,
        shutdown: CancellationToken,
        handler: &Handler<'_, PushRequest>,
    ) -> io::Result<()> {
        self.subscribe(&self.pushes, gateway_id, shutdown, handler)
            .await
    }
}

#[async_trait]
impl SessionControlTransport for MemoryBus {
    async fn send_control(&self, gateway_id: &str, control: SessionControl) -> io::Result<()> {
        Self::send(&self.controls, gateway_id, control)
    }
    async fn subscribe_control(
        &self,
        gateway_id: &str,
        shutdown: CancellationToken,
        handler: &Handler<'_, SessionControl>,
    ) -> io::Result<()> {
        self.subscribe(&self.controls, gateway_id, shutdown, handler)
            .await
    }
}

#[async_trait]
impl InvalidationBus for MemoryBus {
    async fn invalidate(&self, hint: Invalidation) -> io::Result<()> {
        hint.validate()?;
        // An empty audience is a successful no-op.
        let _ = self.hints.send(hint);
        Ok(())
    }
    async fn subscribe_invalidations(
        &self,
        shutdown: CancellationToken,
        handler: &Handler<'_, Invalidation>,
    ) -> io::Result<()> {
        let mut rx = self.hints.subscribe();
        while let Some(item) = shutdown.run_until_cancelled(rx.recv()).await {
            handler(item.map_err(io::Error::other)?)?;
        }
        Ok(())
    }
}
