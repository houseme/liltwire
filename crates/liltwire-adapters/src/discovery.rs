//! Interchangeable Worlds for one service route. Give each region, realm and
//! route its own source and registry namespace. Discovery never forwards game
//! traffic or transfers stateful room ownership.
//!
//! Poll [WorldSource::load] with the same source for the life of a gateway.
//! An authoritative empty answer pauses new admissions after bootstrap.
//! On errors keep the last accepted snapshot and retry with a bounded delay.

use async_trait::async_trait;
use liltwire_gateway::{Backend, Config, discovery::Discovery};
use liltwire_providers::{DiscoverySnapshot, Source};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[cfg(feature = "redis")]
mod redis;
#[cfg(feature = "redis")]
pub use redis::RedisWorldRegistry;

// Match the gateway development runner's bound, including retired instances.
const MAX_WORLDS: usize = 64;

/// One routable instance. Its name, address and capacity are immutable while a
/// gateway remembers it, even after a period of unavailability.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorldTarget {
    /// A unique ASCII name for this instance.
    pub world_id: String,
    /// Advertised endpoint reachable from the gateway.
    pub addr: SocketAddr,
    /// Maximum simultaneous reservations on this instance.
    pub capacity: usize,
}

impl WorldTarget {
    /// Reject invalid names, wildcard addresses, port zero and capacities outside 1..=65535.
    pub fn validate(&self) -> io::Result<()> {
        if !crate::valid_name(&self.world_id)
            || self.addr.port() == 0
            || self.addr.ip().is_unspecified()
            || !(1..=65535).contains(&self.capacity)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
}

/// Return all live instances in one routing scope. Report a failed lookup as
/// an error so it cannot be mistaken for a successful empty set.
#[async_trait]
pub trait WorldDiscovery: Send + Sync {
    /// Read a complete, cancellation-safe snapshot.
    async fn discover(&self) -> io::Result<Vec<WorldTarget>>;
}

/// Reuses the provider's bounded OS resolver, including its stable endpoint names.
#[derive(Clone)]
pub struct DnsWorldDiscovery(Source);

impl DnsWorldDiscovery {
    /// Resolve a single trusted host on every read with uniform per-instance capacity.
    pub fn new(host: &str, port: u16, capacity: usize) -> io::Result<Self> {
        if capacity > 65535 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Source::dns("world", host, port, capacity).map(Self)
    }
}

#[async_trait]
impl WorldDiscovery for DnsWorldDiscovery {
    async fn discover(&self) -> io::Result<Vec<WorldTarget>> {
        let snapshot = self.0.load(Duration::from_secs(30)).await?;
        Ok(snapshot
            .discovery
            .healthy
            .into_iter()
            .map(|world_id| {
                let backend = &snapshot.routes.backends[&world_id];
                WorldTarget {
                    world_id,
                    addr: backend.addr,
                    capacity: backend.capacity,
                }
            })
            .collect())
    }
}

/// Converts target sets to gateway-compatible, locally versioned snapshots.
/// Clones serialize refreshes and share the same history of at most 64 backends.
#[derive(Clone)]
pub struct WorldSource {
    service: String,
    discovery: Arc<dyn WorldDiscovery>,
    history: Arc<tokio::sync::Mutex<Option<DiscoverySnapshot>>>,
}

impl WorldSource {
    /// Bind the service name and a discovery implementation to this history.
    pub fn new(service: &str, discovery: Arc<dyn WorldDiscovery>) -> io::Result<Self> {
        if !crate::valid_name(service) {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            service: service.to_owned(),
            discovery,
            history: Arc::default(),
        })
    }

    /// Load within the deadline. An empty initial set returns [ErrorKind::NotFound].
    pub async fn load(&self, deadline: Duration) -> io::Result<DiscoverySnapshot> {
        self.load_checked(deadline, |_| Ok(())).await
    }

    /// Apply host-specific endpoint checks before committing any new identities.
    /// The synchronous check must be fast. Failed checks never advance the revision.
    pub async fn load_checked(
        &self,
        deadline: Duration,
        validate: impl FnOnce(&Config) -> io::Result<()>,
    ) -> io::Result<DiscoverySnapshot> {
        if deadline.is_zero() || Instant::now().checked_add(deadline).is_none() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let (mut history, targets) = timeout(deadline, async {
            let history = self.history.lock().await;
            (history, self.discovery.discover().await)
        })
        .await?;
        let targets = targets?;
        if targets.len() > MAX_WORLDS {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let mut backends = history
            .as_ref()
            .map(|old| old.routes.backends.clone())
            .unwrap_or_default();
        let mut healthy = BTreeSet::new();
        for target in targets {
            target.validate()?;
            if !healthy.insert(target.world_id.clone()) {
                return Err(ErrorKind::InvalidData.into());
            }
            let backend = Backend {
                addr: target.addr,
                capacity: target.capacity,
            };
            if backends
                .get(&target.world_id)
                .is_some_and(|old| *old != backend)
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "world definition changed",
                ));
            }
            backends.insert(target.world_id, backend);
        }
        if backends.len() > MAX_WORLDS {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let revision = match history.as_ref() {
            Some(old) if old.discovery.healthy == healthy => {
                validate(&old.routes)?;
                return Ok(old.clone());
            }
            Some(old) => old
                .routes
                .revision
                .checked_add(1)
                .ok_or_else(|| io::Error::other("world revision exhausted"))?,
            None => 1,
        };
        let target = healthy
            .first()
            .or_else(|| backends.keys().next())
            .ok_or(ErrorKind::NotFound)?
            .clone();
        let snapshot = DiscoverySnapshot {
            routes: Config {
                service: self.service.clone(),
                revision,
                target,
                backends,
                window_ms: 10_000,
                max_pause_ms: 1_000,
                parallelism: 1,
            },
            discovery: Discovery {
                healthy,
                failure_threshold: 3,
                cooldown_ms: 5_000,
            },
        };
        snapshot.routes.validate()?;
        snapshot.discovery.validate(&snapshot.routes)?;
        validate(&snapshot.routes)?;
        *history = Some(snapshot.clone());
        Ok(snapshot)
    }
}

/// Handle unique to one successful registration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorldLease {
    /// World covered by this lease.
    pub world_id: String,
    /// Unique generation. Stale holders cannot overwrite or remove a replacement.
    pub fence: Uuid,
    /// Duration of each successful renewal.
    pub ttl: Duration,
}

fn check_ttl(ttl: Duration) -> io::Result<()> {
    if !(Duration::from_millis(1)..=Duration::from_secs(86_400)).contains(&ttl)
        || !ttl.subsec_nanos().is_multiple_of(1_000_000)
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

/// Publish expiring registrations in one routing scope.
#[async_trait]
pub trait WorldRegistrar: Send + Sync {
    /// Claim a unique live name and address. TTL is 1 ms to one day in whole milliseconds.
    async fn register(&self, target: WorldTarget, ttl: Duration) -> io::Result<WorldLease>;
    /// Extend only a live lease with the matching fence.
    async fn renew(&self, lease: &WorldLease) -> io::Result<()>;
    /// Remove only this registration. Missing or replaced leases return NotFound.
    async fn unregister(&self, lease: &WorldLease) -> io::Result<()>;
}

/// Check the registration TTL and renewal schedule before starting a World.
/// TTL must be 1 ms to one day in whole milliseconds. Renew at least once
/// per half TTL, with no less than 1 ms between attempts.
pub fn validate_registration_timing(ttl: Duration, renew_interval: Duration) -> io::Result<()> {
    check_ttl(ttl)?;
    if renew_interval < Duration::from_millis(1) || renew_interval > ttl / 2 {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

/// Register until cancelled, then unregister. Await this future for cleanup.
/// A renewal error or loss of the conservative local lease deadline returns
/// an error. Stop serving in that case. Dropping the future or cancelling an
/// in-flight initial registration with an unknown result relies on expiry.
pub async fn run_registration(
    registrar: &dyn WorldRegistrar,
    target: WorldTarget,
    ttl: Duration,
    renew_interval: Duration,
    shutdown: CancellationToken,
) -> io::Result<()> {
    run_registration_with_ready(registrar, target, ttl, renew_interval, shutdown, || {}).await
}

/// Like [run_registration], notifying the host once the first lease is live.
/// Keep the callback nonblocking. Withdraw readiness when stopping or when
/// this future returns an error.
pub async fn run_registration_with_ready(
    registrar: &dyn WorldRegistrar,
    target: WorldTarget,
    ttl: Duration,
    renew_interval: Duration,
    shutdown: CancellationToken,
    ready: impl FnOnce(),
) -> io::Result<()> {
    target.validate()?;
    validate_registration_timing(ttl, renew_interval)?;
    let mut sent = Instant::now();
    let lease = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return Ok(()),
        result = timeout_at(sent + ttl, registrar.register(target, ttl)) => result??,
    };
    if Instant::now() >= sent + ttl {
        return Err(ErrorKind::TimedOut.into());
    }
    ready();
    let renewals = async {
        loop {
            sleep_until(sent + renew_interval).await;
            let deadline = sent + ttl;
            sent = Instant::now();
            if sent >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
            timeout_at(deadline, registrar.renew(&lease)).await??;
            // Tokio polls the inner future first when both branches are ready
            // after a scheduler pause. A late reply cannot prove continuity.
            if Instant::now() >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
        }
    };
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => timeout(ttl.min(Duration::from_secs(5)), registrar.unregister(&lease)).await?,
        result = renewals => result,
    }
}

/// Process-local registry with a monotonic lease clock.
#[derive(Default)]
pub struct MemoryWorldRegistry {
    worlds: Mutex<BTreeMap<String, (WorldTarget, Uuid, Instant)>>,
}

impl MemoryWorldRegistry {
    fn live(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, (WorldTarget, Uuid, Instant)>> {
        let mut worlds = self.worlds.lock().expect("world registry poisoned");
        let now = Instant::now();
        worlds.retain(|_, (_, _, expiry)| *expiry > now);
        worlds
    }
}

#[async_trait]
impl WorldRegistrar for MemoryWorldRegistry {
    async fn register(&self, target: WorldTarget, ttl: Duration) -> io::Result<WorldLease> {
        target.validate()?;
        check_ttl(ttl)?;
        let mut worlds = self.live();
        if worlds.contains_key(&target.world_id)
            || worlds
                .values()
                .any(|(other, _, _)| other.addr == target.addr)
        {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if worlds.len() >= MAX_WORLDS {
            return Err(ErrorKind::WouldBlock.into());
        }
        let lease = WorldLease {
            world_id: target.world_id.clone(),
            fence: Uuid::new_v4(),
            ttl,
        };
        worlds.insert(
            target.world_id.clone(),
            (target, lease.fence, Instant::now() + ttl),
        );
        Ok(lease)
    }

    async fn renew(&self, lease: &WorldLease) -> io::Result<()> {
        check_ttl(lease.ttl)?;
        let mut worlds = self.live();
        let (_, _, expires) = worlds
            .get_mut(&lease.world_id)
            .filter(|(_, fence, _)| *fence == lease.fence)
            .ok_or(ErrorKind::NotFound)?;
        *expires = Instant::now() + lease.ttl;
        Ok(())
    }

    async fn unregister(&self, lease: &WorldLease) -> io::Result<()> {
        let mut worlds = self.live();
        if !worlds
            .get(&lease.world_id)
            .is_some_and(|(_, fence, _)| *fence == lease.fence)
        {
            return Err(ErrorKind::NotFound.into());
        }
        worlds.remove(&lease.world_id);
        Ok(())
    }
}

#[async_trait]
impl WorldDiscovery for MemoryWorldRegistry {
    async fn discover(&self) -> io::Result<Vec<WorldTarget>> {
        Ok(self
            .live()
            .values()
            .map(|(target, _, _)| target.clone())
            .collect())
    }
}
