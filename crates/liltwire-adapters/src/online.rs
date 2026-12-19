//! Authenticated session leases. Allocate a fresh session ID for each login,
//! renew before the deadline and use the *returned* lease for later writes.
//! A surviving lease is authoritative even if a gateway misses a close event.
//! All gateways sharing a realm must enforce the same admission policy.

use crate::{Identity, SessionId, valid_name};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    io::{self, ErrorKind},
    sync::Mutex,
    time::{Duration, SystemTime},
};
use tokio::time::Instant;

#[cfg(feature = "redis")]
mod shared;
#[cfg(feature = "redis")]
pub use shared::RedisOnlineDirectory;

/// A distinct authenticated connection. Never reuse a session ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionLease {
    /// Unique login token, independent of player and gateway identifiers.
    pub session_id: SessionId,
    /// Owner to contact for pushes and disconnects.
    pub gateway_id: String,
    /// Authenticated identity for this connection.
    pub identity: Identity,
    /// Deadline according to the directory clock.
    pub expires_at: SystemTime,
}

/// How to handle other live sessions of this user in the same region and realm.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DuplicateLoginMode {
    /// Count each connection towards the realm limit.
    AllowMultiple,
    /// Keep the prior login.
    #[default]
    RejectNew,
    /// Fence prior logins of the same account at this or a lower generation.
    /// The caller must also notify their gateways.
    KickExisting,
}

/// Policy applied in the same atomic step as inserting the new lease.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OnlineAdmissionPolicy {
    /// Behavior when the same player is already connected.
    pub duplicate: DuplicateLoginMode,
    /// Optional positive cap (up to u32::MAX) including the new session.
    pub realm_capacity: Option<usize>,
}

/// Only an accepted admission changes ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OnlineAdmission {
    /// The caller owns the new lease.
    Accepted {
        /// Use this exact token for the next mutation.
        lease: SessionLease,
        /// Fenced leases to disconnect via session control.
        displaced: Vec<SessionLease>,
    },
    /// Another session is still live and replacement is disabled.
    Duplicate,
    /// Leave the login ticket unconsumed so the client can retry.
    RealmFull {
        /// Time to the earliest current lease expiry. Renewal may extend it.
        retry_after: Duration,
    },
}

/// Live totals within one region and realm.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OnlineStats {
    /// Authenticated connections.
    pub session_count: u64,
    /// Distinct user IDs across those connections.
    pub user_count: u64,
}

/// Atomic admission and ownership checks. Invalid inputs, colliding live
/// session IDs and unavailable stores return errors. Lost or expired ownership
/// yields None or false. TTLs are truncated to milliseconds, from one ms to 365 days.
#[async_trait]
pub trait OnlineDirectory: Send + Sync {
    /// Check duplicates and capacity before registering an authenticated session.
    /// Gateway IDs contain 1–64 ASCII letters, digits, periods, hyphens or underscores.
    async fn acquire(
        &self,
        session_id: SessionId,
        gateway_id: &str,
        identity: Identity,
        ttl: Duration,
        policy: OnlineAdmissionPolicy,
    ) -> io::Result<OnlineAdmission>;
    /// Extend a live lease. Replace the local token with the returned value.
    async fn renew(&self, lease: &SessionLease, ttl: Duration) -> io::Result<Option<SessionLease>>;
    /// Remove only this exact lease, including its group memberships.
    async fn unregister(&self, lease: &SessionLease) -> io::Result<bool>;
    /// Look up one live session.
    async fn session(&self, session_id: SessionId) -> io::Result<Option<SessionLease>>;
    /// Return all live sessions of one user.
    async fn user_sessions(
        &self,
        region_id: u32,
        realm_id: u32,
        user_id: u64,
    ) -> io::Result<Vec<SessionLease>>;
    /// Add a membership until removal or lease loss. Up to 64 groups per session.
    /// Group names must be nonblank, at most 128 bytes and free of control characters.
    async fn track_group(&self, lease: &SessionLease, group: &str) -> io::Result<bool>;
    /// Remove a membership. An absent membership on a live lease is a success.
    async fn untrack_group(&self, lease: &SessionLease, group: &str) -> io::Result<bool>;
    /// Resolve live group members. Authorization is the responsibility of the application.
    async fn group_sessions(
        &self,
        region_id: u32,
        realm_id: u32,
        group: &str,
    ) -> io::Result<Vec<SessionLease>>;
}

/// Read-only online counts. Never use a prior count to decide admission.
#[async_trait]
pub trait OnlineStatsReader: Send + Sync {
    /// Aggregate live sessions at a single instant.
    async fn stats(&self, region_id: u32, realm_id: u32) -> io::Result<OnlineStats>;
}

/// A directory with statistics, automatically implemented for combined stores.
pub trait OnlineBackend: OnlineDirectory + OnlineStatsReader {}
impl<T: OnlineDirectory + OnlineStatsReader + ?Sized> OnlineBackend for T {}

fn require(ok: bool) -> io::Result<()> {
    ok.then_some(())
        .ok_or_else(|| ErrorKind::InvalidInput.into())
}

fn validate_realm(region_id: u32, realm_id: u32) -> io::Result<()> {
    require(region_id != 0 && realm_id != 0)
}

pub(crate) fn validate_group(group: &str) -> io::Result<()> {
    require(group.len() <= 128 && !group.trim().is_empty() && !group.chars().any(char::is_control))
}

fn ttl_ms(ttl: Duration) -> io::Result<u64> {
    require(ttl.as_millis() != 0 && ttl <= Duration::from_secs(365 * 86400))?;
    Ok(ttl.as_millis() as u64)
}

fn validate_login(
    id: SessionId,
    gateway: &str,
    identity: &Identity,
    policy: OnlineAdmissionPolicy,
) -> io::Result<()> {
    identity.validate()?;
    require(
        !id.is_nil()
            && valid_name(gateway)
            && policy
                .realm_capacity
                .is_none_or(|cap| (1..=u32::MAX as usize).contains(&cap)),
    )
}

const MAX_GROUPS: usize = 64;

#[derive(Debug)]
struct Entry {
    lease: SessionLease,
    groups: HashSet<String>,
}

impl Entry {
    fn live_in(&self, region_id: u32, realm_id: u32, now: SystemTime) -> bool {
        let identity = &self.lease.identity;
        identity.region_id == region_id
            && identity.realm_id == realm_id
            && self.lease.expires_at > now
    }
}

/// Single-process directory. Share one instance across tasks via Arc.
/// Expired entries are filtered on reads and reclaimed during login.
#[derive(Debug)]
pub struct MemoryOnlineDirectory {
    entries: Mutex<HashMap<SessionId, Entry>>,
    origin: Instant,
    wall: SystemTime,
}

impl Default for MemoryOnlineDirectory {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryOnlineDirectory {
    /// Start empty, measuring elapsed time with the monotonic clock.
    pub fn new() -> Self {
        Self {
            entries: Mutex::default(),
            origin: Instant::now(),
            wall: SystemTime::now(),
        }
    }

    fn now(&self) -> SystemTime {
        self.wall + self.origin.elapsed()
    }

    fn owned<'a>(
        entries: &'a mut HashMap<SessionId, Entry>,
        lease: &SessionLease,
        now: SystemTime,
    ) -> Option<&'a mut Entry> {
        entries
            .get_mut(&lease.session_id)
            .filter(|entry| entry.lease == *lease && lease.expires_at > now)
    }

    fn select(
        &self,
        region_id: u32,
        realm_id: u32,
        matches: impl Fn(&Entry) -> bool,
    ) -> io::Result<Vec<SessionLease>> {
        validate_realm(region_id, realm_id)?;
        let entries = self.entries.lock().expect("online directory poisoned");
        let now = self.now();
        Ok(entries
            .values()
            .filter(|e| e.live_in(region_id, realm_id, now) && matches(e))
            .map(|e| e.lease.clone())
            .collect())
    }
}

#[async_trait]
impl OnlineDirectory for MemoryOnlineDirectory {
    async fn acquire(
        &self,
        session_id: SessionId,
        gateway_id: &str,
        identity: Identity,
        ttl: Duration,
        policy: OnlineAdmissionPolicy,
    ) -> io::Result<OnlineAdmission> {
        validate_login(session_id, gateway_id, &identity, policy)?;
        let ttl = Duration::from_millis(ttl_ms(ttl)?);
        let mut entries = self.entries.lock().expect("online directory poisoned");
        let now = self.now();
        entries.retain(|_, e| e.lease.expires_at > now);
        if entries.contains_key(&session_id) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let mut displaced = Vec::new();
        let mut count = 0;
        let mut earliest = None;
        for e in entries
            .values()
            .filter(|e| e.live_in(identity.region_id, identity.realm_id, now))
        {
            let old = &e.lease;
            if old.identity.user_id == identity.user_id {
                match policy.duplicate {
                    DuplicateLoginMode::RejectNew => return Ok(OnlineAdmission::Duplicate),
                    DuplicateLoginMode::KickExisting => {
                        if old.identity.account_id != identity.account_id
                            || old.identity.generation > identity.generation
                        {
                            return Ok(OnlineAdmission::Duplicate);
                        }
                        displaced.push(old.clone());
                    }
                    DuplicateLoginMode::AllowMultiple => (),
                }
            }
            count += 1;
            earliest = Some(old.expires_at.min(earliest.unwrap_or(old.expires_at)));
        }
        // Replacement frees the displaced slots in the admission calculation.
        // Do not remove any live entry until the entire decision succeeds.
        if policy
            .realm_capacity
            .is_some_and(|cap| count - displaced.len() >= cap)
        {
            let expiry = earliest.expect("a full realm has at least one live session");
            return Ok(OnlineAdmission::RealmFull {
                retry_after: expiry.duration_since(now).expect("live session"),
            });
        }
        for old in &displaced {
            entries.remove(&old.session_id);
        }
        let lease = SessionLease {
            session_id,
            gateway_id: gateway_id.into(),
            identity,
            expires_at: now + ttl,
        };
        entries.insert(
            session_id,
            Entry {
                lease: lease.clone(),
                groups: HashSet::new(),
            },
        );
        Ok(OnlineAdmission::Accepted { lease, displaced })
    }

    async fn renew(&self, lease: &SessionLease, ttl: Duration) -> io::Result<Option<SessionLease>> {
        let ttl = Duration::from_millis(ttl_ms(ttl)?);
        let mut entries = self.entries.lock().expect("online directory poisoned");
        let now = self.now();
        Ok(Self::owned(&mut entries, lease, now).map(|e| {
            e.lease.expires_at = now + ttl;
            e.lease.clone()
        }))
    }

    async fn unregister(&self, lease: &SessionLease) -> io::Result<bool> {
        let mut entries = self.entries.lock().expect("online directory poisoned");
        if Self::owned(&mut entries, lease, self.now()).is_none() {
            return Ok(false);
        }
        entries.remove(&lease.session_id);
        Ok(true)
    }

    async fn session(&self, session_id: SessionId) -> io::Result<Option<SessionLease>> {
        require(!session_id.is_nil())?;
        let entries = self.entries.lock().expect("online directory poisoned");
        Ok(entries
            .get(&session_id)
            .filter(|e| e.lease.expires_at > self.now())
            .map(|e| e.lease.clone()))
    }

    async fn user_sessions(
        &self,
        region_id: u32,
        realm_id: u32,
        user_id: u64,
    ) -> io::Result<Vec<SessionLease>> {
        require(user_id != 0)?;
        self.select(region_id, realm_id, |e| e.lease.identity.user_id == user_id)
    }

    async fn track_group(&self, lease: &SessionLease, group: &str) -> io::Result<bool> {
        validate_group(group)?;
        let mut entries = self.entries.lock().expect("online directory poisoned");
        let Some(e) = Self::owned(&mut entries, lease, self.now()) else {
            return Ok(false);
        };
        if e.groups.len() >= MAX_GROUPS && !e.groups.contains(group) {
            return Err(ErrorKind::StorageFull.into());
        }
        e.groups.insert(group.into());
        Ok(true)
    }

    async fn untrack_group(&self, lease: &SessionLease, group: &str) -> io::Result<bool> {
        validate_group(group)?;
        let mut entries = self.entries.lock().expect("online directory poisoned");
        let Some(e) = Self::owned(&mut entries, lease, self.now()) else {
            return Ok(false);
        };
        e.groups.remove(group);
        Ok(true)
    }

    async fn group_sessions(
        &self,
        region_id: u32,
        realm_id: u32,
        group: &str,
    ) -> io::Result<Vec<SessionLease>> {
        validate_group(group)?;
        self.select(region_id, realm_id, |e| e.groups.contains(group))
    }
}

#[async_trait]
impl OnlineStatsReader for MemoryOnlineDirectory {
    async fn stats(&self, region_id: u32, realm_id: u32) -> io::Result<OnlineStats> {
        validate_realm(region_id, realm_id)?;
        let entries = self.entries.lock().expect("online directory poisoned");
        let now = self.now();
        let mut users = HashSet::new();
        let mut stats = OnlineStats::default();
        for entry in entries
            .values()
            .filter(|e| e.live_in(region_id, realm_id, now))
        {
            users.insert(entry.lease.identity.user_id);
            stats.session_count += 1;
        }
        stats.user_count = users.len() as u64;
        Ok(stats)
    }
}
