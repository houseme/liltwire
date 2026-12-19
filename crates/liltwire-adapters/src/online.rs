//! Authenticated session leases. Allocate a fresh session ID for each login,
//! renew before the deadline and use the *returned* lease for later writes.
//! A surviving lease is authoritative even if a gateway misses a close event.
//! All gateways sharing a realm must enforce the same admission policy.

use crate::{Identity, SessionId, valid_name};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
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

#[derive(Debug, Default)]
struct Realm {
    users: HashMap<u64, HashSet<SessionId>>,
    deadlines: BTreeSet<(SystemTime, SessionId)>,
}

#[derive(Debug, Default)]
struct Directory {
    entries: HashMap<SessionId, Entry>,
    realms: HashMap<(u32, u32), Realm>,
    // Reclaim idle realms even when subsequent traffic is elsewhere.
    deadlines: BTreeSet<(SystemTime, SessionId)>,
}

impl Directory {
    fn remove(&mut self, sid: SessionId) {
        let lease = self.entries.remove(&sid).expect("indexed session").lease;
        let id = lease.identity;
        let key = (id.region_id, id.realm_id);
        let realm = self.realms.get_mut(&key).expect("indexed realm");
        let user = realm.users.get_mut(&id.user_id).expect("indexed player");
        user.remove(&sid);
        if user.is_empty() {
            realm.users.remove(&id.user_id);
        }
        realm.deadlines.remove(&(lease.expires_at, sid));
        self.deadlines.remove(&(lease.expires_at, sid));
        if realm.users.is_empty() {
            self.realms.remove(&key);
        }
    }
}

/// Single-process directory. Share one instance across tasks via Arc.
/// Expired entries are filtered on reads and reclaimed during login.
#[derive(Debug)]
pub struct MemoryOnlineDirectory {
    state: Mutex<Directory>,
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
            state: Mutex::default(),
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

    fn live(&self) -> std::sync::MutexGuard<'_, Directory> {
        let mut state = self.state.lock().expect("online directory poisoned");
        let now = self.now();
        while let Some(&(at, sid)) = state.deadlines.first() {
            if at > now {
                break;
            }
            state.remove(sid);
        }
        state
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
        let mut state = self.live();
        if state.entries.contains_key(&session_id) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let key = (identity.region_id, identity.realm_id);
        let mut displaced = Vec::new();
        if let Some(realm) = state.realms.get(&key) {
            if let Some(ids) = realm.users.get(&identity.user_id) {
                match policy.duplicate {
                    DuplicateLoginMode::RejectNew => return Ok(OnlineAdmission::Duplicate),
                    DuplicateLoginMode::AllowMultiple => (),
                    DuplicateLoginMode::KickExisting => {
                        for sid in ids {
                            let old = &state.entries[sid].lease;
                            if old.identity.account_id != identity.account_id
                                || old.identity.generation > identity.generation
                            {
                                return Ok(OnlineAdmission::Duplicate);
                            }
                            displaced.push(old.clone());
                        }
                    }
                }
            }
            if policy
                .realm_capacity
                .is_some_and(|cap| realm.deadlines.len() - displaced.len() >= cap)
            {
                let expiry = realm.deadlines.first().expect("full realm").0;
                return Ok(OnlineAdmission::RealmFull {
                    retry_after: expiry
                        .duration_since(self.now())
                        .unwrap_or_default()
                        .max(Duration::from_millis(1)),
                });
            }
        }
        for old in &displaced {
            state.remove(old.session_id);
        }
        let now = self.now();
        let lease = SessionLease {
            session_id,
            gateway_id: gateway_id.into(),
            identity,
            expires_at: now + ttl,
        };
        let deadline = (lease.expires_at, session_id);
        state.deadlines.insert(deadline);
        let realm = state.realms.entry(key).or_default();
        realm.deadlines.insert(deadline);
        realm
            .users
            .entry(identity.user_id)
            .or_default()
            .insert(session_id);
        state.entries.insert(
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
        let mut state = self.live();
        let now = self.now();
        let Some(entry) = Self::owned(&mut state.entries, lease, now) else {
            return Ok(None);
        };
        entry.lease.expires_at = now + ttl;
        let renewed = entry.lease.clone();
        let old = (lease.expires_at, lease.session_id);
        let next = (renewed.expires_at, lease.session_id);
        state.deadlines.remove(&old);
        state.deadlines.insert(next);
        let key = (lease.identity.region_id, lease.identity.realm_id);
        let realm = state.realms.get_mut(&key).expect("indexed realm");
        realm.deadlines.remove(&old);
        realm.deadlines.insert(next);
        Ok(Some(renewed))
    }

    async fn unregister(&self, lease: &SessionLease) -> io::Result<bool> {
        let mut state = self.live();
        if Self::owned(&mut state.entries, lease, self.now()).is_none() {
            return Ok(false);
        }
        state.remove(lease.session_id);
        Ok(true)
    }

    async fn session(&self, session_id: SessionId) -> io::Result<Option<SessionLease>> {
        require(!session_id.is_nil())?;
        Ok(self
            .live()
            .entries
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
        validate_realm(region_id, realm_id)?;
        let state = self.live();
        Ok(state
            .realms
            .get(&(region_id, realm_id))
            .and_then(|r| r.users.get(&user_id))
            .into_iter()
            .flatten()
            .map(|sid| state.entries[sid].lease.clone())
            .collect())
    }

    async fn track_group(&self, lease: &SessionLease, group: &str) -> io::Result<bool> {
        validate_group(group)?;
        let mut state = self.live();
        let Some(e) = Self::owned(&mut state.entries, lease, self.now()) else {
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
        let mut state = self.live();
        let Some(e) = Self::owned(&mut state.entries, lease, self.now()) else {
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
        validate_realm(region_id, realm_id)?;
        let state = self.live();
        Ok(state
            .realms
            .get(&(region_id, realm_id))
            .into_iter()
            .flat_map(|r| &r.deadlines)
            .map(|(_, sid)| &state.entries[sid])
            .filter(|e| e.groups.contains(group))
            .map(|e| e.lease.clone())
            .collect())
    }
}

#[async_trait]
impl OnlineStatsReader for MemoryOnlineDirectory {
    async fn stats(&self, region_id: u32, realm_id: u32) -> io::Result<OnlineStats> {
        validate_realm(region_id, realm_id)?;
        let state = self.live();
        Ok(state
            .realms
            .get(&(region_id, realm_id))
            .map_or_else(OnlineStats::default, |r| OnlineStats {
                session_count: r.deadlines.len() as u64,
                user_count: r.users.len() as u64,
            }))
    }
}
