//! Evaluate a trusted peer address on connect, then the verified identity before
//! opening a session. Rate limits count attempts in fixed windows. Live session
//! capacity belongs to the online directory. Propagate errors to fail closed.
//!
//! Only expose [AdmissionAdmin] to a protected operator workflow. Restriction
//! messages are internal metadata and may be unsuitable for clients.

use crate::Identity;
use async_trait::async_trait;
use std::{
    collections::{BTreeSet, HashMap},
    io,
    net::IpAddr,
    sync::Mutex,
    time::Duration,
};
use tokio::time::Instant;

/// Each attempt passes each stage at most once.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionStage {
    /// Address observed by the server or received from a trusted proxy.
    Connect(IpAddr),
    /// Verified and authorized player claims.
    Authenticated(Identity),
}

/// Why a policy rejected an attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionReason {
    /// Region or realm is outside this service's allowlist.
    Realm,
    /// A temporary network or player restriction applies.
    Banned,
    /// Service-wide shutdown of new admissions.
    Maintenance,
    /// This subject exhausted its fixed window.
    RateLimited,
}

/// Decision for a single stage. Backend errors are returned separately.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionDecision {
    /// Continue to the next admission check.
    Allow,
    /// Refuse to activate the session.
    Deny {
        /// Policy responsible for the refusal.
        reason: AdmissionReason,
        /// Remaining time until reevaluation might succeed.
        retry_after: Option<Duration>,
        /// Optional operator-supplied description.
        message: Option<String>,
    },
}

/// Check a policy independently of the client transport.
#[async_trait]
pub trait AdmissionController: Send + Sync {
    /// Returns an error for invalid input or when policy cannot be evaluated.
    async fn check(&self, stage: AdmissionStage) -> io::Result<AdmissionDecision>;
}

/// Static region and realm pairs accepted by this gateway.
#[derive(Debug)]
pub struct RealmAdmission(BTreeSet<(u32, u32)>);

impl RealmAdmission {
    /// Rejects an empty allowlist or a zero identifier.
    pub fn new(realms: impl IntoIterator<Item = (u32, u32)>) -> io::Result<Self> {
        let realms: BTreeSet<_> = realms.into_iter().collect();
        if realms.is_empty()
            || realms
                .iter()
                .any(|&(region, realm)| region == 0 || realm == 0)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self(realms))
    }
}

#[async_trait]
impl AdmissionController for RealmAdmission {
    async fn check(&self, stage: AdmissionStage) -> io::Result<AdmissionDecision> {
        if let AdmissionStage::Authenticated(id) = stage {
            id.validate()?;
            if !self.0.contains(&(id.region_id, id.realm_id)) {
                return Ok(AdmissionDecision::Deny {
                    reason: AdmissionReason::Realm,
                    retry_after: None,
                    message: None,
                });
            }
        }
        Ok(AdmissionDecision::Allow)
    }
}

/// A fixed window starts on the first allowed attempt.
#[derive(Clone, Copy, Debug)]
pub struct AdmissionLimit {
    /// Positive number of allowed attempts per subject per window.
    pub max_attempts: u32,
    /// Whole milliseconds from 1 ms through 365 days.
    pub window: Duration,
}

/// Independent limits for each stage. Defaults enable only bans and maintenance.
#[derive(Clone, Copy, Debug, Default)]
pub struct AdmissionConfig {
    /// Per canonical IP at connect.
    pub ip: Option<AdmissionLimit>,
    /// Per region, realm and user at authentication.
    pub user: Option<AdmissionLimit>,
}

fn validate_duration(duration: Duration) -> io::Result<()> {
    if duration.is_zero()
        || duration > Duration::from_secs(365 * 86400)
        || !duration.subsec_nanos().is_multiple_of(1_000_000)
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(())
}

impl AdmissionConfig {
    fn validate(self) -> io::Result<()> {
        for limit in [self.ip, self.user].into_iter().flatten() {
            if limit.max_attempts == 0 {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            validate_duration(limit.window)?;
        }
        Ok(())
    }

    fn subject(self, stage: AdmissionStage) -> io::Result<(Subject, Option<AdmissionLimit>)> {
        match stage {
            AdmissionStage::Connect(ip) => Ok((Subject::Ip(ip.to_canonical()), self.ip)),
            AdmissionStage::Authenticated(id) => {
                id.validate()?;
                Ok((
                    Subject::User(id.region_id, id.realm_id, id.user_id),
                    self.user,
                ))
            }
        }
    }
}

/// Operator-selected restriction scope. User bans survive credential rotation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum Subject {
    /// All new connections and authenticated attempts in this namespace.
    Maintenance,
    /// One canonical peer address.
    Ip(IpAddr),
    /// Region, realm and user ID.
    User(u32, u32, u64),
}

impl Subject {
    fn validate(self, rule: Option<(Duration, &str)>) -> io::Result<Self> {
        if let Some((ttl, reason)) = rule {
            validate_duration(ttl)?;
            if reason.len() > 256
                || reason.trim().is_empty()
                || reason.chars().any(char::is_control)
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
        }
        match self {
            Self::User(0, _, _) | Self::User(_, 0, _) | Self::User(_, _, 0) => {
                Err(io::ErrorKind::InvalidInput.into())
            }
            Self::Ip(ip) => Ok(Self::Ip(ip.to_canonical())),
            _ => Ok(self),
        }
    }
}

/// Manage temporary restrictions independently of fixed-window counters.
#[async_trait]
pub trait AdmissionAdmin: Send + Sync {
    /// Replace a restriction, or clear it with `None`. Built-in backends require
    /// a nonblank message of at most 256 bytes without control characters and
    /// a TTL in whole milliseconds from 1 ms through 365 days.
    async fn update(&self, subject: Subject, rule: Option<(Duration, &str)>) -> io::Result<()>;

    /// Block a peer address.
    async fn ban_ip(&self, ip: IpAddr, ttl: Duration, reason: &str) -> io::Result<()> {
        self.update(Subject::Ip(ip), Some((ttl, reason))).await
    }

    /// Clear a peer address restriction.
    async fn unban_ip(&self, ip: IpAddr) -> io::Result<()> {
        self.update(Subject::Ip(ip), None).await
    }

    /// Block the player's user ID within its region and realm.
    async fn ban_user(&self, id: Identity, ttl: Duration, reason: &str) -> io::Result<()> {
        id.validate()?;
        self.update(
            Subject::User(id.region_id, id.realm_id, id.user_id),
            Some((ttl, reason)),
        )
        .await
    }

    /// Clear a player restriction irrespective of credential generation.
    async fn unban_user(&self, id: Identity) -> io::Result<()> {
        id.validate()?;
        self.update(Subject::User(id.region_id, id.realm_id, id.user_id), None)
            .await
    }

    /// Pause all new admissions.
    async fn set_maintenance(&self, ttl: Duration, reason: &str) -> io::Result<()> {
        self.update(Subject::Maintenance, Some((ttl, reason))).await
    }

    /// Reopen admissions subject to the remaining policies.
    async fn clear_maintenance(&self) -> io::Result<()> {
        self.update(Subject::Maintenance, None).await
    }
}

#[derive(Default)]
struct Timed<V> {
    values: HashMap<Subject, (Instant, V)>,
    expiry: BTreeSet<(Instant, Subject)>,
}

impl<V> Timed<V> {
    fn expire(&mut self, now: Instant) {
        while let Some(&(at, key)) = self.expiry.first() {
            if at > now {
                break;
            }
            self.expiry.pop_first();
            self.values.remove(&key);
        }
    }

    fn remove(&mut self, key: Subject) {
        if let Some((at, _)) = self.values.remove(&key) {
            self.expiry.remove(&(at, key));
        }
    }

    fn insert(&mut self, key: Subject, at: Instant, value: V) -> io::Result<()> {
        self.remove(key);
        if self.values.len() >= 65_536 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.expiry.insert((at, key));
        self.values.insert(key, (at, value));
        Ok(())
    }
}

#[derive(Default)]
struct State {
    restrictions: Timed<String>,
    attempts: Timed<u32>,
}

/// Local reference policy. Up to 65,536 live restrictions and 65,536 live
/// counter windows can be held independently. New entries then return WouldBlock.
pub struct MemoryAdmissionController {
    config: AdmissionConfig,
    state: Mutex<State>,
}

impl MemoryAdmissionController {
    /// Validate both limits before accepting requests.
    pub fn new(config: AdmissionConfig) -> io::Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            state: Mutex::default(),
        })
    }
}

#[async_trait]
impl AdmissionController for MemoryAdmissionController {
    async fn check(&self, stage: AdmissionStage) -> io::Result<AdmissionDecision> {
        let (subject, limit) = self.config.subject(stage)?;
        let mut state = self.state.lock().expect("admission state poisoned");
        let now = Instant::now();
        state.restrictions.expire(now);
        for (key, reason) in [
            (Subject::Maintenance, AdmissionReason::Maintenance),
            (subject, AdmissionReason::Banned),
        ] {
            if let Some((expires, message)) = state.restrictions.values.get(&key) {
                return Ok(AdmissionDecision::Deny {
                    reason,
                    retry_after: Some(*expires - now),
                    message: Some(message.clone()),
                });
            }
        }
        if let Some(limit) = limit {
            state.attempts.expire(now);
            if let Some((expires, count)) = state.attempts.values.get_mut(&subject) {
                if *count >= limit.max_attempts {
                    return Ok(AdmissionDecision::Deny {
                        reason: AdmissionReason::RateLimited,
                        retry_after: Some(*expires - now),
                        message: None,
                    });
                }
                *count += 1;
            } else {
                state.attempts.insert(subject, now + limit.window, 1)?;
            }
        }
        Ok(AdmissionDecision::Allow)
    }
}

#[async_trait]
impl AdmissionAdmin for MemoryAdmissionController {
    async fn update(&self, subject: Subject, rule: Option<(Duration, &str)>) -> io::Result<()> {
        let key = subject.validate(rule)?;
        let mut state = self.state.lock().expect("admission state poisoned");
        let now = Instant::now();
        state.restrictions.expire(now);
        if let Some((ttl, message)) = rule {
            state
                .restrictions
                .insert(key, now + ttl, message.to_owned())?;
        } else {
            state.restrictions.remove(key);
        }
        Ok(())
    }
}

#[cfg(feature = "redis")]
mod redis;
#[cfg(feature = "redis")]
pub use redis::RedisAdmissionController;
