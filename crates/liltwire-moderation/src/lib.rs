//! Persistent per-subject sanctions. Attach the service to gateway admission
//! and call check_identity before ticket issuance and direct World admission.
mod enforce;
mod expiry;
mod store;
pub use enforce::kick;
use liltwire_profile::Store;
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use store::{Cache, History};

/// Independent scope for enforcement and history.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub enum Subject {
    /// Account across all playable characters.
    Account(u64),
    /// Region, realm and character.
    Player(u32, u32, u64),
    /// Pseudonymous identifier verified by the issuer.
    Device([u8; 32]),
    /// Canonical peer address supplied by a trusted server.
    Ip(IpAddr),
    /// All realms in a region.
    Region(u32),
}
/// Enforcement action constrained by the subject type.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub enum PenaltyKind {
    /// Refuse account or player admission.
    Ban,
    /// Restrict communication at the applicable route.
    Mute,
    /// Deny issuance for a verified device.
    DeviceLimit,
    /// Restrict new connections from an address.
    IpThrottle,
    /// Pause admission for a region.
    RegionFreeze,
}
/// Audit fields use numeric identifiers. All timestamps are UTC seconds.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Penalty {
    /// Stable sanction ID within this subject.
    pub id: u64,
    /// Target checked independently of other subjects.
    pub subject: Subject,
    /// Action to enforce.
    pub kind: PenaltyKind,
    /// Internal classification without free-form complaint text.
    pub reason_code: u16,
    /// Unix seconds at issuance.
    pub issued_at: u64,
    /// Exclusive Unix deadline, absent for permanent restrictions.
    pub expires_at: Option<u64>,
    /// Nonzero identifier of the issuer.
    pub issued_by: u64,
    /// Optional evidence or incident reference, never a free-form complaint.
    pub incident: u64,
}
/// Original sanction and the first recorded release.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Record {
    /// Immutable issuance details.
    pub penalty: Penalty,
    /// Releasing operator and Unix time, if lifted.
    pub lifted: Option<(u64, u64)>,
}
impl Record {
    /// Check the deadline and manual release at the supplied time.
    pub fn active(&self, now: u64) -> bool {
        self.lifted.is_none()
            && self.penalty.issued_at <= now
            && self.penalty.expires_at.is_none_or(|end| end > now)
    }
}

/// Durable sanction history with authoritative cache validation.
#[derive(Clone)]
pub struct ModerationService {
    store: Store,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    cache: Arc<Mutex<Cache>>,
}
impl ModerationService {
    /// Use UTC seconds with a monotonic lower bound for this process.
    pub fn new(store: Store) -> Self {
        let clock = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
        };
        let (start, base) = (Instant::now(), clock());
        Self::with_clock(store, move || {
            clock().max(base.saturating_add(start.elapsed().as_secs()))
        })
    }
    /// The caller provides a trusted clock. Clamp backward jumps per process.
    pub fn with_clock(store: Store, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        let last = AtomicU64::new(0);
        Self {
            store,
            cache: Default::default(),
            clock: Arc::new(move || {
                let now = clock();
                now.max(last.fetch_max(now, Ordering::Relaxed))
            }),
        }
    }
    /// Check active matching restrictions without changing history.
    pub async fn is_restricted(&self, subject: &Subject, kind: PenaltyKind) -> io::Result<bool> {
        let history = self.history(subject).await?;
        let now = (self.clock)();
        Ok(history
            .0
            .iter()
            .any(|r| r.penalty.kind == kind && r.active(now)))
    }
    /// Read issuance history including expired and lifted sanctions.
    pub async fn list_penalties(&self, subject: &Subject) -> io::Result<Vec<Record>> {
        Ok(self.history(subject).await?.0.clone())
    }
    /// Persist one decision and allow replay with identical parameters.
    pub async fn apply_penalty(&self, penalty: Penalty) -> io::Result<Record> {
        self.issue(penalty, None).await
    }
    async fn issue(&self, penalty: Penalty, ladder: Option<&[u64]>) -> io::Result<Record> {
        use PenaltyKind::*;
        use Subject::*;
        let now = (self.clock)();
        if !matches!(
            (penalty.subject, penalty.kind),
            (Account(_) | Player(..), Ban | Mute)
                | (Ip(_), IpThrottle)
                | (Device(_), DeviceLimit)
                | (Region(_), RegionFreeze)
        ) || penalty.id == 0
            || penalty.issued_by == 0
            || penalty.reason_code == 0
            || penalty.issued_at > now
            || penalty
                .expires_at
                .is_some_and(|end| end <= penalty.issued_at)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.store
            .update(&penalty.subject.key()?, |history: &mut History| {
                let mut p = penalty;
                if let Some(steps) = ladder {
                    let previous = history
                        .0
                        .iter()
                        .take_while(|r| r.penalty.id != p.id)
                        .filter(|r| r.penalty.kind == p.kind)
                        .count();
                    let duration = steps[previous.min(steps.len() - 1)];
                    p.expires_at = Some(
                        p.issued_at
                            .checked_add(duration)
                            .ok_or(io::ErrorKind::InvalidInput)?,
                    );
                }
                if let Some(existing) = history.0.iter().find(|r| r.penalty.id == p.id) {
                    return if existing.penalty == p {
                        Ok(*existing)
                    } else {
                        Err(io::ErrorKind::AlreadyExists.into())
                    };
                }
                if history.0.len() >= 1024 {
                    return Err(io::ErrorKind::StorageFull.into());
                }
                let entry = Record {
                    penalty: p,
                    lifted: None,
                };
                history.0.push(entry);
                Ok(entry)
            })
            .await
    }
    /// Record the first release and preserve its actor on retries.
    pub async fn lift_penalty(
        &self,
        subject: &Subject,
        id: u64,
        operator: u64,
    ) -> io::Result<Record> {
        if operator == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let now = (self.clock)();
        self.store
            .update(&subject.key()?, |history: &mut History| {
                let record = history
                    .0
                    .iter_mut()
                    .find(|r| r.penalty.id == id)
                    .ok_or(io::ErrorKind::NotFound)?;
                record.lifted.get_or_insert((operator, now));
                Ok(*record)
            })
            .await
    }
}
