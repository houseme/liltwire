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

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub enum Subject {
    Account(u64),
    Player(u32, u32, u64),
    Device([u8; 32]),
    Ip(IpAddr),
    Region(u32),
}
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub enum PenaltyKind {
    Ban,
    Mute,
    DeviceLimit,
    IpThrottle,
    RegionFreeze,
}
/// Audit fields use numeric identifiers. All timestamps are UTC seconds.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Penalty {
    pub id: u64,
    pub subject: Subject,
    pub kind: PenaltyKind,
    pub reason_code: u16,
    pub issued_at: u64,
    pub expires_at: Option<u64>,
    pub issued_by: u64,
    /// Optional evidence or incident reference, never a free-form complaint.
    pub incident: u64,
}
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Record {
    pub penalty: Penalty,
    pub lifted: Option<(u64, u64)>,
}
impl Record {
    pub fn active(&self, now: u64) -> bool {
        self.lifted.is_none()
            && self.penalty.issued_at <= now
            && self.penalty.expires_at.is_none_or(|end| end > now)
    }
}

#[derive(Clone)]
pub struct ModerationService {
    store: Store,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    cache: Arc<Mutex<Cache>>,
}
impl ModerationService {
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
    pub async fn is_restricted(&self, subject: &Subject, kind: PenaltyKind) -> io::Result<bool> {
        let history = self.history(subject).await?;
        let now = (self.clock)();
        Ok(history
            .0
            .iter()
            .any(|r| r.penalty.kind == kind && r.active(now)))
    }
    pub async fn list_penalties(&self, subject: &Subject) -> io::Result<Vec<Record>> {
        Ok(self.history(subject).await?.0.clone())
    }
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
