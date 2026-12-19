//! Independent authentication state. Use the same store namespace for every
//! process accepting the same credentials. Memory stores forget state on restart
//! and refuse new keys at 65,536 live entries instead of evicting valid keys.
//!
//! This example assumes the issuer, signature, claims and deadline have already
//! been verified. Reserving a ticket does not authenticate its contents.
//!
//! ```
//! use liltwire_adapters::state::{
//!     AccountVersionStore, MemoryAccountVersionStore, MemoryReplayStore,
//!     MutableAccountVersionStore, ReplayStore,
//! };
//! use std::time::{Duration, SystemTime};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> std::io::Result<()> {
//! let versions = MemoryAccountVersionStore::new();
//! let tickets = MemoryReplayStore::new();
//! versions.raise(17, 3).await?;
//! let expires = SystemTime::now() + Duration::from_secs(60);
//! let generation = 4;
//! assert!(generation >= versions.minimum_generation(17).await?);
//! assert!(tickets.reserve("issuer-7/login-42", expires).await?);
//! assert!(!tickets.reserve("issuer-7/login-42", expires).await?);
//! # Ok(())
//! # }
//! ```

use crate::SessionId;
use async_trait::async_trait;
use std::{
    collections::{BTreeSet, HashMap},
    io::{self, ErrorKind},
    sync::Mutex,
    time::{Duration, SystemTime},
};
use subtle::ConstantTimeEq;
use tokio::time::Instant;

#[cfg(feature = "redis")]
mod redis_store;
#[cfg(feature = "redis")]
pub use redis_store::{RedisAccountVersionStore, RedisOtpStore, RedisReplayStore};
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod sql;
#[cfg(any(feature = "postgres", feature = "mysql"))]
pub use sql::SqlAccountVersionStore;

const CAPACITY: usize = 65_536;

/// Read the minimum acceptable generation of an authenticated account.
#[async_trait]
pub trait AccountVersionStore: Send + Sync {
    /// Missing accounts have a floor of zero. Reject invalid IDs and propagate
    /// storage failures so the caller cannot mistake an outage for a new account.
    async fn minimum_generation(&self, account_id: u64) -> io::Result<u64>;
}

/// Restrict this write capability to trusted revocation flows.
#[async_trait]
pub trait MutableAccountVersionStore: AccountVersionStore {
    /// Atomically raise the floor to at least `generation` and return the
    /// resulting floor. Retrying the same update is safe.
    async fn raise(&self, account_id: u64, generation: u64) -> io::Result<u64>;
}

fn check_account(id: u64) -> io::Result<()> {
    if id == 0 {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

/// Process-local revocation floors.
#[derive(Default)]
pub struct MemoryAccountVersionStore(Mutex<HashMap<u64, u64>>);

impl MemoryAccountVersionStore {
    /// Start with no revoked generations.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AccountVersionStore for MemoryAccountVersionStore {
    async fn minimum_generation(&self, account_id: u64) -> io::Result<u64> {
        check_account(account_id)?;
        let accounts = self.0.lock().expect("account versions poisoned");
        Ok(accounts.get(&account_id).copied().unwrap_or(0))
    }
}

#[async_trait]
impl MutableAccountVersionStore for MemoryAccountVersionStore {
    async fn raise(&self, account_id: u64, generation: u64) -> io::Result<u64> {
        check_account(account_id)?;
        let mut accounts = self.0.lock().expect("account versions poisoned");
        if generation == 0 {
            return Ok(accounts.get(&account_id).copied().unwrap_or(0));
        }
        if accounts.len() == CAPACITY && !accounts.contains_key(&account_id) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let floor = accounts.entry(account_id).or_default();
        *floor = (*floor).max(generation);
        Ok(*floor)
    }
}

// An expiration index avoids rescanning all live entries on every login.
// Remove old deadlines on replacement to bound both indexes by the same cap.
type Key = [u8; 32];
struct Expiring<T, V> {
    by_key: HashMap<Key, (T, V)>,
    by_time: BTreeSet<(T, Key)>,
}

impl<T, V> Default for Expiring<T, V> {
    fn default() -> Self {
        Self {
            by_key: HashMap::new(),
            by_time: BTreeSet::new(),
        }
    }
}

impl<T: Ord + Copy, V> Expiring<T, V> {
    fn purge(&mut self, now: T) {
        while let Some(&(deadline, key)) = self.by_time.first() {
            if deadline > now {
                break;
            }
            self.by_time.pop_first();
            self.by_key.remove(&key);
        }
    }

    fn insert(&mut self, key: Key, deadline: T, value: V) -> io::Result<()> {
        if self.by_key.len() == CAPACITY && !self.by_key.contains_key(&key) {
            return Err(ErrorKind::WouldBlock.into());
        }
        if let Some((old, _)) = self.by_key.insert(key, (deadline, value)) {
            self.by_time.remove(&(old, key));
        }
        self.by_time.insert((deadline, key));
        Ok(())
    }
}

/// Reject replay of previously verified, unexpired one-time tickets.
#[async_trait]
pub trait ReplayStore: Send + Sync {
    /// Exactly one caller may reserve a ticket until its authenticated expiry.
    /// Expired tickets and duplicates return false. IDs must be nonblank, free
    /// of controls and at most 256 bytes. Invalid input, deadlines more than
    /// a day away and backend failures return an error.
    async fn reserve(&self, ticket_id: &str, expires_at: SystemTime) -> io::Result<bool> {
        self.reserve_for(ticket_id, expires_at, SessionId::new_v4())
            .await
    }

    /// Reserve for one admission attempt. A fresh owner ID fences delayed
    /// rollbacks when a rejected client retries the same ticket.
    async fn reserve_for(
        &self,
        ticket_id: &str,
        expires_at: SystemTime,
        owner: SessionId,
    ) -> io::Result<bool>;

    /// Only the successful reserver may roll back a definite admission refusal,
    /// exactly once and before accepting the ticket. Never retry after a timeout
    /// or release an ambiguous result. Unmatched or expired reservations are ignored.
    async fn release(
        &self,
        ticket_id: &str,
        expires_at: SystemTime,
        owner: SessionId,
    ) -> io::Result<()>;
}

fn check_text(text: &str, max_bytes: usize) -> io::Result<()> {
    if text.len() > max_bytes || text.trim().is_empty() || text.chars().any(char::is_control) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

fn ticket_key(id: &str, expires_at: SystemTime, now: SystemTime) -> io::Result<Option<Key>> {
    check_text(id, 256)?;
    let ttl = expires_at.duration_since(now).unwrap_or_default();
    if ttl > Duration::from_hours(24) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok((!ttl.is_zero()).then(|| *blake3::hash(id.as_bytes()).as_bytes()))
}

/// Single-process replay protection, with absolute expiry from the ticket.
#[derive(Default)]
pub struct MemoryReplayStore(Mutex<Expiring<SystemTime, SessionId>>);

impl MemoryReplayStore {
    /// Start an empty ticket namespace.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ReplayStore for MemoryReplayStore {
    async fn reserve_for(
        &self,
        ticket_id: &str,
        expires_at: SystemTime,
        owner: SessionId,
    ) -> io::Result<bool> {
        if owner.is_nil() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut tickets = self.0.lock().expect("replay store poisoned");
        let now = SystemTime::now();
        let Some(key) = ticket_key(ticket_id, expires_at, now)? else {
            return Ok(false);
        };
        tickets.purge(now);
        if tickets.by_key.contains_key(&key) {
            return Ok(false);
        }
        tickets.insert(key, expires_at, owner)?;
        Ok(true)
    }

    async fn release(
        &self,
        ticket_id: &str,
        expires_at: SystemTime,
        owner: SessionId,
    ) -> io::Result<()> {
        let mut tickets = self.0.lock().expect("replay store poisoned");
        if let Some(key) = ticket_key(ticket_id, expires_at, SystemTime::now())?
            && tickets.by_key.get(&key) == Some(&(expires_at, owner))
        {
            tickets.by_time.remove(&(expires_at, key));
            tickets.by_key.remove(&key);
        }
        Ok(())
    }
}

/// A challenge is invalidated by this many failed verifications.
pub const OTP_MAX_ATTEMPTS: u8 = 5;

/// A digest supplied by a trusted issuer. Use a keyed digest bound to subject
/// and purpose. Keep plaintext codes and the key outside this store. Phone
/// providers with challenge IDs use the separate provider OTP contract.
pub struct OtpRecord {
    /// Opaque recipient identifier, up to 320 bytes.
    pub subject_key: String,
    /// Application-defined action, up to 64 bytes.
    pub purpose: String,
    /// Fixed-length candidate digest.
    pub code_digest: [u8; 32],
}

/// Outcome of issuing a challenge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OtpCreateResult {
    /// The challenge replaced any previous code for the same subject and purpose.
    Stored,
    /// A previous issuance still excludes a new one.
    Cooldown,
}

/// Atomic challenge creation and consumption, scoped by subject and purpose.
#[async_trait]
pub trait OtpStore: Send + Sync {
    /// Accept positive whole milliseconds up to one day. The cooldown survives
    /// consumption, attempt exhaustion and expiry of the challenge itself.
    async fn create(
        &self,
        record: OtpRecord,
        ttl: Duration,
        cooldown: Duration,
    ) -> io::Result<OtpCreateResult>;

    /// Consume one attempt or the whole challenge on success. Missing, expired,
    /// exhausted and mismatched challenges all return false.
    async fn verify(
        &self,
        subject_key: &str,
        purpose: &str,
        code_digest: &[u8; 32],
    ) -> io::Result<bool>;
}

fn otp_key(subject: &str, purpose: &str) -> io::Result<Key> {
    check_text(subject, 320)?;
    check_text(purpose, 64)?;
    // NUL cannot occur in either field, so the boundary is unambiguous.
    Ok(*blake3::hash(format!("{subject}\0{purpose}").as_bytes()).as_bytes())
}

fn check_timing(ttl: Duration, cooldown: Duration) -> io::Result<()> {
    for duration in [ttl, cooldown] {
        if duration.is_zero()
            || duration > Duration::from_hours(24)
            || !duration.subsec_nanos().is_multiple_of(1_000_000)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
    }
    Ok(())
}

struct Challenge {
    digest: [u8; 32],
    expires: Instant,
    resend: Instant,
    attempts: u8,
}

/// Process-local OTP state driven by the Tokio monotonic clock.
#[derive(Default)]
pub struct MemoryOtpStore(Mutex<Expiring<Instant, Challenge>>);

impl MemoryOtpStore {
    /// Start without challenges or cooldowns.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl OtpStore for MemoryOtpStore {
    async fn create(
        &self,
        record: OtpRecord,
        ttl: Duration,
        cooldown: Duration,
    ) -> io::Result<OtpCreateResult> {
        check_timing(ttl, cooldown)?;
        let key = otp_key(&record.subject_key, &record.purpose)?;
        let mut entries = self.0.lock().expect("OTP store poisoned");
        let now = Instant::now();
        entries.purge(now);
        if entries
            .by_key
            .get(&key)
            .is_some_and(|(_, item)| item.resend > now)
        {
            return Ok(OtpCreateResult::Cooldown);
        }
        entries.insert(
            key,
            now + ttl.max(cooldown),
            Challenge {
                digest: record.code_digest,
                expires: now + ttl,
                resend: now + cooldown,
                attempts: OTP_MAX_ATTEMPTS,
            },
        )?;
        Ok(OtpCreateResult::Stored)
    }

    async fn verify(
        &self,
        subject_key: &str,
        purpose: &str,
        code_digest: &[u8; 32],
    ) -> io::Result<bool> {
        let key = otp_key(subject_key, purpose)?;
        let mut entries = self.0.lock().expect("OTP store poisoned");
        let now = Instant::now();
        entries.purge(now);
        let Some((deadline, challenge)) = entries.by_key.get_mut(&key) else {
            return Ok(false);
        };
        if challenge.expires <= now || challenge.attempts == 0 {
            return Ok(false);
        }
        let matches = bool::from(challenge.digest.ct_eq(code_digest));
        challenge.attempts = if matches { 0 } else { challenge.attempts - 1 };
        if challenge.attempts == 0 {
            // Consumed challenges only need to occupy a slot until resend.
            challenge.digest = [0; 32];
            let resend = challenge.resend;
            let previous = std::mem::replace(deadline, resend);
            if previous != resend {
                entries.by_time.remove(&(previous, key));
                entries.by_time.insert((resend, key));
            }
        }
        Ok(matches)
    }
}
