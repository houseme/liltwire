//! Purpose-bound phone challenges. Return only the challenge ID to the caller,
//! send codes over a separate channel and apply host-level quotas before issuance.

pub use crate::identity::{OtpSender, OtpVerifier};
use crate::{ProviderError, ProviderResult, async_trait};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::time::Instant;
use zeroize::Zeroizing;

#[cfg(any(
    feature = "redis",
    feature = "mysql",
    feature = "postgres",
    feature = "fjall"
))]
mod database;
#[cfg(any(
    feature = "redis",
    feature = "mysql",
    feature = "postgres",
    feature = "fjall"
))]
pub use database::DatabaseOtpStore;

/// Settings applied when reserving a challenge.
#[derive(Clone, Copy, Debug)]
pub struct OtpConfig {
    /// Number of decimal digits, from 4 to 10.
    pub digits: usize,
    /// Lifetime measured from reservation, including delivery time.
    pub ttl: Duration,
    /// Minimum interval between issues for one phone and purpose.
    pub cooldown: Duration,
    /// Lock the challenge after this many wrong guesses.
    pub max_attempts: u32,
}

impl Default for OtpConfig {
    fn default() -> Self {
        Self {
            digits: 6,
            ttl: Duration::from_secs(300),
            cooldown: Duration::from_secs(60),
            max_attempts: 5,
        }
    }
}

/// Delivery was accepted by the sender. A subsequent issue invalidates this ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtpChallenge {
    /// Random opaque ID to include in the phone credential.
    pub id: String,
    /// Remaining validity at sender acknowledgement.
    pub expires_in: Duration,
}

/// Opaque persistent state. Stores no plaintext phone number or code.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OtpRecord {
    id: [u8; 16],
    digest: [u8; 32],
    remaining: u32,
    expires_at: Duration,
    resend_at: Duration,
}

impl OtpRecord {
    /// A store may reclaim this record once both challenge and cooldown have ended.
    pub fn is_expired(&self, now: Duration) -> bool {
        now >= self.reclaim_at()
    }

    fn reclaim_at(&self) -> Duration {
        if self.remaining == 0 {
            self.resend_at
        } else {
            self.resend_at.max(self.expires_at)
        }
    }
}

/// Atomic transition requested by the service. An operation contains no plaintext credentials.
pub struct OtpOperation {
    id: [u8; 16],
    action: Action,
}

enum Action {
    Issue(OtpConfig, [u8; 32]),
    Confirm,
    Verify([u8; 32]),
    Cancel,
}

impl OtpOperation {
    /// Apply within a transaction, using one consistent clock for the store.
    /// Commit changed records even on rejection, as a failed guess consumes an attempt.
    pub fn apply(&self, slot: &mut Option<OtpRecord>, now: Duration) -> ProviderResult<()> {
        match self.action {
            Action::Issue(config, digest) => {
                if let Some(record) = slot
                    && now < record.resend_at
                {
                    return Err(ProviderError::RateLimited {
                        retry_after: Some(record.resend_at - now),
                    });
                }
                *slot = Some(OtpRecord {
                    id: self.id,
                    digest,
                    remaining: config.max_attempts,
                    expires_at: now
                        .checked_add(config.ttl)
                        .ok_or(ProviderError::Unavailable)?,
                    resend_at: now
                        .checked_add(config.cooldown)
                        .ok_or(ProviderError::Unavailable)?,
                });
            }
            Action::Confirm => {
                if !slot.is_some_and(|r| r.id == self.id && r.remaining > 0 && now < r.expires_at) {
                    return Err(ProviderError::Unavailable);
                }
            }
            Action::Verify(digest) => {
                let record = slot
                    .as_mut()
                    .filter(|r| r.id == self.id && r.remaining > 0 && now < r.expires_at)
                    .ok_or(ProviderError::InvalidCredentials)?;
                if !bool::from(record.digest.ct_eq(&digest)) {
                    record.remaining -= 1;
                    return Err(ProviderError::InvalidCredentials);
                }
                record.remaining = 0;
            }
            Action::Cancel => {
                // A slow delivery may fail after a newer reservation has replaced it.
                if let Some(record) = slot
                    && record.id == self.id
                {
                    record.remaining = 0;
                }
            }
        }
        Ok(())
    }
}

/// Storage shared by all issuers and verifiers for a secret.
#[async_trait]
pub trait OtpStore: Send + Sync {
    /// Load by opaque recipient-purpose key, run [OtpOperation::apply], and commit
    /// any change atomically before returning the operation result. On conflict
    /// retry with the latest state. Storage failure must never grant access.
    async fn apply(&self, key: [u8; 32], operation: OtpOperation) -> ProviderResult<()>;
}

/// Bounded, process-local challenge and cooldown storage.
pub struct MemoryOtpStore {
    capacity: usize,
    epoch: Instant,
    records: Mutex<Records>,
}

#[derive(Default)]
struct Records {
    entries: HashMap<[u8; 32], OtpRecord>,
    // One deadline per key, even under repeated resends.
    deadlines: BTreeSet<(Duration, [u8; 32])>,
}

impl MemoryOtpStore {
    /// Limit the number of live recipient-purpose pairs.
    pub fn new(capacity: usize) -> ProviderResult<Self> {
        if capacity == 0 {
            return Err(ProviderError::Config("empty OTP store capacity".into()));
        }
        Ok(Self {
            capacity,
            epoch: Instant::now(),
            records: Mutex::default(),
        })
    }
}

#[async_trait]
impl OtpStore for MemoryOtpStore {
    async fn apply(&self, key: [u8; 32], operation: OtpOperation) -> ProviderResult<()> {
        let mut records = self
            .records
            .lock()
            .map_err(|_| ProviderError::Unavailable)?;
        let now = self.epoch.elapsed();
        let old = records.entries.get(&key).copied();
        let mut slot = old;
        if slot.is_none()
            && matches!(operation.action, Action::Issue(..))
            && records.entries.len() == self.capacity
        {
            // Reclaim only the one slot needed for admission, even after a mass expiry.
            let Some(&(at, expired)) = records.deadlines.first() else {
                return Err(ProviderError::Unavailable);
            };
            if at > now {
                return Err(ProviderError::Unavailable);
            }
            records.deadlines.pop_first();
            records.entries.remove(&expired);
        }
        let result = operation.apply(&mut slot, now);
        if let Some(record) = slot
            && slot != old
        {
            let at = record.reclaim_at();
            let previous = old.map(|r| r.reclaim_at());
            if previous != Some(at) {
                if let Some(deadline) = previous {
                    records.deadlines.remove(&(deadline, key));
                }
                records.deadlines.insert((at, key));
            }
            records.entries.insert(key, record);
        }
        result
    }
}

/// Clone to share the same sender and store with [crate::identity::PhoneProvider].
#[derive(Clone)]
pub struct OtpService {
    config: OtpConfig,
    secret: Arc<Zeroizing<Vec<u8>>>,
    sender: Arc<dyn OtpSender>,
    store: Arc<dyn OtpStore>,
}

impl OtpService {
    /// Supply at least 32 random secret bytes. All replicas must agree on
    /// the secret and configuration. Rotating the secret invalidates old IDs.
    pub fn new(
        config: OtpConfig,
        secret: Vec<u8>,
        sender: Arc<dyn OtpSender>,
        store: Arc<dyn OtpStore>,
    ) -> ProviderResult<Self> {
        let secret = Zeroizing::new(secret);
        if !(4..=10).contains(&config.digits)
            || config.max_attempts == 0
            || config.ttl.is_zero()
            || config.cooldown.is_zero()
            || Instant::now()
                .checked_add(config.ttl.max(config.cooldown))
                .is_none()
            || secret.len() < 32
        {
            return Err(ProviderError::Config("invalid OTP settings".into()));
        }
        Ok(Self {
            config,
            secret: Arc::new(secret),
            sender,
            store,
        })
    }

    /// Single-process service for up to 4096 live phone-purpose pairs.
    pub fn with_memory(
        config: OtpConfig,
        secret: Vec<u8>,
        sender: Arc<dyn OtpSender>,
    ) -> ProviderResult<Self> {
        Self::new(config, secret, sender, Arc::new(MemoryOtpStore::new(4096)?))
    }

    fn mac(&self, fields: &[&[u8]]) -> ProviderResult<[u8; 32]> {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.secret).map_err(|_| ProviderError::Unavailable)?;
        for field in fields {
            mac.update(field);
        }
        Ok(mac.finalize().into_bytes().into())
    }

    fn key(&self, phone: &str, purpose: &str) -> ProviderResult<[u8; 32]> {
        if !(8..=16).contains(&phone.len())
            || !phone.starts_with('+')
            || phone.starts_with("+0")
            || !phone[1..].bytes().all(|b| b.is_ascii_digit())
            || !(1..=64).contains(&purpose.len())
            || !purpose
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(ProviderError::InvalidCredentials);
        }
        self.mac(&[
            b"otp/subject\0",
            phone.as_bytes(),
            b"\0",
            purpose.as_bytes(),
        ])
    }

    /// Reserve a challenge before sending to a canonical E.164 phone number.
    /// Delivery failures invalidate the challenge and retain its cooldown.
    /// Requires a Tokio timer. Delivery shares the challenge's lifetime.
    pub async fn issue(&self, phone: &str, purpose: &str) -> ProviderResult<OtpChallenge> {
        let key = self.key(phone, purpose)?;
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(|_| ProviderError::Unavailable)?;
        let width = self.config.digits;
        let range = 10_u64.pow(width as u32);
        // Sample a multiple of the range so all codes, including 000000, are equiprobable.
        let code = loop {
            let n = getrandom::u64().map_err(|_| ProviderError::Unavailable)?;
            if n < u64::MAX - u64::MAX % range {
                break Zeroizing::new(format!("{:0width$}", n % range));
            }
        };
        let digest = self.mac(&[b"otp/code\0", &key, &id, code.as_bytes()])?;
        let started = Instant::now();
        self.store
            .apply(
                key,
                OtpOperation {
                    id,
                    action: Action::Issue(self.config, digest),
                },
            )
            .await?;
        let deadline = started + self.config.ttl;
        if Instant::now() >= deadline {
            return Err(ProviderError::Unavailable);
        }
        let delivery =
            tokio::time::timeout_at(deadline, self.sender.send_code(phone, &code, purpose))
                .await
                .unwrap_or(Err(ProviderError::Unavailable));
        drop(code);
        if let Err(error) = delivery {
            self.store
                .apply(
                    key,
                    OtpOperation {
                        id,
                        action: Action::Cancel,
                    },
                )
                .await?;
            return Err(error);
        }
        // Only a slow delivery can overlap a replacement. Keep the normal path
        // to one store operation and never consume a guess during confirmation.
        if started.elapsed() >= self.config.cooldown {
            self.store
                .apply(
                    key,
                    OtpOperation {
                        id,
                        action: Action::Confirm,
                    },
                )
                .await?;
        }
        let expires_in = self.config.ttl.saturating_sub(started.elapsed());
        if expires_in.is_zero() {
            return Err(ProviderError::Unavailable);
        }
        Ok(OtpChallenge {
            id: hex::encode(id),
            expires_in,
        })
    }
}

#[async_trait]
impl OtpVerifier for OtpService {
    async fn verify(
        &self,
        challenge_id: &str,
        phone: &str,
        code: &str,
        purpose: &str,
    ) -> ProviderResult<()> {
        let key = self.key(phone, purpose)?;
        let mut id = [0; 16];
        if code.len() != self.config.digits
            || !code.bytes().all(|b| b.is_ascii_digit())
            || hex::decode_to_slice(challenge_id, &mut id).is_err()
        {
            return Err(ProviderError::InvalidCredentials);
        }
        let digest = self.mac(&[b"otp/code\0", &key, &id, code.as_bytes()])?;
        self.store
            .apply(
                key,
                OtpOperation {
                    id,
                    action: Action::Verify(digest),
                },
            )
            .await
    }
}
