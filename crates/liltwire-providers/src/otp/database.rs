//! Persist challenge transitions with conditional replacement. A rejected verification can
//! still consume an attempt, so write the resulting state before returning the decision.

use super::{Action, OtpOperation, OtpRecord, OtpStore};
use crate::{Database, ProviderError, ProviderResult, async_trait};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Atomic OTP storage using a Liltwire database shared across service instances.
///
/// Use synchronized clocks and a dedicated namespace without eviction. Each
/// recipient-purpose pair uses one row, replaced after cooldown. Expiration is
/// logical. Reclaim inactive rows only after both deadlines have elapsed.
/// On an ambiguous write failure the challenge may already be consumed.
#[derive(Clone)]
pub struct DatabaseOtpStore {
    db: Database,
}

impl DatabaseOtpStore {
    /// Share the connection pool and deadlines of `db`.
    pub fn new(db: Database) -> Self {
        Self { db }
    }
}

fn now() -> ProviderResult<Duration> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ProviderError::Unavailable)
}

fn decode(bytes: &[u8]) -> ProviderResult<OtpRecord> {
    match postcard::take_from_bytes(bytes) {
        Ok((record, [])) => Ok(record),
        _ => Err(ProviderError::Unavailable),
    }
}

#[async_trait]
impl OtpStore for DatabaseOtpStore {
    async fn apply(&self, key: [u8; 32], operation: OtpOperation) -> ProviderResult<()> {
        let row = format!("otp:v1:{}", hex::encode(key));
        // Limit retries under contention. Never retry an ambiguous write.
        for _ in 0..8 {
            let bytes = self
                .db
                .get(&row)
                .await
                .map_err(|_| ProviderError::Unavailable)?;
            let old = bytes.as_deref().map(decode).transpose()?;
            let mut next = old;
            let result = operation.apply(&mut next, now()?);
            if old == next {
                return result;
            }
            // A wrong code must persist the reduced attempt budget too.
            let record = next.ok_or(ProviderError::Unavailable)?;
            let encoded = postcard::to_allocvec(&record).map_err(|_| ProviderError::Unavailable)?;
            if self
                .db
                .compare_exchange(&row, bytes.as_deref(), &encoded)
                .await
                .map_err(|_| ProviderError::Unavailable)?
            {
                if result.is_ok()
                    && !matches!(operation.action, Action::Cancel)
                    && now()? >= record.expires_at
                {
                    return Err(ProviderError::Unavailable);
                }
                return result;
            }
        }
        Err(ProviderError::Unavailable)
    }
}
