//! Reserve callback identities independently of business fulfillment. A previously reserved
//! key still requires reconciliation with the order ledger.

use super::ReplayProtectionStore;
use crate::{Database, StoreError, StoreResult, async_trait};
use std::time::{SystemTime, UNIX_EPOCH};

/// Shared replay reservations for [`super::PaymentNotificationVerifier`].
///
/// Use a dedicated, non-evicting database namespace and synchronized clocks.
/// Each distinct callback key retains one row with an eight-byte expiry (Unix
/// seconds, big endian). Expired rows are reusable and need external cleanup
/// for physical reclamation. Durability follows the chosen database.
///
/// Reservation and order fulfillment are separate writes. An interruption
/// may leave a reservation without a completed order. Reconcile duplicates
/// against the application's durable order ledger before acknowledging them.
#[derive(Clone)]
pub struct DatabaseReplayStore {
    db: Database,
}

impl DatabaseReplayStore {
    /// Share the connection and operation limits of `db` across all callbacks.
    pub fn new(db: Database) -> Self {
        Self { db }
    }
}

fn now() -> StoreResult<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|_| StoreError::Unavailable)
}

#[async_trait]
impl ReplayProtectionStore for DatabaseReplayStore {
    async fn reserve(&self, key: &str, expires_at: u64) -> StoreResult<bool> {
        if expires_at <= now()? {
            return Ok(false);
        }
        // A provider's event ID alone can exceed the 128-byte database key limit.
        let row = format!(
            "payment-replay:v1:{}",
            blake3::hash(key.as_bytes()).to_hex()
        );
        let previous = self
            .db
            .get(&row)
            .await
            .map_err(|_| StoreError::Unavailable)?;
        if let Some(bytes) = previous.as_deref() {
            let expiry = u64::from_be_bytes(bytes.try_into().map_err(|_| StoreError::Unavailable)?);
            if expiry == 0 {
                return Err(StoreError::Unavailable);
            }
            if expiry > now()? {
                return Ok(false);
            }
        }
        // Only one concurrent writer can claim an absent or expired reservation.
        let reserved = self
            .db
            .compare_exchange(&row, previous.as_deref(), &expires_at.to_be_bytes())
            .await
            .map_err(|_| StoreError::Unavailable)?;
        if expires_at <= now()? {
            // A slow write must not authorize an event past its reservation.
            return Err(StoreError::Unavailable);
        }
        Ok(reserved)
    }
}
