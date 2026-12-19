//! Shared, bounded storage for room checkpoints and application data.
//! Enable one or more of `postgres`, `mysql`, `redis` and `fjall`.
//! Open a database once per service and clone its handle for concurrent players.
//! A timeout or cancellation may leave a write committed. Reconcile before retrying.
//!
//! With the `fjall` feature, the following example needs no external service.
//!
//! ```
//! # #[cfg(feature = "fjall")]
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> std::io::Result<()> {
//! use liltwire_storage::{Database, PoolConfig};
//! let dir = tempfile::tempdir()?;
//! let db = Database::fjall(dir.path(), "demo", PoolConfig::default()).await?;
//! assert!(db.compare_exchange("score", None, b"1").await?);
//! assert!(!db.compare_exchange("score", None, b"2").await?);
//! assert_eq!(db.get("score").await?.as_deref(), Some(b"1".as_slice()));
//! # Ok(())
//! # }
//! # #[cfg(not(feature = "fjall"))]
//! # fn main() {}
//! ```
#![cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "redis",
    feature = "fjall"
))]

mod backend;
use backend::Backend;
use liltwire_game::storage::{CheckpointStore, Recovery, RoomSnapshot};
use std::{
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};

/// Limits shared by all clones. The outer deadline includes pool checkout.
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig {
    /// SQL pool size, Redis multiplexed connections, or Fjall blocking workers.
    pub max_connections: u32,
    /// Total active and waiting operations. Further arrivals get WouldBlock.
    pub max_in_flight: usize,
    /// SQL checkout, Redis connection or local worker acquisition deadline.
    pub acquire_timeout: Duration,
    /// Deadline for a complete read, compare-and-swap or checkpoint operation.
    pub operation_timeout: Duration,
    /// Maximum business value or serialized game payload in bytes.
    pub max_payload: usize,
    /// Bootstrap the SQL table on connect. Disable for pre-provisioned schemas.
    pub create_table: bool,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 4,
            max_in_flight: 64,
            acquire_timeout: Duration::from_secs(1),
            operation_timeout: Duration::from_secs(5),
            max_payload: 4 * 1024 * 1024,
            create_table: true,
        }
    }
}

impl PoolConfig {
    fn validate(&self, namespace: &str) -> io::Result<()> {
        if namespace.is_empty()
            || namespace.len() > 64
            || !namespace
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
            || !(1..=1024).contains(&self.max_connections)
            || !(1..=Semaphore::MAX_PERMITS).contains(&self.max_in_flight)
            || self.acquire_timeout.is_zero()
            || self.acquire_timeout > self.operation_timeout
            || tokio::time::Instant::now()
                .checked_add(self.operation_timeout)
                .is_none()
            || !(1..=256 * 1024 * 1024).contains(&self.max_payload)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid database namespace or pool limits",
            ));
        }
        Ok(())
    }
}

/// Local pool gauges and cumulative counters. Sampled independently.
#[derive(Debug, Clone, Copy)]
pub struct PoolStats {
    /// Open SQL connections or Redis managers. Embedded stores report zero.
    pub connections: usize,
    /// Operations holding an admission slot, including those waiting for a connection.
    pub in_flight: usize,
    /// Highest observed number of occupied admission slots across all clones.
    pub peak_in_flight: usize,
    /// Calls rejected before checkout because the shared operation budget was full.
    pub rejected: u64,
    /// Operations that reached a checkout or execution deadline. A write may still have committed.
    pub timed_out: u64,
}

struct Inner {
    backend: Backend,
    namespace: String,
    config: PoolConfig,
    slots: Arc<Semaphore>,
    peak: AtomicUsize,
    rejected: AtomicU64,
    timed_out: AtomicU64,
}

/// Clones share connections, concurrency limits and counters.
#[derive(Clone)]
pub struct Database(Arc<Inner>);

impl Database {
    fn new(backend: Backend, namespace: &str, config: PoolConfig) -> Self {
        Self(Arc::new(Inner {
            backend,
            namespace: namespace.to_owned(),
            config,
            slots: Arc::new(Semaphore::new(config.max_in_flight)),
            peak: AtomicUsize::new(0),
            rejected: AtomicU64::new(0),
            timed_out: AtomicU64::new(0),
        }))
    }

    /// Current SQL pool size, Redis manager count or zero for embedded storage.
    pub fn stats(&self) -> PoolStats {
        PoolStats {
            connections: self.0.backend.connections(),
            in_flight: self.0.config.max_in_flight - self.0.slots.available_permits(),
            peak_in_flight: self.0.peak.load(Relaxed),
            rejected: self.0.rejected.load(Relaxed),
            timed_out: self.0.timed_out.load(Relaxed),
        }
    }

    // A blocking job may outlive its caller. Keep its slot until that job exits.
    async fn run<T>(
        &self,
        operation: impl AsyncFnOnce(Arc<OwnedSemaphorePermit>) -> io::Result<T>,
    ) -> io::Result<T> {
        let slot = self.0.slots.clone().try_acquire_owned().map_err(|_| {
            self.0.rejected.fetch_add(1, Relaxed);
            ErrorKind::WouldBlock
        })?;
        self.0.peak.fetch_max(
            self.0.config.max_in_flight - self.0.slots.available_permits(),
            Relaxed,
        );
        let result = timeout(self.0.config.operation_timeout, operation(Arc::new(slot)))
            .await
            .unwrap_or_else(|_| Err(ErrorKind::TimedOut.into()));
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == ErrorKind::TimedOut)
        {
            self.0.timed_out.fetch_add(1, Relaxed);
        }
        result
    }

    fn data_key(&self, key: &str) -> io::Result<String> {
        if key.is_empty() || key.len() > 128 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(format!("lw:{}:data:{key}", self.0.namespace))
    }

    /// Read a business value, independent of the checkpoint namespace.
    ///
    /// Missing keys return `Ok(None)`. An existing empty value returns `Some(Vec::new())`.
    ///
    /// # Errors
    /// Keys must be 1 to 128 UTF-8 bytes. A stored value larger than the current
    /// policy returns `FileTooLarge`. Saturation returns `WouldBlock` before checkout.
    pub async fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let key = self.data_key(key)?;
        self.run(async |slot| {
            let result = self.0.backend.read(&key, false, &slot).await?;
            if result
                .as_ref()
                .is_some_and(|v| v.len() > self.max_payload())
            {
                return Err(ErrorKind::FileTooLarge.into());
            }
            Ok(result)
        })
        .await
    }

    /// Create if absent (None), or atomically replace an exact byte value.
    /// False indicates contention. Include a monotonic revision in application data.
    ///
    /// # Errors
    /// Invalid keys and oversized arguments fail before admission. A timeout
    /// or transport error may follow a committed write. Reconcile before retrying.
    pub async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        next: &[u8],
    ) -> io::Result<bool> {
        let key = self.data_key(key)?;
        if next.len() > self.max_payload() || expected.is_some_and(|v| v.len() > self.max_payload())
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.run(async |slot| {
            if expected == Some(next) {
                // Backends disagree about affected rows for an unchanged value.
                // Equality at the read is the linearization point for this no-op.
                return Ok(self.0.backend.read(&key, false, &slot).await?.as_deref() == expected);
            }
            self.0.backend.swap(&key, expected, next, &slot).await
        })
        .await
    }
}

impl CheckpointStore for Database {
    fn max_payload(&self) -> usize {
        self.0.config.max_payload
    }

    async fn save_checkpoint(&self, snapshot: RoomSnapshot) -> io::Result<RoomSnapshot> {
        if snapshot.room_id == 0
            || snapshot.epoch == 0
            || snapshot.payload.len() > self.max_payload()
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let key = format!("lw:{}:room:{}", self.0.namespace, snapshot.room_id);
        self.run(async |slot| {
            let bytes = snapshot.encode()?;
            loop {
                let head = self.0.backend.read(&key, false, &slot).await?;
                if let Some(old) = &head {
                    let prior = RoomSnapshot::decode(old, snapshot.room_id, self.max_payload())?;
                    if !snapshot.should_replace(&prior)? {
                        return Ok(());
                    }
                }
                // Atomic replacement also rotates the previous version. A race
                // must revalidate both epoch and tick against the new head.
                if self
                    .0
                    .backend
                    .swap(&key, head.as_deref(), &bytes, &slot)
                    .await?
                {
                    return Ok(());
                }
            }
        })
        .await?;
        Ok(snapshot)
    }

    async fn load_checkpoint(&self, room_id: u64) -> io::Result<Option<Recovery>> {
        if room_id == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let key = format!("lw:{}:room:{room_id}", self.0.namespace);
        self.run(async |slot| {
            let Some(bytes) = self.0.backend.read(&key, false, &slot).await? else {
                return Ok(None);
            };
            let decode = |data: &[u8]| RoomSnapshot::decode(data, room_id, self.max_payload());
            match decode(&bytes) {
                Ok(snapshot) => Ok(Some(Recovery {
                    snapshot,
                    used_previous: false,
                })),
                Err(e) if matches!(e.kind(), ErrorKind::InvalidData | ErrorKind::UnexpectedEof) => {
                    // A version or size policy mismatch can hide a valid new head.
                    // Only structurally damaged data allows a flagged fallback.
                    let previous = self.0.backend.read(&key, true, &slot).await?.ok_or(e)?;
                    Ok(Some(Recovery {
                        snapshot: decode(&previous)?,
                        used_previous: true,
                    }))
                }
                Err(e) => Err(e),
            }
        })
        .await
    }
}

#[cfg(all(test, feature = "fjall"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn clones_bound_waiters_and_recover_from_timeout_and_cancellation() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = PoolConfig {
            max_connections: 1,
            max_in_flight: 1,
            ..Default::default()
        };
        let db = Database::fjall(dir.path(), "test", config).await?;
        tokio::time::pause();
        let other = db.clone();
        let (ready, wait) = tokio::sync::oneshot::channel();
        let stalled = tokio::spawn(async move {
            other
                .run(async |_slot| {
                    ready.send(()).unwrap();
                    std::future::pending::<io::Result<()>>().await
                })
                .await
        });
        wait.await.unwrap();
        assert_eq!(db.get("a").await.unwrap_err().kind(), ErrorKind::WouldBlock);
        assert_eq!(db.stats().in_flight, 1);
        stalled.abort();
        assert!(stalled.await.unwrap_err().is_cancelled());
        assert_eq!(db.stats().in_flight, 0);
        let err = db
            .run(async |_slot| std::future::pending::<io::Result<()>>().await)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        let stats = db.stats();
        assert_eq!(
            (stats.peak_in_flight, stats.rejected, stats.timed_out),
            (1, 1, 1)
        );
        tokio::time::resume();
        assert_eq!(db.get("a").await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_head_is_flagged_and_never_overwritten() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::fjall(dir.path(), "test", PoolConfig::default()).await?;
        let first = RoomSnapshot {
            room_id: 42,
            epoch: 1,
            tick: 1,
            payload: vec![7],
        };
        db.save_checkpoint(first.clone()).await?;
        let head = first.encode()?;
        let mut broken = head.clone();
        *broken.last_mut().unwrap() ^= 1;
        assert!(
            db.run(async |slot| db
                .0
                .backend
                .swap("lw:test:room:42", Some(&head), &broken, &slot)
                .await)
                .await?
        );
        let recovery = db.load_checkpoint(42).await?.unwrap();
        assert!(recovery.used_previous);
        assert_eq!(recovery.snapshot, first);
        assert_eq!(
            db.save_checkpoint(first).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalid_limits_and_large_values_never_enter_the_pool() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let small = PoolConfig {
            max_payload: 1,
            ..Default::default()
        };
        for config in [
            PoolConfig {
                max_connections: 0,
                ..small
            },
            PoolConfig {
                max_in_flight: 0,
                ..small
            },
            PoolConfig {
                max_payload: 0,
                ..small
            },
            PoolConfig {
                acquire_timeout: Duration::ZERO,
                ..small
            },
            PoolConfig {
                operation_timeout: Duration::from_millis(1),
                ..small
            },
        ] {
            assert_eq!(
                config.validate("test").unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
        assert!(small.validate("wrong:scope").is_err());
        let db = Database::fjall(dir.path(), "test", small).await?;
        assert!(db.compare_exchange("a", None, b"12").await.is_err());
        assert!(db.get("").await.is_err());
        let snapshot = RoomSnapshot {
            room_id: 1,
            epoch: 1,
            tick: 0,
            payload: vec![1, 2],
        };
        assert!(db.save_checkpoint(snapshot).await.is_err());
        assert_eq!(db.stats().peak_in_flight, 0);
        Ok(())
    }
}
