//! At-least-once delivery for application workers.
//!
//! Use a stable event ID across retries. A lease token fences updates to the queue,
//! but it cannot prevent an external side effect after a worker loses its lease.
//! Deduplicate at the recipient, ideally in the same transaction as that effect.
//! Transport failures can leave the outcome of a mutation unknown.
//!
//! Only expose dead-letter listing and replay through authenticated operator APIs.
//! Keep payloads out of logs and use one queue namespace per application.

mod memory;
#[cfg(feature = "redis")]
mod redis;
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod sql;

pub use memory::MemoryOutbox;
#[cfg(feature = "redis")]
pub use redis::RedisOutbox;
#[cfg(any(feature = "postgres", feature = "mysql"))]
pub use sql::SqlOutbox;

use async_trait::async_trait;
use std::{
    fmt,
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn validate_id(id: Uuid) -> io::Result<()> {
    if id.is_nil() {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

fn validate_worker(value: &str) -> io::Result<()> {
    if !(1..=128).contains(&value.len()) || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

fn validate_limit(limit: usize) -> io::Result<()> {
    if !(1..=64).contains(&limit) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

fn millis(duration: Duration) -> io::Result<u64> {
    if duration < Duration::from_millis(1) || duration > Duration::from_secs(365 * 86400) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(duration.as_nanos().div_ceil(1_000_000) as u64)
}

fn delay_ms(duration: Duration) -> io::Result<u64> {
    if duration.is_zero() {
        Ok(0)
    } else {
        millis(duration)
    }
}

/// Immutable business event. Preserve its ID when retrying an ambiguous append.
#[derive(Clone, PartialEq, Eq)]
pub struct OutboxEvent {
    /// Unique non-nil ID, scoped to this queue.
    pub id: Uuid,
    /// One to 128 visible ASCII bytes.
    pub topic: String,
    /// Up to 256 KiB of application data.
    pub payload: Vec<u8>,
}

impl fmt::Debug for OutboxEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboxEvent")
            .field("id", &self.id)
            .field("topic", &self.topic)
            .field("payload_len", &self.payload.len())
            .finish()
    }
}

impl OutboxEvent {
    /// Generate a fresh ID. Invalid topics and oversized payloads are rejected.
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>) -> io::Result<Self> {
        let event = Self {
            id: Uuid::new_v4(),
            topic: topic.into(),
            payload: payload.into(),
        };
        event.validate()?;
        Ok(event)
    }

    fn validate(&self) -> io::Result<()> {
        validate_id(self.id)?;
        validate_worker(&self.topic)?;
        if self.payload.len() > 256 * 1024 {
            return Err(ErrorKind::FileTooLarge.into());
        }
        Ok(())
    }
}

/// A single attempt. Ownership expires even if the next worker uses the same name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxLease {
    /// Data delivered to the handler.
    pub event: OutboxEvent,
    /// Identity assigned to the dispatcher.
    pub worker: String,
    /// Unique for each claim, including claims after expiry.
    pub token: Uuid,
    /// One-based claim count since append or replay.
    pub attempt: u32,
}

impl OutboxLease {
    fn validate_owner(&self) -> io::Result<()> {
        validate_id(self.event.id)?;
        validate_id(self.token)?;
        validate_worker(&self.worker)
    }
}

/// Snapshot at the store's clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OutboxStats {
    /// All queued events, including leased and delayed entries.
    pub pending: u64,
    /// Events requiring operator action.
    pub dead: u64,
    /// Time since the oldest ready event became available, or zero if none.
    pub oldest_lag: Duration,
}

/// A worker queue. Lease mutations return false on mismatch or expiry.
/// Durations are 1 ms to 365 days, rounded up to milliseconds. An outstanding
/// ID remains reserved until acknowledgement, including during dead-letter retention.
#[async_trait]
pub trait OutboxStore: Send + Sync {
    /// Insert once. An outstanding ID returns AlreadyExists.
    async fn append(&self, event: OutboxEvent) -> io::Result<()>;
    /// Atomically reserve one available event. Worker names use 1–128 visible ASCII bytes.
    async fn claim(&self, worker: &str, ttl: Duration) -> io::Result<Option<OutboxLease>>;
    /// Reset a live claim's expiry from the current time.
    async fn renew(&self, lease: &OutboxLease, ttl: Duration) -> io::Result<bool>;
    /// Permanently remove a successfully handled event.
    async fn ack(&self, lease: &OutboxLease) -> io::Result<bool>;
    /// Release the lease and reschedule. Zero permits immediate retry.
    async fn retry(&self, lease: &OutboxLease, delay: Duration) -> io::Result<bool>;
    /// Stop automatic delivery until an operator requests replay.
    async fn dead_letter(&self, lease: &OutboxLease) -> io::Result<bool>;
    /// List dead letters with a page size from 1 to 64.
    async fn dead_letters(&self, limit: usize) -> io::Result<Vec<OutboxEvent>>;
    /// Requeue one dead letter, resetting its attempt count. False if absent.
    async fn replay(&self, id: Uuid) -> io::Result<bool>;
    /// Observe backlog and age without claiming work.
    async fn stats(&self) -> io::Result<OutboxStats>;
}

/// Completion receipts, scoped to one handler namespace. Keep receipts longer
/// than the longest retry/replay window. A check followed by a side effect is
/// not atomic. The side effect itself must tolerate redelivery.
#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    /// Whether an unexpired receipt exists.
    async fn contains(&self, id: Uuid) -> io::Result<bool>;
    /// Atomically insert a receipt, returning false for an existing live receipt.
    async fn record(&self, id: Uuid, ttl: Duration) -> io::Result<bool>;
}

/// Decision after one handler invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// The event was applied or had already been applied.
    Ack,
    /// Try again after the configured delay unless out of attempts.
    Retry,
    /// Quarantine the event immediately.
    DeadLetter,
}

/// Timing and failure policy for one serial worker.
#[derive(Debug, Clone, Copy)]
pub struct DispatcherConfig {
    /// Renew every third of this interval while handling a claim.
    pub lease_ttl: Duration,
    /// Idle wait when no event is available.
    pub poll_interval: Duration,
    /// Delay following a retryable failure.
    pub retry_delay: Duration,
    /// A retry decision at or beyond this attempt sends the event to dead letters.
    pub max_attempts: u32,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            poll_interval: Duration::from_millis(200),
            retry_delay: Duration::from_secs(1),
            max_attempts: 5,
        }
    }
}

/// An explicitly supervised worker. Each instance handles one event at a time.
pub struct OutboxDispatcher {
    queue: Arc<dyn OutboxStore>,
    worker: String,
    config: DispatcherConfig,
    handler_timeout: Option<Duration>,
    handler_timeouts: AtomicU64,
}

impl OutboxDispatcher {
    /// Validate worker identity, timing and attempt limits before claiming.
    pub fn new(
        queue: Arc<dyn OutboxStore>,
        worker: impl Into<String>,
        config: DispatcherConfig,
    ) -> io::Result<Self> {
        let worker = worker.into();
        validate_worker(&worker)?;
        millis(config.lease_ttl)?;
        millis(config.poll_interval)?;
        delay_ms(config.retry_delay)?;
        if config.max_attempts == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            queue,
            worker,
            config,
            handler_timeout: None,
            handler_timeouts: AtomicU64::new(0),
        })
    }

    /// Bound each handler attempt independently of lease renewals. An elapsed
    /// deadline drops the future and follows the normal retry/dead-letter
    /// policy. A remote side effect may still complete. Deduplicate by event ID.
    /// Store calls have separate deadlines. The default preserves unbounded waits.
    pub fn with_handler_timeout(mut self, limit: Duration) -> io::Result<Self> {
        if limit.is_zero() || limit > Duration::from_secs(86400) {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.handler_timeout = Some(limit);
        Ok(self)
    }

    /// Number of timed-out attempts observed by this dispatcher.
    pub fn handler_timeouts(&self) -> u64 {
        self.handler_timeouts.load(Relaxed)
    }

    /// Stop accepting work on cancellation and finish an in-flight handler.
    /// Use [Self::with_handler_timeout] to bound cooperative handlers. Dropping this future aborts
    /// processing and a remaining lease will expire. Store errors or lease
    /// loss stop the worker so its supervisor can report and restart it.
    pub async fn run<F: Future<Output = Delivery> + Send>(
        &self,
        stop: CancellationToken,
        handler: impl Fn(Arc<OutboxLease>) -> F + Send,
    ) -> io::Result<()> {
        let ttl = self.config.lease_ttl;
        let lost = || io::Error::new(ErrorKind::TimedOut, "outbox lease lost");
        loop {
            // The memory store and the handler may both complete synchronously.
            tokio::task::consume_budget().await;
            let mut started = Instant::now();
            let claim = tokio::select! {
                biased;
                () = stop.cancelled() => return Ok(()),
                result = self.queue.claim(&self.worker, ttl) => result?,
            };
            let Some(lease) = claim else {
                tokio::select! {
                    () = stop.cancelled() => return Ok(()),
                    () = sleep(self.config.poll_interval) => continue,
                }
            };
            if Instant::now() >= started + ttl {
                return Err(lost());
            }
            let lease = Arc::new(lease);
            let deadline = self.handler_timeout.map(|limit| Instant::now() + limit);
            let attempt = handler(lease.clone());
            let delivery = async move {
                let Some(deadline) = deadline else {
                    return attempt.await;
                };
                tokio::select! {
                    biased;
                    () = sleep_until(deadline) => {
                        self.handler_timeouts.fetch_add(1, Relaxed);
                        Delivery::Retry
                    }
                    outcome = attempt => outcome,
                }
            };
            tokio::pin!(delivery);
            let outcome = loop {
                let expires = started + ttl;
                if Instant::now() >= expires {
                    return Err(lost());
                }
                tokio::select! {
                    biased;
                    // Give the handler a chance to complete even when renewal
                    // latency routinely exceeds one third of the TTL.
                    outcome = &mut delivery => break outcome,
                    () = sleep_until(started + ttl / 3) => {
                        started = Instant::now();
                        if !timeout_at(expires, self.queue.renew(&lease, ttl)).await?? {
                            return Err(lost());
                        }
                    }
                }
            };
            let success = match outcome {
                Delivery::Ack => self.queue.ack(&lease).await?,
                Delivery::Retry if lease.attempt < self.config.max_attempts => {
                    self.queue.retry(&lease, self.config.retry_delay).await?
                }
                Delivery::Retry | Delivery::DeadLetter => self.queue.dead_letter(&lease).await?,
            };
            if !success {
                return Err(lost());
            }
        }
    }
}
