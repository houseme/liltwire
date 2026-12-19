//! Redis delivery for gateway push and control messages. Consumer-group recovery can
//! redeliver a pending entry after a worker exits.

use super::{
    Handler, Invalidation, InvalidationBus, MAX_PAYLOAD, Message, PushRequest, PushTransport,
    SessionControl, SessionControlTransport, require,
};
use crate::{SessionId, redis::RedisBackend, valid_name};
use async_trait::async_trait;
use futures_util::StreamExt;
use redis::{
    cmd,
    streams::{StreamAutoClaimReply, StreamId, StreamReadReply},
};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    io::{self, ErrorKind},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

/// Redis Streams consumer options. Each replica needs a unique consumer ID.
#[derive(Clone, Debug)]
pub struct StreamConfig {
    /// Default is a fresh UUID.
    pub consumer_id: String,
    /// Exact entry limit per stream. Size for the longest expected outage.
    pub max_len: usize,
    /// Pending entries become eligible for redelivery after this duration.
    pub claim_idle: Duration,
    /// Dedicated XREADGROUP blocking timeout between 1 ms and 1 s.
    pub block_timeout: Duration,
    /// Maximum entries per read or claim, capped at 256.
    pub batch_size: usize,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            consumer_id: SessionId::new_v4().to_string(),
            max_len: 4096,
            claim_idle: Duration::from_secs(30),
            block_timeout: Duration::from_millis(500),
            batch_size: 32,
        }
    }
}

/// Aggregated local activity across this bus's subscriptions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SubscriptionStats {
    /// Successful handler calls, including possible duplicates.
    pub delivered: u64,
    /// Handler errors, including retryable stream messages.
    pub failed: u64,
    /// Malformed messages discarded without calling the handler.
    pub malformed: u64,
    /// Stream entries reclaimed after an acknowledgement gap.
    pub reclaimed: u64,
    /// Subscription restarts after connection or command failure.
    pub reconnects: u64,
}

/// Redis 6.2+ streams for push and control, standalone Pub/Sub for cache
/// hints. One consumer group per gateway stream. Keep gateway IDs stable
/// and unique. MAXLEN can evict pending entries, so stream delivery can
/// duplicate, reorder or lose events. Use an outbox for durable delivery.
pub struct RedisBus {
    backend: RedisBackend,
    config: StreamConfig,
    delivered: AtomicU64,
    failed: AtomicU64,
    malformed: AtomicU64,
    reclaimed: AtomicU64,
    reconnects: AtomicU64,
}

const GROUP: &str = "subscribers";
const RECONNECT: Duration = Duration::from_millis(500);

fn encode(message: &(impl Message + Serialize)) -> io::Result<Vec<u8>> {
    message.validate()?;
    postcard::to_allocvec(message).map_err(io::Error::other)
}

fn decode<T: Message + DeserializeOwned>(data: &[u8]) -> Option<T> {
    // Reserve enough space for the UUID and the two variable length fields.
    if data.len() > MAX_PAYLOAD + 32 {
        return None;
    }
    let (message, rest) = postcard::take_from_bytes::<T>(data).ok()?;
    if !rest.is_empty() {
        return None;
    }
    message.validate().ok()?;
    Some(message)
}

impl RedisBus {
    /// Check configuration before running any subscription.
    pub fn new(backend: RedisBackend, config: StreamConfig) -> io::Result<Self> {
        require(
            valid_name(&config.consumer_id)
                && (1..=1_000_000).contains(&config.max_len)
                && (1..=256).contains(&config.batch_size)
                && (Duration::from_millis(1)..=Duration::from_secs(86400))
                    .contains(&config.claim_idle)
                && (Duration::from_millis(1)..=Duration::from_secs(1))
                    .contains(&config.block_timeout),
        )?;
        Ok(Self {
            backend,
            config,
            delivered: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            malformed: AtomicU64::new(0),
            reclaimed: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
        })
    }

    /// Counters sampled independently.
    pub fn stats(&self) -> SubscriptionStats {
        SubscriptionStats {
            delivered: self.delivered.load(Relaxed),
            failed: self.failed.load(Relaxed),
            malformed: self.malformed.load(Relaxed),
            reclaimed: self.reclaimed.load(Relaxed),
            reconnects: self.reconnects.load(Relaxed),
        }
    }

    fn stream_key(&self, kind: &str, gateway: &str) -> io::Result<String> {
        require(valid_name(gateway))?;
        Ok(self.backend.key(&format!("{kind}:{gateway}")))
    }

    async fn append(&self, key: String, message: &(impl Message + Serialize)) -> io::Result<()> {
        self.backend
            .query::<String>(
                cmd("XADD")
                    .arg(key)
                    .arg("MAXLEN")
                    .arg(self.config.max_len)
                    .arg("*")
                    .arg("v1")
                    .arg(encode(message)?),
            )
            .await?;
        Ok(())
    }

    async fn deliver<T: Message + DeserializeOwned>(
        &self,
        reader: &RedisBackend,
        key: &str,
        entries: Vec<StreamId>,
        handler: &Handler<'_, T>,
        shutdown: &CancellationToken,
    ) -> io::Result<()> {
        let mut ack = Vec::with_capacity(entries.len());
        for entry in entries {
            if shutdown.is_cancelled() {
                break;
            }
            match entry.get::<Vec<u8>>("v1").and_then(|v| decode(&v)) {
                Some(value) => {
                    if handler(value).is_err() {
                        self.failed.fetch_add(1, Relaxed);
                        continue;
                    }
                    self.delivered.fetch_add(1, Relaxed);
                }
                None => {
                    // Malformed entries cannot be repaired by retry.
                    self.malformed.fetch_add(1, Relaxed);
                }
            }
            ack.push(entry.id);
        }
        if !ack.is_empty() {
            // Finish this bounded acknowledgement even if a callback requested
            // shutdown. Unprocessed entries remain pending for a successor.
            reader
                .query::<usize>(cmd("XACK").arg(key).arg(GROUP).arg(&ack))
                .await?;
        }
        Ok(())
    }

    async fn consume<T: Message + DeserializeOwned>(
        &self,
        key: &str,
        shutdown: &CancellationToken,
        handler: &Handler<'_, T>,
    ) -> io::Result<()> {
        // Start at zero so first-time subscribers see earlier publications.
        // On restart preserve the existing consumer group's offsets.
        let Some(reader) = shutdown.run_until_cancelled(self.backend.dedicated()).await else {
            return Ok(());
        };
        let reader = reader?;
        if let Err(e) = reader
            .query::<()>(
                cmd("XGROUP")
                    .arg("CREATE")
                    .arg(key)
                    .arg(GROUP)
                    .arg("0")
                    .arg("MKSTREAM"),
            )
            .await
            && e.kind() != ErrorKind::AlreadyExists
        {
            return Err(e);
        }
        let cfg = &self.config;
        let mut cursor = "0-0".to_owned();
        while !shutdown.is_cancelled() {
            let claim: StreamAutoClaimReply = reader
                .query(
                    cmd("XAUTOCLAIM")
                        .arg(key)
                        .arg(GROUP)
                        .arg(&cfg.consumer_id)
                        .arg(cfg.claim_idle.as_millis() as u64)
                        .arg(&cursor)
                        .arg("COUNT")
                        .arg(cfg.batch_size),
                )
                .await?;
            cursor = claim.next_stream_id;
            self.reclaimed
                .fetch_add(claim.claimed.len() as u64, Relaxed);
            self.deliver(&reader, key, claim.claimed, handler, shutdown)
                .await?;
            if shutdown.is_cancelled() {
                break;
            }
            let Some(batch) = shutdown
                .run_until_cancelled(
                    reader.query::<Option<StreamReadReply>>(
                        cmd("XREADGROUP")
                            .arg("GROUP")
                            .arg(GROUP)
                            .arg(&cfg.consumer_id)
                            .arg("COUNT")
                            .arg(cfg.batch_size)
                            .arg("BLOCK")
                            .arg(cfg.block_timeout.as_millis() as u64)
                            .arg("STREAMS")
                            .arg(key)
                            .arg(">"),
                    ),
                )
                .await
            else {
                break;
            };
            if let Some(batch) = batch? {
                for stream in batch.keys {
                    self.deliver(&reader, key, stream.ids, handler, shutdown)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn subscribe<T: Message + DeserializeOwned>(
        &self,
        key: String,
        shutdown: CancellationToken,
        handler: &Handler<'_, T>,
    ) -> io::Result<()> {
        while !shutdown.is_cancelled() && self.consume(&key, &shutdown, handler).await.is_err() {
            self.reconnects.fetch_add(1, Relaxed);
            shutdown.run_until_cancelled(sleep(RECONNECT)).await;
        }
        Ok(())
    }
}

#[async_trait]
impl PushTransport for RedisBus {
    async fn send_push(&self, gateway_id: &str, request: PushRequest) -> io::Result<()> {
        self.append(self.stream_key("push", gateway_id)?, &request)
            .await
    }
    async fn subscribe_push(
        &self,
        gateway_id: &str,
        shutdown: CancellationToken,
        handler: &Handler<'_, PushRequest>,
    ) -> io::Result<()> {
        self.subscribe(self.stream_key("push", gateway_id)?, shutdown, handler)
            .await
    }
}

#[async_trait]
impl SessionControlTransport for RedisBus {
    async fn send_control(&self, gateway_id: &str, control: SessionControl) -> io::Result<()> {
        self.append(self.stream_key("control", gateway_id)?, &control)
            .await
    }
    async fn subscribe_control(
        &self,
        gateway_id: &str,
        shutdown: CancellationToken,
        handler: &Handler<'_, SessionControl>,
    ) -> io::Result<()> {
        self.subscribe(self.stream_key("control", gateway_id)?, shutdown, handler)
            .await
    }
}

#[async_trait]
impl InvalidationBus for RedisBus {
    async fn invalidate(&self, hint: Invalidation) -> io::Result<()> {
        self.backend
            .query::<usize>(
                cmd("PUBLISH")
                    .arg(self.backend.key("invalidation"))
                    .arg(encode(&hint)?),
            )
            .await?;
        Ok(())
    }
    async fn subscribe_invalidations(
        &self,
        shutdown: CancellationToken,
        handler: &Handler<'_, Invalidation>,
    ) -> io::Result<()> {
        let channel = self.backend.key("invalidation");
        let connect = || async {
            let mut conn = self.backend.pubsub().await?;
            timeout(Duration::from_secs(5), conn.subscribe(&channel))
                .await?
                .map_err(|_| ErrorKind::ConnectionAborted)?;
            Ok::<_, io::Error>(conn)
        };
        while let Some(result) = shutdown.run_until_cancelled(connect()).await {
            match result {
                Err(e) if e.kind() == ErrorKind::Unsupported => return Err(e),
                Err(_) => (),
                Ok(mut connection) => {
                    let mut messages = connection.on_message();
                    while let Some(Some(msg)) = shutdown.run_until_cancelled(messages.next()).await
                    {
                        if let Some(value) = decode(msg.get_payload_bytes()) {
                            if let Err(e) = handler(value) {
                                self.failed.fetch_add(1, Relaxed);
                                return Err(e);
                            }
                            self.delivered.fetch_add(1, Relaxed);
                        } else {
                            self.malformed.fetch_add(1, Relaxed);
                        }
                    }
                }
            }
            if shutdown.is_cancelled() {
                break;
            }
            self.reconnects.fetch_add(1, Relaxed);
            shutdown.run_until_cancelled(sleep(RECONNECT)).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_broker_messages_never_reach_handlers() {
        let message = SessionControl::Kick {
            session_id: SessionId::new_v4(),
        };
        let mut data = encode(&message).unwrap();
        assert_eq!(decode(&data), Some(message));
        data.push(0);
        assert!(decode::<SessionControl>(&data).is_none());
        let nil = SessionControl::Kick {
            session_id: SessionId::nil(),
        };
        assert!(decode::<SessionControl>(&postcard::to_allocvec(&nil).unwrap()).is_none());
    }
}
