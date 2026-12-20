use super::*;
use liltwire_adapters::outbox::{
    Delivery, DispatcherConfig, OutboxDispatcher, OutboxEvent, OutboxStore,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// One independent, durable queue per subscription. For fan-out publish the
/// same event into each queue and retry partial failures with its original ID.
#[derive(Clone)]
pub struct OutboxBus(pub Arc<dyn OutboxStore>);

impl EventEnvelope {
    /// Can also be used with SqlOutbox::append_postgres_tx / append_mysql_tx.
    pub fn outbox_event(&self) -> io::Result<OutboxEvent> {
        Ok(OutboxEvent {
            id: self.id,
            topic: self.topic.clone(),
            payload: self.encode()?,
        })
    }
}
#[async_trait]
impl Publisher for OutboxBus {
    async fn publish(&self, event: &EventEnvelope) -> io::Result<()> {
        match self.0.append(event.outbox_event()?).await {
            Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(()),
            other => other,
        }
    }
}

impl OutboxBus {
    /// Supervise one worker independently per subscription. Gaps and timeouts
    /// retry with the configured budget. Incompatible envelopes go straight to quarantine.
    pub async fn run(
        &self,
        worker: &str,
        subscription: &Subscription,
        config: DispatcherConfig,
        deadline: Duration,
        stop: CancellationToken,
    ) -> io::Result<()> {
        if deadline.is_zero() || deadline > Duration::from_secs(86400) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let d = OutboxDispatcher::new(self.0.clone(), worker, config)?;
        d.run(stop, |raw| async move {
            let Ok(event) = EventEnvelope::decode(&raw.event.payload) else {
                return Delivery::DeadLetter;
            };
            if raw.event.id != event.id || raw.event.topic != event.topic {
                return Delivery::DeadLetter;
            }
            match tokio::time::timeout(deadline, subscription.dispatch(&event)).await {
                Ok(Ok(_)) => Delivery::Ack,
                Ok(Err(e))
                    if matches!(e.kind(), ErrorKind::InvalidInput | ErrorKind::InvalidData) =>
                {
                    Delivery::DeadLetter
                }
                _ => Delivery::Retry,
            }
        })
        .await
    }
}

/// Optional nonblocking tick ingress. Until published this buffer is volatile.
/// Keep durable intents in the business journal for critical events.
#[derive(Clone)]
pub struct Ingress {
    tx: mpsc::Sender<EventEnvelope>,
    rejected: Arc<AtomicU64>,
}
impl Ingress {
    /// Create a volatile queue holding between 1 and 65,536 envelopes.
    pub fn bounded(capacity: usize) -> io::Result<(Self, mpsc::Receiver<EventEnvelope>)> {
        if !(1..=65536).contains(&capacity) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let (tx, rx) = mpsc::channel(capacity);
        Ok((
            Self {
                tx,
                rejected: Default::default(),
            },
            rx,
        ))
    }
    /// Return the original event on rejection so the caller can retry.
    pub fn try_send(&self, event: EventEnvelope) -> Result<(), EventEnvelope> {
        let error = if event.validate().is_err() {
            event
        } else {
            match self.tx.try_send(event) {
                Ok(()) => return Ok(()),
                Err(e) => e.into_inner(),
            }
        };
        self.rejected.fetch_add(1, Relaxed);
        Err(error)
    }
    /// Count invalid or refused submissions, including disconnected receivers.
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Relaxed)
    }
}
