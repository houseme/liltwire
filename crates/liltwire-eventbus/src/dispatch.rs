use super::*;
use liltwire_profile::Store;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Subscription decision for one delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// Handler completed and cursor advanced.
    Applied,
    /// Sequence already covered by the persisted cursor.
    Duplicate,
}

/// Serial handler with a durable cursor per topic and producer.
pub struct Subscription {
    name: String,
    topic: String,
    version: u32,
    handler: Arc<dyn Subscriber>,
    store: Store,
    serial: Mutex<()>,
}

#[derive(Default, Serialize, Deserialize)]
struct Cursor {
    sequence: u64,
    id: Uuid,
}

impl Subscription {
    /// Use a stable name across restarts and one worker per subscription.
    pub fn new(
        name: &str,
        topic: &str,
        version: u32,
        store: Store,
        handler: Arc<dyn Subscriber>,
    ) -> io::Result<Self> {
        if !valid(name) || !valid(topic) || version == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            name: name.into(),
            topic: topic.into(),
            version,
            handler,
            store,
            serial: Mutex::new(()),
        })
    }
    fn cursor_key(&self, producer: &str) -> String {
        let stream = format!("{}/{}/{}", self.name, self.topic, producer);
        format!("bus:cursor:{}", blake3::hash(stream.as_bytes()))
    }

    /// First missing sequence for a producer. Check it before repairing a
    /// blocked stream. This read never advances the durable cursor.
    pub async fn next_sequence(&self, producer: &str) -> io::Result<u64> {
        if !valid(producer) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let cursor: Cursor = self.store.read(&self.cursor_key(producer)).await?;
        cursor
            .sequence
            .checked_add(1)
            .ok_or(ErrorKind::StorageFull.into())
    }
    /// Skip replays and return WouldBlock for sequence gaps.
    pub async fn dispatch(&self, event: &EventEnvelope) -> io::Result<Outcome> {
        event.validate()?;
        if event.topic != self.topic || event.schema_version != self.version {
            return Err(ErrorKind::InvalidData.into());
        }
        let _guard = self.serial.lock().await;
        let key = self.cursor_key(&event.producer);
        let current: Cursor = self.store.read(&key).await?;
        if current.sequence == event.sequence && current.id != event.id {
            return Err(ErrorKind::InvalidData.into());
        }
        if current.sequence >= event.sequence {
            return Ok(Outcome::Duplicate);
        }
        if event.sequence != current.sequence + 1 {
            return Err(ErrorKind::WouldBlock.into());
        }
        self.handler.consume(event).await?;
        // Persist only after success. A crash in this gap may repeat the
        // handler, so it must atomically deduplicate its own business effect.
        self.store
            .update(&key, |c: &mut Cursor| {
                if c.sequence == current.sequence {
                    c.sequence = event.sequence;
                    c.id = event.id
                }
                if c.sequence == event.sequence && c.id != event.id {
                    return Err(ErrorKind::InvalidData.into());
                }
                Ok(())
            })
            .await?;
        Ok(Outcome::Applied)
    }
}
