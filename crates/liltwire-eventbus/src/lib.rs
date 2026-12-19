//! At-least-once domain events. Give each subscription a dedicated outbox.
//! Publish only trusted, sanitized business data. Never put secrets in a payload.
pub mod cluster_bus;
mod dispatch;
mod outbox_bus;

use async_trait::async_trait;
pub use dispatch::{Outcome, Subscription};
use liltwire_cluster::MAX_PAYLOAD;
pub use outbox_bus::{Ingress, OutboxBus};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{self, ErrorKind};
pub use uuid::Uuid;

pub trait Event: Serialize + DeserializeOwned {
    const TOPIC: &'static str;
    const VERSION: u32;
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventEnvelope {
    pub id: Uuid,
    pub topic: String,
    pub producer: String,
    pub sequence: u64,
    pub schema_version: u32,
    pub payload: Vec<u8>,
    /// Unix seconds, supplied by the producer.
    pub occurred_at: i64,
}

fn valid(name: &str) -> bool {
    (1..=96).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    let (value, tail) = postcard::take_from_bytes(bytes).map_err(|_| ErrorKind::InvalidData)?;
    if !tail.is_empty() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(value)
}

impl EventEnvelope {
    /// Reuse the same envelope and ID across all delivery retries.
    pub fn new<T: Event>(
        id: Uuid,
        producer: &str,
        sequence: u64,
        occurred_at: i64,
        value: &T,
    ) -> io::Result<Self> {
        // An ingress queue retains each Vec's capacity, even after truncate.
        // Size before allocating and still bound the actual encoding.
        let needed =
            postcard::experimental::serialized_size(value).map_err(|_| ErrorKind::InvalidInput)?;
        if needed > MAX_PAYLOAD {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let mut data = vec![0; needed];
        let size = postcard::to_slice(value, &mut data)
            .map_err(|_| ErrorKind::InvalidInput)?
            .len();
        data.truncate(size);
        let event = Self {
            id,
            topic: T::TOPIC.into(),
            producer: producer.into(),
            sequence,
            schema_version: T::VERSION,
            payload: data,
            occurred_at,
        };
        event.validate()?;
        Ok(event)
    }
    pub fn read<T: Event>(&self) -> io::Result<T> {
        self.validate()?;
        if self.topic != T::TOPIC || self.schema_version != T::VERSION {
            return Err(ErrorKind::InvalidData.into());
        }
        decode(&self.payload)
    }
    pub fn validate(&self) -> io::Result<()> {
        if self.id.is_nil()
            || !valid(&self.producer)
            || !valid(&self.topic)
            || self.sequence == 0
            || self.schema_version == 0
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.payload.len() > MAX_PAYLOAD
            || postcard::experimental::serialized_size(self).map_err(|_| ErrorKind::InvalidData)?
                > MAX_PAYLOAD
        {
            return Err(ErrorKind::FileTooLarge.into());
        }
        Ok(())
    }
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        self.validate()?;
        postcard::to_allocvec(self).map_err(|_| ErrorKind::InvalidData.into())
    }
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() > MAX_PAYLOAD {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let value: Self = decode(bytes)?;
        value.validate()?;
        Ok(value)
    }
}

#[async_trait]
pub trait Publisher: Send + Sync {
    async fn publish(&self, event: &EventEnvelope) -> io::Result<()>;
}

#[async_trait]
pub trait Subscriber: Send + Sync {
    /// The effect must itself be idempotent across crashes and lease loss.
    async fn consume(&self, event: &EventEnvelope) -> io::Result<()>;
}
