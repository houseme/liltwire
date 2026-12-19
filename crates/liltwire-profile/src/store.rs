#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "redis",
    feature = "fjall"
))]
use liltwire_storage::Database;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    io::{self, ErrorKind},
    sync::{Arc, Mutex},
};

/// A shared byte store for bounded single-key business aggregates.
#[derive(Clone)]
pub struct Store(Backend);
#[derive(Clone)]
enum Backend {
    Memory(Arc<Mutex<HashMap<String, Vec<u8>>>>),
    #[cfg(any(
        feature = "postgres",
        feature = "mysql",
        feature = "redis",
        feature = "fjall"
    ))]
    Database(Database),
}
fn validate(key: &str) -> io::Result<()> {
    if (1..=128).contains(&key.len()) {
        Ok(())
    } else {
        Err(ErrorKind::InvalidInput.into())
    }
}
pub(crate) fn decode<T: DeserializeOwned>(raw: &[u8]) -> io::Result<T> {
    let (value, tail) = postcard::take_from_bytes(raw).map_err(|_| ErrorKind::InvalidData)?;
    if !tail.is_empty() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(value)
}
impl Store {
    /// Process-local test storage. Clones share state.
    pub fn memory() -> Self {
        Self(Backend::Memory(Default::default()))
    }
    /// Reuse the caller's connection pool and namespace.
    #[cfg(any(
        feature = "postgres",
        feature = "mysql",
        feature = "redis",
        feature = "fjall"
    ))]
    pub fn database(db: Database) -> Self {
        Self(Backend::Database(db))
    }
    /// Read current bytes from the authoritative store.
    pub async fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        validate(key)?;
        match &self.0 {
            Backend::Memory(m) => Ok(m.lock().map_err(|_| ErrorKind::Other)?.get(key).cloned()),
            #[cfg(any(
                feature = "postgres",
                feature = "mysql",
                feature = "redis",
                feature = "fjall"
            ))]
            Backend::Database(db) => db.get(key).await,
        }
    }
    /// Write if the old bytes match, or create with None. Timeouts require reconciliation.
    pub async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        next: &[u8],
    ) -> io::Result<bool> {
        validate(key)?;
        match &self.0 {
            Backend::Memory(m) => {
                if next.len() > 4 * 1024 * 1024 {
                    return Err(ErrorKind::FileTooLarge.into());
                }
                let mut m = m.lock().map_err(|_| ErrorKind::Other)?;
                if m.get(key).map(Vec::as_slice) != expected {
                    return Ok(false);
                }
                m.insert(key.into(), next.to_owned());
                Ok(true)
            }
            #[cfg(any(
                feature = "postgres",
                feature = "mysql",
                feature = "redis",
                feature = "fjall"
            ))]
            Backend::Database(db) => db.compare_exchange(key, expected, next).await,
        }
    }
    /// Read one Postcard-encoded record, using Default only for missing keys.
    pub async fn read<T: Default + DeserializeOwned>(&self, key: &str) -> io::Result<T> {
        self.get(key)
            .await?
            .as_deref()
            .map(decode)
            .transpose()
            .map(Option::unwrap_or_default)
    }
    /// Retry pure single-key changes on contention only. Never run external effects in change.
    pub async fn update<T: Default + Serialize + DeserializeOwned, R>(
        &self,
        key: &str,
        change: impl Fn(&mut T) -> io::Result<R>,
    ) -> io::Result<R> {
        for _ in 0..32 {
            let raw = self.get(key).await?;
            let mut value = raw.as_deref().map(decode).transpose()?.unwrap_or_default();
            let result = change(&mut value)?;
            let next = postcard::to_allocvec(&value).map_err(|_| ErrorKind::InvalidData)?;
            if raw.as_deref() == Some(next.as_slice())
                || self.compare_exchange(key, raw.as_deref(), &next).await?
            {
                return Ok(result);
            }
        }
        Err(ErrorKind::WouldBlock.into())
    }
}
