use super::*;
use std::{collections::HashMap, time::Duration};
#[derive(Serialize, Deserialize, Default)]
pub(super) struct History(pub Vec<Record>);
pub(super) type Cache = HashMap<String, (Instant, Vec<u8>, Arc<History>)>;
impl Subject {
    pub(super) fn key(&self) -> io::Result<String> {
        let subject = match self {
            Self::Account(0)
            | Self::Player(0, _, _)
            | Self::Player(_, 0, _)
            | Self::Player(_, _, 0)
            | Self::Region(0) => return Err(io::ErrorKind::InvalidInput.into()),
            Self::Ip(ip) => Self::Ip(ip.to_canonical()),
            other => *other,
        };
        let bytes = postcard::to_allocvec(&subject).map_err(io::Error::other)?;
        Ok(format!("moderation:{}", blake3::hash(&bytes).to_hex()))
    }
}
impl ModerationService {
    pub(super) async fn history(&self, subject: &Subject) -> io::Result<Arc<History>> {
        let key = subject.key()?;
        let Some(raw) = self.store.get(&key).await? else {
            return Ok(Arc::default());
        };
        // A cache hit still checks authoritative bytes. A stale negative must never admit.
        let mut cache = self.cache.lock().map_err(|_| io::ErrorKind::Other)?;
        if let Some((at, old, value)) = cache.get(&key)
            && at.elapsed() < Duration::from_millis(50)
            && old == &raw
        {
            return Ok(value.clone());
        }
        let (value, tail) =
            postcard::take_from_bytes::<History>(&raw).map_err(|_| io::ErrorKind::InvalidData)?;
        if !tail.is_empty() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let value = Arc::new(value);
        if cache.len() >= 128 {
            cache.clear()
        }
        cache.insert(key, (Instant::now(), raw, value.clone()));
        Ok(value)
    }
}
