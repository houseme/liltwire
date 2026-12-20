use crate::RiskEvent;
use liltwire_profile::Store;
use std::io;

/// Durable evidence records keyed by authoritative input identity.
#[derive(Clone)]
pub struct RiskStore(pub Store);
impl RiskEvent {
    /// Derive a stable key from scope, tick, input and rules.
    pub fn id(&self) -> io::Result<String> {
        let e = self.evidence;
        let s = e.sample;
        let key =
            postcard::to_allocvec(&(s.room, s.epoch, s.player, s.tick, s.sequence, e.revision))
                .map_err(io::Error::other)?;
        Ok(format!("risk:{}", blake3::hash(&key).to_hex()))
    }
}
impl RiskStore {
    /// A retried record is accepted only if its decision and evidence agree.
    pub async fn record(&self, event: &RiskEvent) -> io::Result<bool> {
        let key = event.id()?;
        let value = postcard::to_allocvec(event).map_err(io::Error::other)?;
        if self.0.compare_exchange(&key, None, &value).await? {
            return Ok(true);
        }
        if self.0.get(&key).await?.as_ref() != Some(&value) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        Ok(false)
    }
    /// Reject trailing data or evidence stored under the wrong key.
    pub async fn lookup(&self, id: &str) -> io::Result<Option<RiskEvent>> {
        let digest = id
            .strip_prefix("risk:")
            .ok_or(io::ErrorKind::InvalidInput)?;
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let Some(bytes) = self.0.get(id).await? else {
            return Ok(None);
        };
        let (event, tail) = postcard::take_from_bytes::<RiskEvent>(&bytes)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        if !tail.is_empty() || event.id()? != id {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Some(event))
    }
}
