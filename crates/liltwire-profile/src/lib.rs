//! Versioned character profiles with immutable account ownership.
mod migration;
mod store;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
};
pub use store::Store;

/// Region, realm, user. Trust only a verified identity.
pub type Player = (u32, u32, u64);

/// A character's persistent state. Share only explicitly public fields.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Profile {
    /// Region of the character.
    pub region_id: u32,
    /// Realm within that region.
    pub realm_id: u32,
    /// User within that realm.
    pub player_id: u64,
    /// Verified owner.
    pub account_id: u64,
    /// Positive consecutive version.
    pub revision: u64,
    /// Creation time in Unix seconds.
    pub created_at: u64,
    /// Last update in Unix seconds.
    pub updated_at: u64,
    /// Application-defined integer properties.
    pub attributes: BTreeMap<String, i64>,
}
impl std::fmt::Debug for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Profile")
            .field("player_id", &self.player_id)
            .field("revision", &self.revision)
            .finish_non_exhaustive()
    }
}
impl Profile {
    /// Construct revision one.
    pub fn new(
        (region_id, realm_id, player_id): Player,
        account_id: u64,
        now: u64,
    ) -> io::Result<Self> {
        let p = Self {
            region_id,
            realm_id,
            player_id,
            account_id,
            revision: 1,
            created_at: now,
            updated_at: now,
            attributes: BTreeMap::new(),
        };
        p.validate()?;
        Ok(p)
    }
    /// Scoped player identifier.
    pub fn player(&self) -> Player {
        (self.region_id, self.realm_id, self.player_id)
    }
    fn validate(&self) -> io::Result<()> {
        if self.region_id == 0
            || self.realm_id == 0
            || self.player_id == 0
            || self.account_id == 0
            || self.revision == 0
            || self.created_at > self.updated_at
            || self.attributes.len() > 128
            || self
                .attributes
                .keys()
                .any(|name| name.is_empty() || name.len() > 64)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
}
// At most one recoverable create per account. A contender can finish it
// without reserving duplicate slots or relying on a process-local mutex.
#[derive(Default, Serialize, Deserialize)]
struct Roster {
    players: BTreeSet<Player>,
    pending: Option<Profile>,
}
/// Clonable authoritative profile access, without a data cache.
#[derive(Clone)]
pub struct ProfileStore(Store);
fn key((region, realm, user): Player) -> String {
    format!("profile:{region}:{realm}:{user}")
}
impl ProfileStore {
    /// Share a store with other services.
    pub fn new(store: Store) -> Self {
        Self(store)
    }
    /// Start a process-local store.
    pub fn memory() -> Self {
        Self(Store::memory())
    }
    /// Share a database connection pool.
    #[cfg(any(
        feature = "postgres",
        feature = "mysql",
        feature = "redis",
        feature = "fjall"
    ))]
    pub fn database(db: liltwire_storage::Database) -> Self {
        Self(Store::database(db))
    }
    /// Fetch the current authoritative profile, checking its encoding and scoped key.
    pub async fn get(&self, player: Player) -> io::Result<Option<Profile>> {
        self.get_at_least(player, 0).await
    }
    /// Also reject missing or regressed state below a trusted last observed revision.
    pub async fn get_at_least(&self, player: Player, floor: u64) -> io::Result<Option<Profile>> {
        let p = self
            .0
            .get(&key(player))
            .await?
            .as_deref()
            .map(|v| migration::decode(v, player))
            .transpose()?;
        if p.as_ref().map_or(0, |p| p.revision) < floor {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(p)
    }
    /// Create with None or replace the exact previous revision. False means contention.
    ///
    /// After a conflict, reload the profile and recompute the edit. A timeout
    /// can follow a committed CAS. Check ownership and revision before retrying.
    /// A subsequent create or roster read can finish an interrupted reservation.
    pub async fn put_compare_and_swap(
        &self,
        expected: Option<u64>,
        next: &Profile,
    ) -> io::Result<bool> {
        next.validate()?;
        if expected == Some(0) || expected.unwrap_or(0).checked_add(1) != Some(next.revision) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let player = next.player();
        let key = key(player);
        let current = self.0.get(&key).await?;
        let old = current
            .as_deref()
            .map(|v| migration::decode(v, player))
            .transpose()?;
        if old.as_ref().map(|p| p.revision) != expected {
            return Ok(false);
        }
        if let Some(prev) = old {
            if prev.account_id != next.account_id
                || prev.created_at != next.created_at
                || prev.updated_at > next.updated_at
            {
                return Err(ErrorKind::InvalidInput.into());
            }
        } else {
            let roster = format!("characters:{}", next.account_id);
            for _ in 0..32 {
                let Some((intent, owned)) = self
                    .0
                    .update(&roster, |r: &mut Roster| {
                        if let Some(old) = &r.pending {
                            return Ok(Some((old.clone(), false)));
                        }
                        if r.players.contains(&player) {
                            return Ok(None);
                        }
                        if r.players.len() >= 128 {
                            return Err(ErrorKind::StorageFull.into());
                        }
                        r.pending = Some(next.clone());
                        Ok(Some((next.clone(), true)))
                    })
                    .await?
                else {
                    return Ok(false);
                };
                let inserted = self.finish_create(next.account_id, &intent).await?;
                if intent.player() == player {
                    return Ok(owned && inserted);
                }
            }
            return Err(ErrorKind::WouldBlock.into());
        }
        let bytes = postcard::to_allocvec(&(2u8, next)).map_err(|_| ErrorKind::InvalidData)?;
        self.0
            .compare_exchange(&key, current.as_deref(), &bytes)
            .await
    }
    async fn finish_create(&self, account: u64, intent: &Profile) -> io::Result<bool> {
        // The profile key arbitrates between different accounts racing for
        // one character. Only the winner should consume a roster slot.
        intent.validate()?;
        if account != intent.account_id || intent.revision != 1 {
            return Err(ErrorKind::InvalidData.into());
        }
        let player = intent.player();
        let bytes = postcard::to_allocvec(&(2u8, intent)).map_err(|_| ErrorKind::InvalidData)?;
        let inserted = self.0.compare_exchange(&key(player), None, &bytes).await?;
        let owned = inserted
            || self
                .get(player)
                .await?
                .is_some_and(|p| p.account_id == account);
        self.0
            .update(&format!("characters:{account}"), |r: &mut Roster| {
                if r.pending.as_ref() == Some(intent) {
                    r.pending = None;
                    if owned {
                        r.players.insert(player);
                    }
                }
                Ok(())
            })
            .await?;
        Ok(owned)
    }
    /// Page the verified account's characters in key order. Revalidate every index hint.
    pub async fn list(
        &self,
        account_id: u64,
        after: Option<Player>,
        limit: usize,
    ) -> io::Result<Vec<Profile>> {
        if account_id == 0 || !(1..=64).contains(&limit) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let roster = format!("characters:{account_id}");
        let mut r: Roster = self.0.read(&roster).await?;
        if let Some(intent) = r.pending.take() {
            self.finish_create(account_id, &intent).await?;
            r = self.0.read(&roster).await?;
        }
        let keys = r.players;
        let mut page = Vec::new();
        for key in keys.into_iter().filter(|k| Some(*k) > after) {
            if let Some(p) = self.get(key).await?
                && p.account_id == account_id
            {
                page.push(p);
                if page.len() == limit {
                    break;
                }
            }
        }
        Ok(page)
    }
}
