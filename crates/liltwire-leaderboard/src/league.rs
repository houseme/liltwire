//! Fixed seasonal partitions. Each shard closes before any global reward is issued.
use super::{Board, Economy, ScoreEntry, Season, SeasonState, Store, validate};
use serde::{Deserialize, Serialize};
use std::io::{self, ErrorKind::*};

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
struct Plan {
    season: Season,
    shards: u16,
    capacity: usize,
    close: u64,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    plan: Plan,
    state: SeasonState,
}

/// Deterministically partition a season by character number and settle one
/// global ranking. Use separate season IDs from unpartitioned competitions.
#[derive(Clone)]
pub struct League {
    store: Store,
    key: String,
    plan: Plan,
}
impl League {
    /// Create or verify an immutable plan. Grace is in Unix seconds after the
    /// exclusive season end. Only results achieved inside the season qualify.
    pub async fn open(
        store: Store,
        season: Season,
        shards: u16,
        capacity: usize,
        grace: u64,
    ) -> io::Result<Self> {
        validate(&season)?;
        if !(1..=256).contains(&shards) || !(1..=16384).contains(&capacity) {
            return Err(InvalidInput.into());
        }
        let key = format!("league:v1:{}", season.id);
        let close = season.end.checked_add(grace).ok_or(InvalidInput)?;
        let plan = Plan {
            season,
            shards,
            capacity,
            close,
        };
        store
            .update(&key, |item: &mut Option<Manifest>| {
                if let Some(old) = item {
                    if old.plan != plan {
                        return Err(AlreadyExists.into());
                    }
                } else {
                    *item = Some(Manifest {
                        plan: plan.clone(),
                        state: SeasonState::Open,
                    });
                }
                Ok(())
            })
            .await?;
        Ok(Self { store, key, plan })
    }
    fn shard(&self, n: u16) -> String {
        format!("{}:{n}", self.key)
    }
    fn empty(&self) -> Board {
        Board {
            rules: self.plan.season.clone(),
            scores: Vec::new(),
            state: SeasonState::Open,
        }
    }

    /// Read the durable barrier guarding this settlement.
    pub async fn state(&self) -> io::Result<SeasonState> {
        let manifest = self
            .store
            .read::<Option<Manifest>>(&self.key)
            .await?
            .ok_or(InvalidData)?;
        if manifest.plan != self.plan {
            return Err(InvalidData.into());
        }
        Ok(manifest.state)
    }

    /// Submit with trusted receipt time. A full shard rejects new players
    /// explicitly while allowing existing players to advance a revision.
    pub async fn submit(&self, entry: ScoreEntry, now: u64) -> io::Result<bool> {
        if now < entry.achieved_at
            || now >= self.plan.close
            || self.state().await? != SeasonState::Open
        {
            return Err(InvalidInput.into());
        }
        let shard = (entry.player.2 % u64::from(self.plan.shards)) as u16;
        self.store
            .update(&self.shard(shard), |board: &mut Option<Board>| {
                board
                    .get_or_insert_with(|| self.empty())
                    .submit(entry, self.plan.capacity)
            })
            .await
    }

    /// Merge per-shard prefixes in canonical order. Open seasons have no
    /// cross-shard snapshot guarantee. At most 1024 global ranks are returned.
    pub async fn top(&self, limit: usize) -> io::Result<Vec<ScoreEntry>> {
        if !(1..=1024).contains(&limit) {
            return Err(InvalidInput.into());
        }
        let mut top = Vec::new();
        for n in 0..self.plan.shards {
            if let Some(b) = self.store.read::<Option<Board>>(&self.shard(n)).await? {
                top.extend(b.scores.into_iter().take(limit));
                top.sort_unstable_by_key(ScoreEntry::order);
                top.truncate(limit);
            }
        }
        Ok(top)
    }

    /// Freeze every shard, then post by immutable global rank. Retry with
    /// the original settlement ID after any interruption.
    pub async fn settle(&self, id: u64, now: u64, bank: &dyn Economy) -> io::Result<()> {
        if id == 0 || now < self.plan.close {
            return Err(InvalidInput.into());
        }
        let done = self
            .store
            .update(&self.key, |m: &mut Option<Manifest>| {
                let m = m.as_mut().ok_or(InvalidData)?;
                if m.plan != self.plan {
                    return Err(InvalidData.into());
                }
                match m.state {
                    SeasonState::Open => m.state = SeasonState::Settling(id),
                    SeasonState::Settling(n) if n == id => {}
                    SeasonState::Settled(n) if n == id => return Ok(true),
                    _ => return Err(AlreadyExists.into()),
                }
                Ok(false)
            })
            .await?;
        if done {
            return Ok(());
        }
        let season = &self.plan.season;
        let mut top = Vec::new();
        for n in 0..self.plan.shards {
            let prefix = self
                .store
                .update(&self.shard(n), |b: &mut Option<Board>| {
                    let b = b.get_or_insert_with(|| self.empty());
                    if b.rules != *season
                        || !matches!(b.state, SeasonState::Open)
                            && b.state != SeasonState::Settling(id)
                    {
                        return Err(InvalidData.into());
                    }
                    b.state = SeasonState::Settling(id);
                    Ok(b.scores
                        .iter()
                        .take(season.rewards.len())
                        .copied()
                        .collect::<Vec<_>>())
                })
                .await?;
            top.extend(prefix);
            top.sort_unstable_by_key(ScoreEntry::order);
            top.truncate(season.rewards.len());
        }
        for (rank, (row, amount)) in top.iter().zip(&season.rewards).enumerate() {
            bank.credit(
                row.player,
                season.currency,
                *amount,
                &format!("league:{}:{id}:{rank}", season.id),
                "league",
            )
            .await?;
        }
        self.store
            .update(&self.key, |m: &mut Option<Manifest>| {
                let m = m.as_mut().ok_or(InvalidData)?;
                if !matches!(m.state,SeasonState::Settling(n)|SeasonState::Settled(n) if n==id) {
                    return Err(InvalidData.into());
                }
                m.state = SeasonState::Settled(id);
                Ok(())
            })
            .await
    }

    /// Export a complete frozen partition after successful settlement.
    pub async fn archive(&self, n: u16) -> io::Result<Vec<ScoreEntry>> {
        if n >= self.plan.shards {
            return Err(InvalidInput.into());
        }
        let SeasonState::Settled(id) = self.state().await? else {
            return Err(WouldBlock.into());
        };
        let b = self
            .store
            .read::<Option<Board>>(&self.shard(n))
            .await?
            .ok_or(InvalidData)?;
        if b.rules != self.plan.season || b.state != SeasonState::Settling(id) {
            return Err(InvalidData.into());
        }
        Ok(b.scores)
    }
}

#[derive(Serialize, Deserialize)]
struct ArchiveIndex {
    rules: Season,
    settlement: u64,
    rows: usize,
    parts: Vec<[u8; 32]>,
}

/// Read-only copy of a settled league. No ledger or live season keys are used.
pub struct LeagueArchive {
    store: Store,
    index: ArchiveIndex,
}

fn index_key(season: u64, shards: u16) -> String {
    format!("league:archive:v1:{season}:{shards}")
}
fn part_key(hash: [u8; 32]) -> String {
    format!("league:part:v1:{}", blake3::Hash::from_bytes(hash))
}

async fn publish(store: &Store, key: &str, data: &[u8]) -> io::Result<()> {
    if store.compare_exchange(key, None, data).await?
        || store.get(key).await?.as_deref() == Some(data)
    {
        Ok(())
    } else {
        Err(AlreadyExists.into())
    }
}

impl League {
    /// Copy frozen results to a trusted archive store. Choose the original
    /// partition count or a multiple up to 256. Each source partition can
    /// then be split independently without changing score order.
    ///
    /// Publish the immutable index last. Interrupted copies may leave unreferenced
    /// content, reused by identical retries. Never delete shared parts in place.
    pub async fn export_archive(&self, target: &Store, shards: u16) -> io::Result<LeagueArchive> {
        if !(1..=256).contains(&shards) || !shards.is_multiple_of(self.plan.shards) {
            return Err(InvalidInput.into());
        }
        let SeasonState::Settled(settlement) = self.state().await? else {
            return Err(WouldBlock.into());
        };
        let mut index = ArchiveIndex {
            rules: self.plan.season.clone(),
            settlement,
            rows: 0,
            parts: vec![[0; 32]; shards.into()],
        };
        let source = self.plan.shards;
        for n in 0..source {
            let rows = self.archive(n).await?;
            if rows.len() > self.plan.capacity || !rows.is_sorted_by_key(ScoreEntry::order) {
                return Err(InvalidData.into());
            }
            index.rows += rows.len();
            let mut buckets = vec![Vec::new(); usize::from(shards / source)];
            for row in rows {
                let slot = (row.player.2 % u64::from(shards)) as u16;
                if slot % source != n {
                    return Err(InvalidData.into());
                }
                buckets[usize::from(slot / source)].push(row);
            }
            for (slot, part) in (n..shards).step_by(source.into()).zip(buckets) {
                let bytes = postcard::to_allocvec(&part).map_err(io::Error::other)?;
                let hash = *blake3::hash(&bytes).as_bytes();
                publish(target, &part_key(hash), &bytes).await?;
                index.parts[usize::from(slot)] = hash;
            }
        }
        let bytes = postcard::to_allocvec(&index).map_err(io::Error::other)?;
        publish(target, &index_key(index.rules.id, shards), &bytes).await?;
        Ok(LeagueArchive {
            store: target.clone(),
            index,
        })
    }
}

impl LeagueArchive {
    /// Open a published index. Partition bytes are checked on each read.
    pub async fn open(store: &Store, season: u64, shards: u16) -> io::Result<Self> {
        if season == 0 || !(1..=256).contains(&shards) {
            return Err(InvalidInput.into());
        }
        let bytes = store
            .get(&index_key(season, shards))
            .await?
            .ok_or(NotFound)?;
        let index: ArchiveIndex = postcard::from_bytes(&bytes).map_err(|_| InvalidData)?;
        if index.rules.id != season
            || index.parts.len() != usize::from(shards)
            || index.settlement == 0
            || validate(&index.rules).is_err()
            || index.rows > usize::from(shards) * 16384
        {
            return Err(InvalidData.into());
        }
        Ok(Self {
            store: store.clone(),
            index,
        })
    }
    /// Original scoring and reward rules.
    pub fn season(&self) -> &Season {
        &self.index.rules
    }
    /// Settlement that froze the original standings.
    pub fn settlement(&self) -> u64 {
        self.index.settlement
    }
    /// Total archived scores across all partitions.
    pub fn len(&self) -> usize {
        self.index.rows
    }
    /// Whether this settled season had no scores.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Read one zero-based partition and reject missing or damaged content.
    pub async fn partition(&self, n: u16) -> io::Result<Vec<ScoreEntry>> {
        let hash = *self.index.parts.get(usize::from(n)).ok_or(InvalidInput)?;
        let data = self.store.get(&part_key(hash)).await?.ok_or(InvalidData)?;
        if blake3::hash(&data).as_bytes() != &hash {
            return Err(InvalidData.into());
        }
        postcard::from_bytes(&data).map_err(|_| InvalidData.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn missing_source_blocks_publication_and_damaged_parts_fail_closed() -> io::Result<()> {
        let source = Store::memory();
        let target = Store::memory();
        let rules = Season {
            id: 3,
            revision: 1,
            start: 1,
            end: 5,
            currency: 1,
            rewards: vec![],
        };
        let league = League::open(source.clone(), rules, 2, 2, 0).await?;
        league
            .submit(
                ScoreEntry {
                    player: (1, 1, 2),
                    score: 7,
                    revision: 1,
                    achieved_at: 2,
                },
                3,
            )
            .await?;
        league
            .settle(1, 5, &liltwire_economy::Bank::memory())
            .await?;
        let key = league.shard(1);
        let saved = source.get(&key).await?.unwrap();
        assert!(source.compare_exchange(&key, Some(&saved), &[0]).await?);
        assert!(league.export_archive(&target, 4).await.is_err());
        assert_eq!(
            LeagueArchive::open(&target, 3, 4)
                .await
                .err()
                .unwrap()
                .kind(),
            NotFound
        );
        assert!(source.compare_exchange(&key, Some(&[0]), &saved).await?);
        let archive = league.export_archive(&target, 4).await?;
        let part = part_key(archive.index.parts[2]);
        let data = target.get(&part).await?.unwrap();
        assert!(target.compare_exchange(&part, Some(&data), &[0]).await?);
        assert_eq!(archive.partition(2).await.unwrap_err().kind(), InvalidData);
        Ok(())
    }
}
