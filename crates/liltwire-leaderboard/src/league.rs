//! Expandable seasonal partitions. Each shard closes before any global reward is issued.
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

// Tags 0 and 1 preserve the original Postcard Option<Manifest> encoding.
// Older readers reject new layouts rather than writing the original keys.
#[derive(Default, Serialize, Deserialize)]
enum Layout {
    #[default]
    Missing,
    Original(Manifest),
    Expanded(Manifest),
    Splitting {
        source: Plan,
        expanded: bool,
        target: u16,
    },
}

impl Layout {
    fn pending_target(&self, league: &League) -> Option<u16> {
        match self {
            Self::Splitting {
                source,
                expanded,
                target,
            } if *source == league.plan && *expanded == league.expanded => Some(*target),
            _ => None,
        }
    }

    fn active(&mut self, league: &League) -> io::Result<&mut Manifest> {
        match self {
            Self::Original(m) if !league.expanded && m.plan == league.plan => Ok(m),
            Self::Expanded(m) if league.expanded && m.plan == league.plan => Ok(m),
            Self::Splitting { .. } => Err(WouldBlock.into()),
            Self::Missing => Err(InvalidData.into()),
            _ => Err(AlreadyExists.into()),
        }
    }
}

/// Deterministically partition a season by character number and settle one
/// global ranking. Use separate season IDs from unpartitioned competitions.
#[derive(Clone)]
pub struct League {
    store: Store,
    key: String,
    plan: Plan,
    expanded: bool,
}
impl League {
    /// Create or verify the current plan. Grace is in Unix seconds after the
    /// exclusive season end. Only results achieved inside the season qualify.
    ///
    /// # Errors
    ///
    /// Rejects invalid rules, capacities or grace overflow. A different plan under this season
    /// ID returns `AlreadyExists`. During expansion reopen the source count.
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
        let expanded = store
            .update(&key, |layout: &mut Layout| match layout {
                Layout::Missing => {
                    *layout = Layout::Original(Manifest {
                        plan: plan.clone(),
                        state: SeasonState::Open,
                    });
                    Ok(false)
                }
                Layout::Original(m) if m.plan == plan => Ok(false),
                Layout::Expanded(m) if m.plan == plan => Ok(true),
                Layout::Splitting {
                    source, expanded, ..
                } if *source == plan => Ok(*expanded),
                _ => Err(AlreadyExists.into()),
            })
            .await?;
        Ok(Self {
            store,
            key,
            plan,
            expanded,
        })
    }

    /// Return the active partition count and any unfinished expansion target.
    /// After a lost reply, reopen the reported source plan and retry the same
    /// target only when it is still pending. This never creates a season.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` for a missing season. Propagates storage and decoding errors.
    pub async fn partitions(store: &Store, season: u64) -> io::Result<(u16, Option<u16>)> {
        match store.read::<Layout>(&format!("league:v1:{season}")).await? {
            Layout::Missing => Err(NotFound.into()),
            Layout::Original(m) | Layout::Expanded(m) => Ok((m.plan.shards, None)),
            Layout::Splitting { source, target, .. } => Ok((source.shards, Some(target))),
        }
    }

    fn shard(&self, n: u16) -> String {
        if self.expanded {
            format!("{}:split:{}:{n}", self.key, self.plan.shards)
        } else {
            format!("{}:{n}", self.key)
        }
    }
    fn empty(&self) -> Board {
        Board {
            rules: self.plan.season.clone(),
            scores: Vec::new(),
            state: SeasonState::Open,
        }
    }

    fn board<'a>(&self, board: &'a mut Option<Board>) -> io::Result<&'a mut Board> {
        if self.expanded && board.is_none() {
            return Err(InvalidData.into());
        }
        let board = board.get_or_insert_with(|| self.empty());
        if board.rules != self.plan.season {
            return Err(InvalidData.into());
        }
        Ok(board)
    }

    /// Read the durable barrier guarding this settlement.
    ///
    /// # Errors
    ///
    /// During expansion returns `WouldBlock`. After publication an obsolete handle returns
    /// `AlreadyExists`. Reopen using [`Self::partitions`].
    pub async fn state(&self) -> io::Result<SeasonState> {
        Ok(self
            .store
            .read::<Layout>(&self.key)
            .await?
            .active(self)?
            .state)
    }

    /// Submit with trusted receipt time. A full shard rejects new players
    /// explicitly while allowing existing players to advance a revision.
    ///
    /// # Errors
    ///
    /// Rejects invalid times, closed seasons and stale layouts. During a split retain the
    /// original trusted receipt time and retry unconfirmed revisions in order. A full shard
    /// returns `StorageFull` for a new player.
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
                let board = self.board(board)?;
                if board.state == SeasonState::Settling(0) {
                    return Err(WouldBlock.into());
                }
                board.submit(entry, self.plan.capacity)
            })
            .await
    }

    // Reads can use the old layout until publication, even as it freezes.
    async fn check_read(&self) -> io::Result<()> {
        let mut layout = self.store.read::<Layout>(&self.key).await?;
        if layout.pending_target(self).is_some() {
            return Ok(());
        }
        layout.active(self).map(|_| ())
    }

    /// Merge per-shard prefixes in canonical order. Open seasons have no
    /// cross-shard snapshot guarantee. At most 1024 global ranks are returned.
    ///
    /// # Errors
    ///
    /// Requires a limit in 1..=1024. A missing published destination or mismatched season is
    /// invalid. If publication races the merge, refresh the layout before retrying.
    pub async fn top(&self, limit: usize) -> io::Result<Vec<ScoreEntry>> {
        if !(1..=1024).contains(&limit) {
            return Err(InvalidInput.into());
        }
        self.check_read().await?;
        let mut top = Vec::new();
        for n in 0..self.plan.shards {
            if let Some(b) = self.store.read::<Option<Board>>(&self.shard(n)).await? {
                if b.rules != self.plan.season {
                    return Err(InvalidData.into());
                }
                top.extend(b.scores.into_iter().take(limit));
                top.sort_unstable_by_key(ScoreEntry::order);
                top.truncate(limit);
            } else if self.expanded {
                return Err(InvalidData.into());
            }
        }
        self.check_read().await?;
        Ok(top)
    }

    /// Freeze every shard, then post by immutable global rank. Retry with
    /// the original settlement ID after any interruption.
    ///
    /// # Errors
    ///
    /// Rejects an early or zero settlement ID and conflicting settlement attempts. Expansion
    /// temporarily blocks settlement. Ledger failures may follow earlier awards, so always
    /// retry the original settlement ID.
    pub async fn settle(&self, id: u64, now: u64, bank: &dyn Economy) -> io::Result<()> {
        if id == 0 || now < self.plan.close {
            return Err(InvalidInput.into());
        }
        let done = self
            .store
            .update(&self.key, |layout: &mut Layout| {
                let m = layout.active(self)?;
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
                    let b = self.board(b)?;
                    if !matches!(b.state, SeasonState::Open) && b.state != SeasonState::Settling(id)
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
        // All shards are frozen before any external credit. The global rank
        // now identifies the same player across retries of this settlement.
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
            .update(&self.key, |layout: &mut Layout| {
                let m = layout.active(self)?;
                if !matches!(m.state,SeasonState::Settling(n)|SeasonState::Settled(n) if n==id) {
                    return Err(InvalidData.into());
                }
                m.state = SeasonState::Settled(id);
                Ok(())
            })
            .await
    }

    /// Export a complete frozen partition after successful settlement.
    ///
    /// # Errors
    ///
    /// Rejects an invalid shard, unfinished settlement or mismatched frozen board.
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
    fn split_rows(
        &self,
        n: u16,
        shards: u16,
        rows: Vec<ScoreEntry>,
    ) -> io::Result<impl Iterator<Item = (u16, Vec<ScoreEntry>)>> {
        let source = self.plan.shards;
        if rows.len() > self.plan.capacity || !rows.is_sorted_by_key(ScoreEntry::order) {
            return Err(InvalidData.into());
        }
        let mut buckets = vec![Vec::new(); usize::from(shards / source)];
        for row in rows {
            let slot = (row.player.2 % u64::from(shards)) as u16;
            if slot % source != n {
                return Err(InvalidData.into());
            }
            buckets[usize::from(slot / source)].push(row);
        }
        Ok((n..shards).step_by(source.into()).zip(buckets))
    }

    /// Start or resume expansion of an open season to an integer multiple
    /// of its current partition count, up to 256. A retry after publication
    /// returns the current handle. Retain the original plan until completion.
    ///
    /// During migration, rankings remain readable. Retry submissions and settlement after cutover.
    /// The host must keep unacknowledged inputs. Old handles reject operations
    /// after cutover. Old partitions stay frozen to fence in-flight writers.
    ///
    /// # Errors
    ///
    /// Rejects invalid target counts and a season already in settlement. A different pending
    /// target blocks progress. On failure check [`Self::partitions`] before retrying. Never
    /// overwrite conflicting staged boards.
    pub async fn expand(&self, shards: u16) -> io::Result<Self> {
        if shards <= self.plan.shards || shards > 256 || !shards.is_multiple_of(self.plan.shards) {
            return Err(InvalidInput.into());
        }
        let mut next = self.clone();
        next.plan.shards = shards;
        next.expanded = true;
        let begin = self
            .store
            .update(&self.key, |layout: &mut Layout| {
                match layout {
                    Layout::Expanded(m) if m.plan == next.plan => return Ok(false),
                    record if record.pending_target(self) == Some(shards) => {
                        return Ok(true);
                    }
                    _ => {}
                }
                let m = layout.active(self)?;
                if m.state != SeasonState::Open {
                    return Err(AlreadyExists.into());
                }
                *layout = Layout::Splitting {
                    source: self.plan.clone(),
                    expanded: self.expanded,
                    target: shards,
                };
                Ok(true)
            })
            .await?;
        if !begin {
            return Ok(next);
        }
        for n in 0..self.plan.shards {
            // Zero is reserved: a real settlement always has a nonzero ID.
            // Finalize the old board by CAS before copying its last accepted score.
            let rows = self
                .store
                .update(&self.shard(n), |slot: &mut Option<Board>| {
                    let board = self.board(slot)?;
                    if !matches!(board.state, SeasonState::Open | SeasonState::Settling(0)) {
                        return Err(InvalidData.into());
                    }
                    board.state = SeasonState::Settling(0);
                    Ok(board.scores.clone())
                })
                .await?;
            for (slot, scores) in self.split_rows(n, shards, rows)? {
                let board = Some(Board {
                    scores,
                    ..next.empty()
                });
                let bytes = postcard::to_allocvec(&board).map_err(io::Error::other)?;
                if let Err(err) = publish(&self.store, &next.shard(slot), &bytes).await {
                    // A concurrent retry may have published and already admitted new scores.
                    if err.kind() == AlreadyExists && next.state().await.is_ok() {
                        return Ok(next);
                    }
                    return Err(err);
                }
            }
        }
        self.store
            .update(&self.key, |layout: &mut Layout| {
                if layout.pending_target(self) == Some(shards) {
                    *layout = Layout::Expanded(Manifest {
                        plan: next.plan.clone(),
                        state: SeasonState::Open,
                    });
                }
                layout.active(&next).map(|_| ())
            })
            .await?;
        Ok(next)
    }

    /// Copy frozen results to a trusted archive store. Choose the original
    /// partition count or a multiple up to 256. Each source partition can
    /// then be split independently without changing score order.
    ///
    /// Publish the immutable index last. Interrupted copies may leave unreferenced
    /// content, reused by identical retries. Never delete shared parts in place.
    ///
    /// # Errors
    ///
    /// Rejects invalid partition counts and incomplete seasons. Conflicting data at an
    /// immutable key returns `AlreadyExists`. Interrupted copies may retain reusable parts.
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
            index.rows += rows.len();
            for (slot, part) in self.split_rows(n, shards, rows)? {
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
    ///
    /// # Errors
    ///
    /// Rejects an invalid season or shard count, a missing index and invalid manifest data.
    /// Partition integrity is checked lazily by [`Self::partition`].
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
    ///
    /// # Errors
    ///
    /// Fails if the partition number is out of range or a referenced part is missing, corrupt
    /// or undecodable.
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
    async fn legacy_manifest_round_trips_until_the_first_split() -> io::Result<()> {
        let rules = Season {
            id: 15,
            revision: 1,
            start: 1,
            end: 6,
            currency: 1,
            rewards: vec![7],
        };
        let store = Store::memory();
        let key = "league:v1:15";
        let raw = postcard::to_allocvec(&Some(Manifest {
            plan: Plan {
                season: rules.clone(),
                shards: 2,
                capacity: 4,
                close: 7,
            },
            state: SeasonState::Open,
        }))
        .unwrap();
        assert!(store.compare_exchange(key, None, &raw).await?);
        let league = League::open(store.clone(), rules, 2, 4, 1).await?;
        assert_eq!(store.get(key).await?.unwrap(), raw);
        let next = league.expand(4).await?;
        assert!(postcard::from_bytes::<Option<Manifest>>(&store.get(key).await?.unwrap()).is_err());
        let part = next.shard(0);
        let saved = store.get(&part).await?.unwrap();
        assert!(store.compare_exchange(&part, Some(&saved), &[0]).await?);
        assert_eq!(next.top(1).await.unwrap_err().kind(), InvalidData);
        assert_eq!(
            next.settle(1, 7, &liltwire_economy::Bank::memory())
                .await
                .unwrap_err()
                .kind(),
            InvalidData
        );
        Ok(())
    }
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
