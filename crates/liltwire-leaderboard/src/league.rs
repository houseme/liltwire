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
