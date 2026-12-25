//! Bounded, revisioned seasonal leaderboards with replay-safe settlement.
mod league;
pub use league::{League, LeagueArchive};
use liltwire_economy::Economy;
use liltwire_profile::{Player, Store};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Reverse,
    io::{self, ErrorKind},
};

/// Immutable rules supplied from a trusted configuration snapshot.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Season {
    /// Unique season identifier within the store.
    pub id: u64,
    /// Monotonic configuration revision.
    pub revision: u64,
    /// Inclusive opening time in Unix seconds.
    pub start: u64,
    /// Exclusive closing time.
    pub end: u64,
    /// Currency of all awards.
    pub currency: u32,
    /// Positive credits by one-based rank, starting with first place.
    pub rewards: Vec<u64>,
}
/// A score submitted by an authoritative result processor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoreEntry {
    /// Scoped player.
    pub player: Player,
    /// Higher scores rank first.
    pub score: i64,
    /// Server timestamp when this score was reached.
    pub achieved_at: u64,
    /// Per-player revision starting at one.
    pub revision: u64,
}
impl ScoreEntry {
    fn order(&self) -> (Reverse<i64>, u64, Player) {
        (Reverse(self.score), self.achieved_at, self.player)
    }
}
/// A season freezes before its first external effect.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SeasonState {
    /// Accept scores inside the configured interval.
    #[default]
    Open,
    /// Settlement ID owning the frozen standings.
    Settling(u64),
    /// Completed settlement ID.
    Settled(u64),
}
#[derive(Serialize, Deserialize)]
struct Board {
    rules: Season,
    state: SeasonState,
    scores: Vec<ScoreEntry>,
}
/// One bounded CAS record per season. Choose a unique season for each partition.
#[derive(Clone)]
pub struct Leaderboard(Store);
fn key(id: u64) -> String {
    format!("board:{id}")
}
fn missing() -> io::Error {
    ErrorKind::NotFound.into()
}
fn validate(rules: &Season) -> io::Result<()> {
    if rules.id == 0
        || rules.revision == 0
        || rules.start >= rules.end
        || rules.currency == 0
        || rules.rewards.contains(&0)
        || rules.rewards.len() > 1024
    {
        return Err(ErrorKind::InvalidInput.into());
    }

    Ok(())
}
impl Board {
    fn submit(&mut self, entry: ScoreEntry, capacity: usize) -> io::Result<bool> {
        if self.state != SeasonState::Open
            || !(self.rules.start..self.rules.end).contains(&entry.achieved_at)
            || matches!(entry.player, (0, _, _) | (_, 0, _) | (_, _, 0))
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        if let Some(pos) = self.scores.iter().position(|s| s.player == entry.player) {
            let old = self.scores[pos];
            if old.revision.checked_add(1) != Some(entry.revision) {
                return Ok(false);
            }
            if old.achieved_at > entry.achieved_at {
                return Err(ErrorKind::InvalidInput.into());
            }
            self.scores.remove(pos);
        } else if entry.revision != 1 {
            return Ok(false);
        } else if self.scores.len() >= capacity {
            return Err(ErrorKind::StorageFull.into());
        }
        let pos = self.scores.partition_point(|s| s.order() < entry.order());
        self.scores.insert(pos, entry);

        Ok(true)
    }
}
impl Leaderboard {
    /// Create a local service.
    pub fn memory() -> Self {
        Self(Store::memory())
    }
    /// Use an existing shared store.
    pub fn new(store: Store) -> Self {
        Self(store)
    }
    /// Replace the whole configuration before freeze, preserving accepted scores.
    pub async fn publish(&self, rules: Season) -> io::Result<bool> {
        validate(&rules)?;
        self.0
            .update(&key(rules.id), |current: &mut Option<Board>| {
                if let Some(b) = current {
                    if b.rules == rules {
                        return Ok(false);
                    }
                    if b.state != SeasonState::Open
                        || rules.revision <= b.rules.revision
                        || rules.start != b.rules.start
                        || rules.end != b.rules.end
                    {
                        return Err(ErrorKind::InvalidInput.into());
                    }
                    b.rules = rules.clone();
                } else {
                    *current = Some(Board {
                        rules: rules.clone(),
                        state: SeasonState::Open,
                        scores: vec![],
                    })
                }
                Ok(true)
            })
            .await
    }
    async fn board(&self, id: u64) -> io::Result<Board> {
        self.0
            .read::<Option<Board>>(&key(id))
            .await?
            .ok_or_else(missing)
    }
    /// Insert or update on exact next revision. False requires rereading the player score.
    pub async fn submit_score(&self, id: u64, entry: ScoreEntry) -> io::Result<bool> {
        self.0
            .update(&key(id), |current: &mut Option<Board>| {
                let b = current.as_mut().ok_or_else(missing)?;
                b.submit(entry, 16384)
            })
            .await
    }
    /// Read up to 100 scores from a zero-based offset.
    pub async fn top_n(&self, id: u64, offset: usize, limit: usize) -> io::Result<Vec<ScoreEntry>> {
        if !(1..=100).contains(&limit) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let b = self.board(id).await?;
        Ok(b.scores
            .get(offset..)
            .unwrap_or_default()
            .iter()
            .take(limit)
            .copied()
            .collect())
    }
    /// Reload an authoritative score and revision after a conflicting submission.
    pub async fn score_of(&self, id: u64, player: Player) -> io::Result<Option<ScoreEntry>> {
        Ok(self
            .board(id)
            .await?
            .scores
            .into_iter()
            .find(|s| s.player == player))
    }
    /// Query the one-based rank.
    pub async fn rank_of(&self, id: u64, player: Player) -> io::Result<Option<usize>> {
        Ok(self
            .board(id)
            .await?
            .scores
            .iter()
            .position(|s| s.player == player)
            .map(|n| n + 1))
    }
    /// Query the durable settlement state.
    pub async fn season_state(&self, id: u64) -> io::Result<SeasonState> {
        Ok(self.board(id).await?.state)
    }
    /// Freeze atomically, then replay the same immutable prizes until all are posted.
    ///
    /// Drain accepted scores before freezing. After a partial credit failure,
    /// repeat the same settlement ID against the same bank. A new ID would
    /// describe a different distribution and is rejected after the freeze.
    pub async fn settle(
        &self,
        id: u64,
        settlement: u64,
        now: u64,
        economy: &dyn Economy,
    ) -> io::Result<()> {
        let key = key(id);
        let (currency, awards) = self
            .0
            .update(&key, |current: &mut Option<Board>| {
                let b = current.as_mut().ok_or_else(missing)?;
                if settlement == 0 || now < b.rules.end {
                    return Err(ErrorKind::InvalidInput.into());
                }
                match b.state {
                    SeasonState::Open => b.state = SeasonState::Settling(settlement),
                    SeasonState::Settling(s) if s == settlement => (),
                    SeasonState::Settled(s) if s == settlement => return Ok((0, Vec::new())),
                    _ => return Err(ErrorKind::AlreadyExists.into()),
                }
                Ok((
                    b.rules.currency,
                    b.scores
                        .iter()
                        .map(|e| e.player)
                        .zip(b.rules.rewards.iter().copied())
                        .collect(),
                ))
            })
            .await?;
        if currency == 0 {
            return Ok(());
        }
        for (rank, (player, amount)) in awards.into_iter().enumerate() {
            economy
                .credit(
                    player,
                    currency,
                    amount,
                    &format!("season:{id}:{settlement}:{rank}"),
                    "season",
                )
                .await?;
        }
        self.0
            .update(&key, |current: &mut Option<Board>| {
                let board = current.as_mut().ok_or_else(missing)?;
                match board.state {
                    SeasonState::Settling(id) | SeasonState::Settled(id) if id == settlement => {
                        board.state = SeasonState::Settled(settlement);
                        Ok(())
                    }
                    _ => Err(ErrorKind::InvalidData.into()),
                }
            })
            .await
    }
}
