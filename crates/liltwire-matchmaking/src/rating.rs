//! Authoritative ratings. Each accepted result must advance the per-player result watermark.
use crate::Player;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    sync::Mutex,
};

/// Authoritative score with a replay watermark.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct Rating {
    /// Current points, initially 1500.
    pub elo: u32,
    /// Optimistic concurrency version.
    pub revision: u64,
    /// Last accepted result number for this player.
    pub last_result: u64,
    /// Opponent score and outcome retained for exact retries.
    pub last_input: Option<(u32, Outcome)>,
}

impl Default for Rating {
    fn default() -> Self {
        Self {
            elo: 1500,
            revision: 0,
            last_result: 0,
            last_input: None,
        }
    }
}

/// Verified result from the perspective of one player.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Full point for the Elo calculation.
    Won,
    /// Half point for both players.
    Draw,
    /// Zero points for the Elo calculation.
    Lost,
}

/// Persistence boundary for per-player Elo and result deduplication.
#[async_trait]
pub trait RatingStore: Send + Sync {
    /// Return the stored rating or initial state for a new player.
    async fn load(&self, player: Player) -> io::Result<Rating>;
    /// Conditionally replace the expected rating, returning false on contention.
    async fn replace(&self, player: Player, expected: Rating, next: Rating) -> io::Result<bool>;

    /// Apply results in increasing, server-supplied order. Never accept a client score.
    async fn record(
        &self,
        player: Player,
        result_id: u64,
        opponent_elo: u32,
        outcome: Outcome,
    ) -> io::Result<Rating> {
        let actual = match outcome {
            Outcome::Won => 1.,
            Outcome::Draw => 0.5,
            Outcome::Lost => 0.,
        };
        for _ in 0..8 {
            let old = self.load(player).await?;
            if result_id == 0 || result_id < old.last_result {
                return Err(ErrorKind::InvalidInput.into());
            }
            let input = Some((opponent_elo, outcome));
            if result_id == old.last_result {
                return if old.last_input == input {
                    Ok(old)
                } else {
                    Err(ErrorKind::AlreadyExists.into())
                };
            }
            let expected = 1. / (1. + 10_f64.powf((opponent_elo as f64 - old.elo as f64) / 400.));
            let next = Rating {
                elo: old
                    .elo
                    .saturating_add_signed((32. * (actual - expected)).round() as i32),
                revision: old.revision.checked_add(1).ok_or(ErrorKind::InvalidData)?,
                last_result: result_id,
                last_input: input,
            };
            if self.replace(player, old, next).await? {
                return Ok(next);
            }
        }
        Err(ErrorKind::WouldBlock.into())
    }
}

fn check(player: Player, old: Rating, next: Rating) -> io::Result<()> {
    if next.last_input.is_none()
        || player.0 == 0
        || player.1 == 0
        || player.2 == 0
        || old.revision.checked_add(1) != Some(next.revision)
        || old.last_result >= next.last_result
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

/// Isolated in-process rating table.
#[derive(Default)]
pub struct MemoryRatings(Mutex<BTreeMap<Player, Rating>>);

#[async_trait]
impl RatingStore for MemoryRatings {
    async fn load(&self, player: Player) -> io::Result<Rating> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .get(&player)
            .copied()
            .unwrap_or_default())
    }
    async fn replace(&self, player: Player, old: Rating, next: Rating) -> io::Result<bool> {
        check(player, old, next)?;
        let mut data = self.0.lock().unwrap();
        if data.get(&player).copied().unwrap_or_default() != old {
            return Ok(false);
        }
        data.insert(player, next);
        Ok(true)
    }
}

#[cfg(any(
    feature = "fjall",
    feature = "postgres",
    feature = "mysql",
    feature = "redis"
))]
mod persistent {
    use super::*;
    use liltwire_storage::Database;
    fn key((region, realm, user): Player) -> String {
        format!("rating:{region}:{realm}:{user}")
    }
    #[async_trait]
    impl RatingStore for Database {
        async fn load(&self, player: Player) -> io::Result<Rating> {
            let Some(bytes) = self.get(&key(player)).await? else {
                return Ok(Rating::default());
            };
            let (rating, tail): (Rating, _) =
                postcard::take_from_bytes(&bytes).map_err(|_| ErrorKind::InvalidData)?;
            if !tail.is_empty()
                || rating.revision == 0
                || rating.last_result == 0
                || rating.last_input.is_none()
            {
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(rating)
        }
        async fn replace(&self, player: Player, old: Rating, next: Rating) -> io::Result<bool> {
            check(player, old, next)?;
            let encode = |r| postcard::to_allocvec(&r).map_err(io::Error::other);
            let expected = (old.revision > 0).then(|| encode(old)).transpose()?;
            self.compare_exchange(&key(player), expected.as_deref(), &encode(next)?)
                .await
        }
    }
}
