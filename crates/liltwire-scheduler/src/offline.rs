//! Fixed UTC windows for a trusted single-character checkpoint format.
//! Use one task ID per character. Never reuse that task for another character.
use super::*;
use liltwire_economy::{Economy, Player, Receipt};
use liltwire_game::storage::CheckpointStore;

/// Single-character checkpoint consumed by offline settlement.
#[derive(Serialize, Deserialize)]
pub struct OfflineState {
    /// Verified checkpoint owner.
    pub player: Player,
    /// Inclusive start of the offline interval in Unix seconds.
    pub offline_since: i64,
    /// Exclusive end of the interval in Unix seconds.
    pub offline_until: i64,
    /// Rules in force when the checkpoint was written.
    pub rule_version: u64,
}

/// Calculate an offline award from a verified checkpoint.
pub struct OfflineJob<S> {
    /// Trusted room checkpoint reader.
    pub checkpoints: S,
    /// Expected source room.
    pub room: u64,
    /// Exact generation required for this calculation.
    pub owner_epoch: u64,
    /// Character authorized for this task.
    pub player: Player,
    /// Asset to credit after commit.
    pub currency: u32,
    /// Units earned for each eligible second.
    pub per_second: u64,
    /// Window width in seconds, aligned to the Unix epoch.
    pub period_seconds: u32,
    /// Required checkpoint and schedule revision.
    pub rule_version: u64,
}

#[derive(Serialize, Deserialize)]
struct Award {
    player: Player,
    currency: u32,
    amount: u64,
    checkpoint_tick: u64,
}

fn read<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    let (v, tail) = postcard::take_from_bytes(bytes).map_err(|_| ErrorKind::InvalidData)?;
    if !tail.is_empty() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(v)
}

#[async_trait]
impl<S: CheckpointStore> Job for OfflineJob<S> {
    async fn prepare(&self, run: &TaskRun) -> io::Result<Vec<u8>> {
        let width = i64::from(self.period_seconds);
        if width == 0
            || run.window_id % width != 0
            || run.task.rule_version != self.rule_version
            || self.currency == 0
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let recovery = self
            .checkpoints
            .load_checkpoint(self.room)
            .await?
            .ok_or(ErrorKind::NotFound)?;
        let snapshot = recovery.snapshot;
        if recovery.used_previous
            || snapshot.epoch != self.owner_epoch
            || snapshot.room_id != self.room
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let state: OfflineState = read(&snapshot.payload)?;
        if state.player != self.player
            || state.rule_version != self.rule_version
            || state.offline_until < state.offline_since
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let start = run
            .window_id
            .checked_sub(width)
            .ok_or(ErrorKind::InvalidInput)?
            .max(state.offline_since);
        let end = run.window_id.min(state.offline_until);
        let seconds = end.saturating_sub(start).max(0) as u64;
        let amount = self
            .per_second
            .checked_mul(seconds)
            .ok_or(ErrorKind::InvalidInput)?;
        postcard::to_allocvec(&Award {
            player: state.player,
            currency: self.currency,
            amount,
            checkpoint_tick: snapshot.tick,
        })
        .map_err(|_| ErrorKind::InvalidData.into())
    }
}

impl Engine {
    /// Dispatch only an immutable successful result. Replaying after a lost
    /// response is safe because the task-window key is also the economy key.
    pub async fn settle_offline(
        &self,
        id: &str,
        window: i64,
        economy: &dyn Economy,
    ) -> io::Result<Option<Receipt>> {
        let mut rows = self.list_runs(id, &[window]).await?;
        let run = rows.pop().ok_or(ErrorKind::NotFound)?;
        let JobOutcome::Succeeded(ref bytes) = run.outcome else {
            return Err(ErrorKind::WouldBlock.into());
        };
        let award: Award = read(bytes)?;
        if award.amount == 0 {
            return Ok(None);
        }
        economy
            .credit(
                award.player,
                award.currency,
                award.amount,
                &run.key(),
                "offline",
            )
            .await
            .map(Some)
    }
}
