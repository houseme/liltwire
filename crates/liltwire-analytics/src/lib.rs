//! Best-effort, bounded telemetry. The input vocabulary cannot carry free text.
//! Run Worker::run and aggregate on dedicated threads outside the simulation.
mod aggregate;
mod collector;
mod export;
mod privacy;
pub use aggregate::{Metrics, aggregate, retention};
pub use collector::{Collector, Stats, Worker, channel};
pub use export::{Exporter, JsonLines};
pub use privacy::Observation;
use serde::Serialize;

/// Supported event vocabulary.
#[derive(Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Name {
    /// Started a level attempt.
    LevelEnter,
    /// Finished or left a level attempt.
    LevelExit,
}

/// Only the collector can construct exportable records.
#[derive(Clone, Copy, Serialize)]
pub struct AnalyticsEvent {
    name: Name,
    version: u16,
    player_alias: [u8; 16],
    session_alias: [u8; 16],
    level: u32,
    duration_ms: Option<u32>,
    completed: Option<bool>,
    occurred_at: u64,
}
impl AnalyticsEvent {
    /// Event discriminator used by the aggregator.
    pub fn name(&self) -> Name {
        self.name
    }
    /// Schema revision of the input.
    pub fn version(&self) -> u16 {
        self.version
    }
    /// Pseudonym scoped to a single key epoch.
    pub fn player_alias(&self) -> [u8; 16] {
        self.player_alias
    }
    /// Nonzero level identifier.
    pub fn level(&self) -> u32 {
        self.level
    }
    /// UTC occurrence time in Unix seconds.
    pub fn occurred_at(&self) -> u64 {
        self.occurred_at
    }
}
