//! Replace an entire validated policy before the next poll.
use serde::{Deserialize, Serialize};
use std::io;
/// Validated matching parameters for one deployment revision.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RatingPolicy {
    /// Increasing configuration number.
    pub revision: u64,
    /// Maximum initial distance from the anchor rating.
    pub initial_gap: u32,
    /// Additional rating points allowed per second of waiting.
    pub expand_per_second: u32,
    /// Seconds until role and score constraints relax.
    pub relax_seconds: u32,
    /// Ticket lifetime in seconds, fixed when enqueued.
    pub expire_seconds: u32,
    /// Each entry is a required position, repeated for multiple slots.
    pub positions: Vec<u16>,
    /// Inclusive lower limits of tiers, starting with zero.
    pub tiers: Vec<u32>,
}
impl RatingPolicy {
    /// Decode a complete TOML policy and check its bounds.
    pub fn parse(input: &str) -> io::Result<Self> {
        let value: Self = toml::from_str(input).map_err(io::Error::other)?;
        value.validate()?;
        Ok(value)
    }
    /// Reject impossible timing, capacity and tier settings.
    pub fn validate(&self) -> io::Result<()> {
        if self.revision == 0
            || self.relax_seconds >= self.expire_seconds
            || self.positions.is_empty()
            || self.positions.len() > 128
            || self.tiers.first() != Some(&0)
            || self.tiers.windows(2).any(|x| x[0] >= x[1])
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
    /// Return the zero-based tier whose inclusive lower bound contains this score.
    pub fn tier(&self, elo: u32) -> usize {
        self.tiers.partition_point(|v| *v <= elo).saturating_sub(1)
    }
    pub(super) fn gap(&self, wait: u32) -> u32 {
        self.initial_gap
            .saturating_add(wait.saturating_mul(self.expand_per_second))
    }
}
