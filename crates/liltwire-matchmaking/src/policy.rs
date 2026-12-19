//! Replace an entire validated policy before the next poll.
use serde::{Deserialize, Serialize};
use std::io;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RatingPolicy {
    pub revision: u64,
    pub initial_gap: u32,
    pub expand_per_second: u32,
    pub relax_seconds: u32,
    pub expire_seconds: u32,
    /// Each entry is a required position, repeated for multiple slots.
    pub positions: Vec<u16>,
    /// Inclusive lower limits of tiers, starting with zero.
    pub tiers: Vec<u32>,
}
impl RatingPolicy {
    pub fn parse(input: &str) -> io::Result<Self> {
        let value: Self = toml::from_str(input).map_err(io::Error::other)?;
        value.validate()?;
        Ok(value)
    }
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
    pub fn tier(&self, elo: u32) -> usize {
        self.tiers.partition_point(|v| *v <= elo).saturating_sub(1)
    }
    pub(super) fn gap(&self, wait: u32) -> u32 {
        self.initial_gap
            .saturating_add(wait.saturating_mul(self.expand_per_second))
    }
}
