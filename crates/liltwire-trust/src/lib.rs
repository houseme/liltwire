//! Bounded synchronous detection over trusted simulation observations.
//! Carry one budget across all players in a tick. Persist events off the tick.
mod evidence;
mod store;
pub use evidence::{Evidence, RiskEvent, Verdict};
use serde::{Deserialize, Serialize};
pub use store::RiskStore;

/// Built-in movement, rate and visibility checks.
pub mod checks {
    mod frequency;
    mod movement;
    mod visibility;
    pub use frequency::Frequency;
    pub use movement::Movement;
    pub use visibility::Visibility;
}

/// Region, realm and character key.
pub type Player = (u32, u32, u64);

/// Construct from server snapshots only. Distance units and tick duration are game specific.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Observation {
    /// Verified actor.
    pub player: Player,
    /// Global room number.
    pub room: u64,
    /// Room ownership generation.
    pub epoch: u64,
    /// Authoritative simulation step.
    pub tick: u64,
    /// Accepted input number.
    pub sequence: u64,
    /// Server-measured displacement in simulation units.
    pub displacement: [i32; 2],
    /// Input count over the configured server window.
    pub inputs_in_window: u32,
    /// Whether an interaction was attempted.
    pub interacted: bool,
    /// Visibility at the authoritative observation step.
    pub target_visible: bool,
}

/// Return a stable checker code and its contribution. Implementations must be
/// deterministic, constant work and free of I/O.
pub trait Check: Send + Sync {
    /// Return a stable reason code and points for a finding.
    fn check(&self, sample: &Observation) -> Option<(u16, u16)>;
}

/// Per-tick work limit shared across all players in a room.
pub struct Budget {
    remaining: u16,
    /// Observations skipped due to insufficient remaining work.
    pub skipped: u64,
}
impl Budget {
    /// Start a tick with up to 4096 checker calls.
    pub fn new(limit: u16) -> Self {
        Self {
            remaining: limit.min(4096),
            skipped: 0,
        }
    }
}

/// Deterministic decision interface for replay and live input.
pub trait TrustEvaluator {
    /// Charge a complete evaluation or skip it without partial results.
    fn evaluate(&self, sample: Observation, budget: &mut Budget) -> Verdict;
}

/// Ordered set of checks and a review threshold.
pub struct Rules {
    checks: Vec<Box<dyn Check>>,
    threshold: u32,
    revision: u64,
}
impl Rules {
    /// Validate a positive revision and threshold with one to sixteen checks.
    pub fn new(
        revision: u64,
        threshold: u32,
        checks: Vec<Box<dyn Check>>,
    ) -> std::io::Result<Self> {
        if revision == 0 || threshold == 0 || !(1..=16).contains(&checks.len()) {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            revision,
            threshold,
            checks,
        })
    }
}
impl TrustEvaluator for Rules {
    fn evaluate(&self, sample: Observation, budget: &mut Budget) -> Verdict {
        let Some(remaining) = budget.remaining.checked_sub(self.checks.len() as u16) else {
            budget.skipped = budget.skipped.saturating_add(1);
            return Verdict::Skipped;
        };
        budget.remaining = remaining;
        let mut codes = [0; 16];
        let mut score = 0;
        for (slot, check) in codes.iter_mut().zip(&self.checks) {
            if let Some((code, points)) = check.check(&sample) {
                *slot = code;
                score += u32::from(points);
            }
        }
        if score == 0 {
            return Verdict::Clean;
        }
        let evidence = Evidence {
            revision: self.revision,
            sample,
            codes,
            score,
        };
        if score >= self.threshold {
            Verdict::Violation(evidence)
        } else {
            Verdict::Suspicious(evidence)
        }
    }
}
