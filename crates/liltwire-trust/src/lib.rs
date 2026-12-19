//! Bounded synchronous detection over trusted simulation observations.
//! Carry one budget across all players in a tick. Persist events off the tick.
mod evidence;
mod store;
pub use evidence::{Evidence, RiskEvent, Verdict};
use serde::{Deserialize, Serialize};
pub use store::RiskStore;

pub mod checks {
    mod frequency;
    mod movement;
    mod visibility;
    pub use frequency::Frequency;
    pub use movement::Movement;
    pub use visibility::Visibility;
}

pub type Player = (u32, u32, u64);

/// Construct from server snapshots only. Distance units and tick duration are game specific.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Observation {
    pub player: Player,
    pub room: u64,
    pub epoch: u64,
    pub tick: u64,
    pub sequence: u64,
    pub displacement: [i32; 2],
    pub inputs_in_window: u32,
    pub interacted: bool,
    pub target_visible: bool,
}

/// Return a stable checker code and its contribution. Implementations must be
/// deterministic, constant work and free of I/O.
pub trait Check: Send + Sync {
    fn check(&self, sample: &Observation) -> Option<(u16, u16)>;
}

pub struct Budget {
    remaining: u16,
    pub skipped: u64,
}
impl Budget {
    pub fn new(limit: u16) -> Self {
        Self {
            remaining: limit.min(4096),
            skipped: 0,
        }
    }
}

pub trait TrustEvaluator {
    fn evaluate(&self, sample: Observation, budget: &mut Budget) -> Verdict;
}

pub struct Rules {
    checks: Vec<Box<dyn Check>>,
    threshold: u32,
    revision: u64,
}
impl Rules {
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
