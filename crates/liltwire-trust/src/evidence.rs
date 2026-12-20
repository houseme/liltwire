use crate::Observation;
use serde::{Deserialize, Serialize};

/// Fixed-size state summary, at most sixteen findings, no raw input bytes.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Evidence {
    /// Checker configuration revision.
    pub revision: u64,
    /// Bounded authoritative observation.
    pub sample: Observation,
    /// Finding codes in checker order, zero for empty slots.
    pub codes: [u16; 16],
    /// Sum of checker weights.
    pub score: u32,
}

/// Decision for one observation and the remaining tick budget.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Verdict {
    /// No points assigned.
    Clean,
    /// Insufficient budget, record separately from clean decisions.
    Skipped,
    /// Below the violation threshold.
    Suspicious(Evidence),
    /// At or above the configured threshold, subject to review.
    Violation(Evidence),
}

/// Persistable finding separate from any sanction.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct RiskEvent {
    /// Whether the threshold was reached.
    pub confirmed: bool,
    /// Observation and rule version needed to reproduce the decision.
    pub evidence: Evidence,
}
impl Verdict {
    /// Only suspicious or violating observations produce events.
    pub fn event(self) -> Option<RiskEvent> {
        match self {
            Self::Clean | Self::Skipped => None,
            Self::Suspicious(evidence) | Self::Violation(evidence) => Some(RiskEvent {
                confirmed: matches!(self, Self::Violation(_)),
                evidence,
            }),
        }
    }
}
