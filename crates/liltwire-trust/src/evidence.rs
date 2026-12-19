use crate::Observation;
use serde::{Deserialize, Serialize};

/// Fixed-size state summary, at most sixteen findings, no raw input bytes.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Evidence {
    pub revision: u64,
    pub sample: Observation,
    pub codes: [u16; 16],
    pub score: u32,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Verdict {
    Clean,
    Skipped,
    Suspicious(Evidence),
    Violation(Evidence),
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct RiskEvent {
    pub confirmed: bool,
    pub evidence: Evidence,
}
impl Verdict {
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
