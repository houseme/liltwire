//! Server-only flags and deterministic experiments. Pin one snapshot per tick.
//! The source never exposes the server's bucketing key.
mod remote;
pub use remote::{Refresh, Source, Stats};
use serde::Deserialize;
use std::{
    collections::HashMap,
    fmt,
    io::{self, ErrorKind},
    sync::Arc,
};

/// Region, realm and character used for stable bucketing.
pub type Player = (u32, u32, u64);
/// Server-side flag or experiment identifier.
pub type FlagKey = String;

/// One typed configuration value.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum FlagValue {
    /// Boolean switch.
    Enabled(bool),
    /// Signed integer setting.
    Number(i64),
    /// Text setting.
    Text(String),
}

/// Deterministic weighted assignment under a versioned server key.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentDefinition {
    /// Unique variant names in bucket order.
    pub variants: Vec<String>,
    /// Basis points per variant, totaling 10,000.
    pub weights: Vec<u32>,
    /// Version of the secret supplied separately by the server.
    pub salt_version: u64,
    /// False suspends assignment without discarding the distribution.
    pub enabled: bool,
}
/// Complete rules pinned for one operation.
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlagSet {
    /// Named switches and values.
    pub flags: HashMap<FlagKey, FlagValue>,
    /// Named rollout policies.
    #[serde(default)]
    pub experiments: HashMap<String, ExperimentDefinition>,
}
impl fmt::Debug for FlagSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlagSet")
            .field("flags", &self.flags.len())
            .field("experiments", &self.experiments.len())
            .finish()
    }
}

impl FlagSet {
    /// Check names, distribution totals and size bounds before publication.
    pub fn validate(&self) -> io::Result<()> {
        let valid = |name: &str| {
            !name.is_empty()
                && name.len() <= 128
                && name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'-'))
        };
        if self.flags.len() + self.experiments.len() > 4096 || self.flags.keys().any(|k| !valid(k))
        {
            return Err(ErrorKind::InvalidData.into());
        }
        for (key, exp) in &self.experiments {
            if !valid(key)
                || exp.salt_version == 0
                || exp.variants.is_empty()
                || exp.variants.len() > 32
                || exp.variants.len() != exp.weights.len()
                || exp.weights.iter().copied().map(u64::from).sum::<u64>() != 10_000
                || exp
                    .variants
                    .iter()
                    .enumerate()
                    .any(|(i, v)| !valid(v) || exp.variants[..i].contains(v))
            {
                return Err(ErrorKind::InvalidData.into());
            }
        }
        Ok(())
    }
    /// Borrow the configured value without coercing its type.
    pub fn get_flag(&self, key: &str) -> Option<&FlagValue> {
        self.flags.get(key)
    }
    /// Return true only for an explicitly enabled Boolean flag.
    pub fn evaluate(&self, key: &str) -> bool {
        matches!(self.get_flag(key), Some(FlagValue::Enabled(true)))
    }
    /// Keyed BLAKE3 over fixed-width scope, version and key. Weights in basis points.
    pub fn assign_variant(
        &self,
        key: &str,
        (region, realm, user): Player,
        salt: &[u8; 32],
    ) -> Option<&str> {
        let exp = self.experiments.get(key)?;
        if !exp.enabled || region == 0 || realm == 0 || user == 0 {
            return None;
        }
        let mut hash = blake3::Hasher::new_keyed(salt);
        hash.update(&region.to_le_bytes())
            .update(&realm.to_le_bytes())
            .update(&user.to_le_bytes())
            .update(&exp.salt_version.to_le_bytes())
            .update(key.as_bytes());
        let mut point =
            u64::from_le_bytes(hash.finalize().as_bytes()[..8].try_into().unwrap()) % 10_000;
        for (variant, weight) in exp.variants.iter().zip(&exp.weights) {
            let weight = u64::from(*weight);
            if point < weight {
                return Some(variant);
            }
            point -= weight;
        }
        None
    }
}

/// Complete publication unit for remote or file loading.
#[derive(Deserialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    /// Positive and monotonically increasing configuration number.
    pub revision: u64,
    /// Replacement rules for this revision.
    pub values: FlagSet,
}

/// Single writer. The callback must persist the audit record before success.
pub struct FlagService(Arc<Snapshot>);
impl FlagService {
    /// Validate and install a trusted initial revision.
    pub fn new(initial: Snapshot) -> io::Result<Self> {
        if initial.revision == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        initial.values.validate()?;
        Ok(Self(Arc::new(initial)))
    }
    /// Pin the active snapshot across a tick or request.
    pub fn current(&self) -> Arc<Snapshot> {
        Arc::clone(&self.0)
    }
    /// Validate and audit before replacing the snapshot, returning false for exact retries.
    pub fn publish(
        &mut self,
        next: Snapshot,
        audit: impl FnOnce(&Snapshot, &Snapshot) -> io::Result<()>,
    ) -> io::Result<bool> {
        if *self.0 == next {
            return Ok(false);
        }
        if next.revision <= self.0.revision {
            return Err(ErrorKind::InvalidInput.into());
        }
        next.values.validate()?;
        audit(&self.0, &next)?;
        self.0 = Arc::new(next);
        Ok(true)
    }
}
