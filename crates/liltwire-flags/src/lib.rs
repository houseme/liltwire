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

pub type Player = (u32, u32, u64);
pub type FlagKey = String;

#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum FlagValue {
    Enabled(bool),
    Number(i64),
    Text(String),
}

#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentDefinition {
    pub variants: Vec<String>,
    pub weights: Vec<u32>,
    pub salt_version: u64,
    pub enabled: bool,
}
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlagSet {
    pub flags: HashMap<FlagKey, FlagValue>,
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
    pub fn get_flag(&self, key: &str) -> Option<&FlagValue> {
        self.flags.get(key)
    }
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

#[derive(Deserialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub revision: u64,
    pub values: FlagSet,
}

/// Single writer. The callback must persist the audit record before success.
pub struct FlagService(Arc<Snapshot>);
impl FlagService {
    pub fn new(initial: Snapshot) -> io::Result<Self> {
        if initial.revision == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        initial.values.validate()?;
        Ok(Self(Arc::new(initial)))
    }
    pub fn current(&self) -> Arc<Snapshot> {
        Arc::clone(&self.0)
    }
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
