//! Read-only static release verification. The host validates gameplay values.
use crate::invalid;
use serde::{Deserialize, Serialize};
use std::{fs, io, path::Path};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    revision: u64,
    rollback_revision: u64,
    baseline_protocol: u32,
    candidate_protocol: u32,
    config_revision: u64,
    routes: Vec<u16>,
    events: Vec<u16>,
}

pub(super) fn check(base: &str, candidate: &str, rules: &str, manifest: &str) -> io::Result<()> {
    let plan: Plan = toml::from_str(&fs::read_to_string(manifest)?).map_err(io::Error::other)?;
    let source = fs::read_to_string(rules)?;
    let values = source.parse::<toml::Table>().map_err(io::Error::other)?;
    if plan.rollback_revision == 0
        || plan.revision <= plan.rollback_revision
        || plan.candidate_protocol < plan.baseline_protocol
        || plan.config_revision == 0
        || values
            .get("revision")
            .and_then(toml::Value::as_integer)
            .and_then(|v| u64::try_from(v).ok())
            != Some(plan.config_revision)
        || !values.get("values").is_some_and(toml::Value::is_table)
    {
        return Err(invalid(
            "inconsistent release, rollback, protocol or configuration revision",
        ));
    }
    let old = liltwire_protocol::describe(Path::new(base), plan.baseline_protocol)?;
    let next = liltwire_protocol::describe(Path::new(candidate), plan.candidate_protocol)?;
    let changes = old.breaking_changes(&next);
    if !changes.is_empty() {
        return Err(invalid(&changes.join(", ")));
    }
    for id in &plan.routes {
        if !next.routes.contains_key(id) {
            return Err(invalid(&format!("release requires route {id}")));
        }
    }
    for id in &plan.events {
        if !next.events.contains_key(id) {
            return Err(invalid(&format!("release requires event {id}")));
        }
    }
    let mut proof = toml::Table::try_from(plan).map_err(io::Error::other)?;
    proof.insert(
        "config_hash".into(),
        blake3::hash(source.as_bytes()).to_string().into(),
    );
    proof.insert("baseline_hash".into(), old.source_hash.into());
    proof.insert("candidate_hash".into(), next.source_hash.into());
    print!("{}", toml::to_string(&proof).map_err(io::Error::other)?);
    Ok(())
}
