//! Versioned traffic splitting at session admission. Established links stay
//! on their owners. Use a trusted account ID for sticky cohorts, or explicitly
//! opt into independent sampling for anonymous connections.

use crate::{
    Config, Gateway, Placement, Registry, busy, discovery::Discovery, invalid, routing::RouteKey,
};
use serde::Deserialize;
use std::{collections::BTreeSet, io, sync::Arc};

const SCALE: u16 = 10_000;

/// Unit of selection. The standalone runner has no account verifier.
#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SplitBy {
    /// Require a nonzero, authenticated account ID for unpinned admissions.
    #[default]
    Account,
    /// Independently sample each incoming connection. No reconnect affinity.
    Connection,
}

/// The two versions of a deployment or experiment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Variant {
    /// Current version or control group.
    Stable,
    /// New version or treatment group.
    Candidate,
}

/// Complete traffic policy for a service. Backend sets are disjoint. A
/// version's destinations are intersected with the authorized route, health,
/// circuit and capacity at admission. An unavailable group never spills over.
/// Account lists are server-side data. Do not log the raw policy.
#[derive(Clone, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Rollout {
    /// Stable experiment identifier. Changing it reshuffles the sample.
    pub experiment: String,
    /// Defaults to account assignment.
    #[serde(default)]
    pub by: SplitBy,
    /// Existing version's backend names.
    pub stable: BTreeSet<String>,
    /// New version's backend names.
    pub candidate: BTreeSet<String>,
    /// Fraction of unlisted subjects routed to the candidate, in 0..=10000.
    pub candidate_bps: u16,
    /// Always route these accounts to the candidate, even at zero percent.
    #[serde(default)]
    pub include_accounts: BTreeSet<u64>,
    /// Keep these accounts on stable, even at one hundred percent.
    #[serde(default)]
    pub exclude_accounts: BTreeSet<u64>,
}

impl Rollout {
    /// Check a complete policy before publication. Static mode supports one
    /// endpoint per version. Use discovery for pools of interchangeable peers.
    pub fn validate(&self, config: &Config, discovery: bool) -> io::Result<()> {
        if !(1..=128).contains(&self.experiment.len())
            || !self
                .experiment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || self.candidate_bps > SCALE
            || self.stable.is_empty()
            || self.candidate.is_empty()
            || !self.stable.is_disjoint(&self.candidate)
            || (!discovery && (self.stable.len() != 1 || self.candidate.len() != 1))
            || self
                .stable
                .iter()
                .chain(&self.candidate)
                .any(|n| !config.backends.contains_key(n))
            || self.include_accounts.len() + self.exclude_accounts.len() > 65536
            || !self.include_accounts.is_disjoint(&self.exclude_accounts)
            || self.include_accounts.contains(&0)
            || self.exclude_accounts.contains(&0)
            || (self.by == SplitBy::Connection
                && (!self.include_accounts.is_empty() || !self.exclude_accounts.is_empty()))
        {
            return Err(invalid(
                "invalid rollout groups, experiment, share or account overrides",
            ));
        }
        Ok(())
    }

    /// Assign a verified account. The hash deliberately excludes revision,
    /// connection, role, backend membership and the current traffic share.
    pub fn assign(&self, account_id: u64) -> io::Result<Variant> {
        if self.by != SplitBy::Account || account_id == 0 {
            return Err(invalid("account rollout requires a verified account"));
        }
        if self.include_accounts.contains(&account_id) {
            return Ok(Variant::Candidate);
        }
        if self.exclude_accounts.contains(&account_id) {
            return Ok(Variant::Stable);
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"liltwire.gateway.account.v1\0")
            .update(&account_id.to_le_bytes())
            .update(self.experiment.as_bytes());
        let value = u64::from_le_bytes(hash.finalize().as_bytes()[..8].try_into().unwrap());
        Ok(self.sample(value))
    }

    fn sample(&self, value: u64) -> Variant {
        if value % u64::from(SCALE) < u64::from(self.candidate_bps) {
            Variant::Candidate
        } else {
            Variant::Stable
        }
    }

    pub(super) fn group(&self, variant: Variant) -> &BTreeSet<String> {
        match variant {
            Variant::Stable => &self.stable,
            Variant::Candidate => &self.candidate,
        }
    }

    pub(super) fn active_groups(&self) -> impl Iterator<Item = &BTreeSet<String>> {
        [
            (self.candidate_bps < SCALE || !self.exclude_accounts.is_empty())
                .then_some(&self.stable),
            (self.candidate_bps > 0 || !self.include_accounts.is_empty())
                .then_some(&self.candidate),
        ]
        .into_iter()
        .flatten()
    }

    pub(super) fn active(&self, name: &str) -> bool {
        self.active_groups().any(|group| group.contains(name))
    }
}

/// Read-only decision. Reuse its revision when reserving the actual slot.
/// The gateway never holds capacity while a host issues or checks a ticket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Assignment {
    /// Routing revision observed during selection.
    pub revision: u64,
    /// Exact destination within the selected group.
    pub backend: String,
    /// Absent for an authoritative reconnect or a service without a rollout.
    pub variant: Option<Variant>,
}

impl Assignment {
    /// Bind a session to this exact selection. A newer revision refuses it.
    pub fn placement(&self) -> Placement<'_> {
        Placement {
            revision: self.revision,
            backend: &self.backend,
        }
    }
}

impl Registry {
    pub(super) fn anonymous_variant(&self) -> io::Result<Option<Variant>> {
        match &self.rollout {
            None => Ok(None),
            Some(policy) if policy.by == SplitBy::Connection => Ok(Some(
                policy.sample(getrandom::u64().map_err(io::Error::other)?),
            )),
            Some(_) => Err(invalid("rollout requires verified account routing")),
        }
    }

    pub(super) fn routed(&self, name: &str) -> bool {
        self.rollout.as_ref().map_or_else(
            || self.pool.is_some() || name == self.config.target,
            |policy| policy.active(name),
        )
    }

    pub(super) fn check_rollout_move(&self, source: &str, target: &str) -> io::Result<()> {
        if let Some(policy) = &self.rollout
            && (!policy.active(target)
                || (policy.active(source)
                    && policy.stable.contains(source) != policy.stable.contains(target)))
        {
            return Err(invalid(
                "cut over new admissions before moving between versions",
            ));
        }
        Ok(())
    }

    pub(super) fn check_rollout(
        &self,
        policy: &Rollout,
        config: &Config,
        discovery: Option<&Discovery>,
    ) -> io::Result<()> {
        policy.validate(config, discovery.is_some())?;
        if self.rollout.as_ref().is_some_and(|old| old.by != policy.by) {
            return Err(invalid("cannot change rollout identity mode"));
        }
        if policy.stable.iter().chain(&policy.candidate).any(|name| {
            policy.active(name) && (self.sealed.contains_key(name) || self.uncertain.contains(name))
        }) {
            return Err(busy("rollout targets a retired or uncertain backend"));
        }
        // A deliberate edit must not redirect traffic into a known outage.
        // A later health-only refresh can still withdraw every destination.
        if let (Some(pool), Some(health)) = (&self.pool, discovery) {
            let now = tokio::time::Instant::now();
            for group in policy.active_groups() {
                if !group
                    .iter()
                    .any(|name| health.healthy.contains(name) && pool.available(name, now))
                {
                    return Err(busy("rollout group has no healthy destination"));
                }
            }
        }
        Ok(())
    }
}

impl Gateway {
    /// Install the initial policy on a newly constructed, unshared gateway.
    /// Subsequent changes require a new revision.
    pub fn with_rollout(mut self, policy: Rollout) -> io::Result<Self> {
        let state = Arc::get_mut(&mut self.0)
            .ok_or_else(|| invalid("gateway already shared"))?
            .state
            .get_mut()
            .expect("gateway registry poisoned");
        if state.next_id != 0 || state.rollout.is_some() {
            return Err(invalid("gateway already in use"));
        }
        state.check_rollout(
            &policy,
            &state.config,
            state.pool.as_ref().map(|p| &p.policy),
        )?;
        state.rollout = Some(policy);
        Ok(self)
    }

    /// Read the assignment mode without copying any account lists.
    pub fn split_by(&self) -> Option<SplitBy> {
        self.lock().rollout.as_ref().map(|policy| policy.by)
    }

    /// Copy the policy together with its revision for a control-plane edit.
    pub fn rollout(&self) -> Option<(u64, Rollout)> {
        let state = self.lock();
        Some((state.config.revision, state.rollout.clone()?))
    }

    /// Atomically replace a policy if the expected revision is still current.
    /// Returns the new revision. A stale or invalid operation changes nothing.
    pub fn replace_rollout(&self, expected: u64, policy: Rollout) -> io::Result<u64> {
        let mut state = self.lock();
        if state.config.revision != expected || state.rollout.is_none() {
            return Err(invalid("missing rollout or stale revision"));
        }
        state.check_rollout(
            &policy,
            &state.config,
            state.pool.as_ref().map(|p| &p.policy),
        )?;
        let revision = expected
            .checked_add(1)
            .ok_or_else(|| invalid("revision exhausted"))?;
        state.config.revision = revision;
        state.rollout = Some(policy);
        Ok(revision)
    }

    /// Follow an externally versioned policy for a fixed pool. A follower
    /// may skip revisions. Only an identical retry returns `Ok(false)`.
    /// Validate pool identity, version and availability under the admission lock.
    pub fn apply_rollout_snapshot(
        &self,
        base: &Config,
        revision: u64,
        policy: Rollout,
    ) -> io::Result<bool> {
        let mut state = self.lock();
        let mut current = state.config.clone();
        let installed = current.revision;
        current.revision = base.revision;
        if &current != base
            || installed < base.revision
            || revision < installed
            || state.rollout.is_none()
        {
            return Err(invalid("stale rollout or different pool"));
        }
        if revision == installed {
            return if state.rollout.as_ref() == Some(&policy) {
                Ok(false)
            } else {
                Err(invalid("conflicting rollout revision"))
            };
        }
        state.check_rollout(
            &policy,
            &state.config,
            state.pool.as_ref().map(|p| &p.policy),
        )?;
        state.config.revision = revision;
        state.rollout = Some(policy);
        Ok(true)
    }

    /// Change the percentage while retaining explicit account assignments.
    pub fn set_share(&self, expected: u64, candidate_bps: u16) -> io::Result<u64> {
        let (_, mut policy) = self
            .rollout()
            .filter(|(rev, _)| *rev == expected)
            .ok_or_else(|| invalid("missing rollout or stale revision"))?;
        policy.candidate_bps = candidate_bps;
        self.replace_rollout(expected, policy)
    }

    /// Move all future unpinned logins to one side, clearing both override lists.
    /// Live streams, trusted owner placements and reconnects are unaffected.
    pub fn cutover(&self, expected: u64, variant: Variant) -> io::Result<u64> {
        let (_, mut policy) = self
            .rollout()
            .filter(|(rev, _)| *rev == expected)
            .ok_or_else(|| invalid("missing rollout or stale revision"))?;
        policy.candidate_bps = if variant == Variant::Candidate {
            SCALE
        } else {
            0
        };
        policy.include_accounts.clear();
        policy.exclude_accounts.clear();
        self.replace_rollout(expected, policy)
    }

    /// Atomically publish a complete unscoped configuration and rollout.
    /// Existing discovery settings can change only within discovery mode.
    pub fn reload_rollout(
        &self,
        config: Config,
        discovery: Option<Discovery>,
        policy: Rollout,
    ) -> io::Result<()> {
        if let Some(d) = &discovery {
            d.validate(&config)?;
        }
        self.install(config, discovery, None, Some(policy))
    }

    /// Select an eligible destination before issuing a ticket or forwarding
    /// a verified login. If the ticket already has a trusted issuer, require
    /// that exact backend in the account's assigned group.
    pub fn resolve_account(
        &self,
        route: Option<RouteKey>,
        account_id: u64,
        issuer: Option<&str>,
    ) -> io::Result<Assignment> {
        if account_id == 0 {
            return Err(invalid("missing verified account"));
        }
        let state = self.lock();
        let variant = state
            .rollout
            .as_ref()
            .map(|policy| policy.assign(account_id))
            .transpose()?;
        self.resolve(&state, route, issuer, variant)
    }

    /// Preserve a verified reconnect's authoritative owner across a cutover.
    /// Only a trusted ticket verifier or directory may supply the backend.
    pub fn resolve_owner(&self, route: Option<RouteKey>, owner: &str) -> io::Result<Assignment> {
        self.resolve(&self.lock(), route, Some(owner), None)
    }

    fn resolve(
        &self,
        state: &Registry,
        route: Option<RouteKey>,
        issuer: Option<&str>,
        variant: Option<Variant>,
    ) -> io::Result<Assignment> {
        let revision = state.config.revision;
        let placement = issuer.map(|backend| Placement { revision, backend });
        let name = state.select_backend(route, placement, variant)?;
        if state.admissions_closed
            || state.sessions.len() >= self.0.limits.max_sessions
            || state.available_slots(name, tokio::time::Instant::now()) == 0
        {
            return Err(busy("gateway or backend unavailable"));
        }
        Ok(Assignment {
            revision,
            backend: name.to_owned(),
            variant,
        })
    }
}
