//! Opt-in service discovery from versioned, trusted control-plane snapshots.
//!
//! Use [Gateway::with_discovery] for interchangeable backends. Route players
//! that must join a specific room separately. Each [Gateway::reload_discovery] supplies the
//! entire healthy set at the new route revision. Retire by removing a name from
//! that set. Retain the immutable backend definition until process restart.
//! Updates never move existing owners or retry a backend operation.

use crate::{Config, Gateway, GatewayLimits, Registration, Registry, busy, invalid};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    io::{self, ErrorKind},
    net::SocketAddr,
    ops::Bound::{Included, Unbounded},
    time::Duration,
};
use tokio::{sync::OwnedSemaphorePermit, time::Instant};

/// Explicitly supply healthy backend names. An empty set pauses new admissions.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Discovery {
    /// Complete set of interchangeable instances eligible for health-based selection.
    pub healthy: BTreeSet<String>,
    /// Consecutive transient failures while attaching new owners. Defaults to 3.
    #[serde(default = "default_threshold")]
    pub failure_threshold: u32,
    /// After this delay a single new Attach can test recovery. Defaults to 5000.
    #[serde(default = "default_cooldown")]
    pub cooldown_ms: u64,
}

fn default_threshold() -> u32 {
    3
}

fn default_cooldown() -> u64 {
    5_000
}

impl Discovery {
    /// Check all healthy names against this route revision and validate circuit timing.
    pub fn validate(&self, routes: &Config) -> io::Result<()> {
        if self.failure_threshold == 0
            || self.cooldown_ms == 0
            || Instant::now().checked_add(self.cooldown()).is_none()
            || self
                .healthy
                .iter()
                .any(|name| !routes.backends.contains_key(name))
        {
            return Err(invalid("invalid discovery limits or unknown backend"));
        }
        Ok(())
    }

    fn cooldown(&self) -> Duration {
        Duration::from_millis(self.cooldown_ms)
    }
}

/// Per-backend capacity and admission state at one route revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackendStats {
    /// Configured backend name.
    pub name: String,
    /// Revision used to evaluate this backend.
    pub revision: u64,
    /// Whether this is the static admission target.
    pub target: bool,
    /// Membership in the discovery health list, or None for static routing.
    pub healthy: Option<bool>,
    /// Maximum number of backend slots.
    pub capacity: usize,
    /// Taken slots, including pending attachments and migration reservations.
    pub occupied: usize,
    /// Registrations on this backend, including pending and failed attachments.
    pub admitted_sessions: u64,
    /// Whether an unpinned new session can currently select this backend.
    /// On scoped gateways this covers any group in the route table. It does
    /// not guarantee admission for a particular [crate::routing::RouteKey].
    pub eligible: bool,
    /// Retirement has closed admissions to this instance.
    pub sealed: bool,
    /// A handoff left ownership or cleanup unresolved.
    pub uncertain: bool,
    /// Current discovery circuit state.
    pub circuit: CircuitState,
    /// Transient Attach failures observed in discovery mode.
    pub attach_failures: u64,
    /// Transitions into cooldown, including failed probes.
    pub circuit_trips: u64,
}

/// Discovery circuit state for new attachments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CircuitState {
    /// Static routing has no circuit breaker.
    Disabled,
    /// Ordinary attachment is allowed by the circuit.
    Closed,
    /// Waiting for cooldown to end.
    Open,
    /// One trial attachment is allowed.
    HalfOpen,
    /// The trial attachment is in flight.
    Probing,
}

#[derive(Default)]
struct Circuit {
    consecutive: u32,
    retry_at: Option<Instant>,
    // Only one pending Attach is allowed after the cooldown. Older concurrent
    // attempts must not change the result of a newer probe, even after it ends.
    last_probe: u64,
    probing: bool,
    failures: u64,
    trips: u64,
}

impl Circuit {
    fn available(&self, now: Instant) -> bool {
        !self.probing && self.retry_at.is_none_or(|at| at <= now)
    }

    fn observe(&mut self, id: u64, error: Option<&io::Error>, policy: &Discovery) {
        let failed = error.is_some_and(|e| {
            matches!(
                e.kind(),
                ErrorKind::TimedOut
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe
                    | ErrorKind::NotConnected
                    | ErrorKind::HostUnreachable
                    | ErrorKind::NetworkUnreachable
                    | ErrorKind::NetworkDown
            )
        });
        if failed {
            self.failures = self.failures.saturating_add(1);
        }
        if id < self.last_probe || (self.retry_at.is_some() && id != self.last_probe) {
            return;
        }
        let probe = std::mem::take(&mut self.probing);
        if failed {
            self.consecutive = self.consecutive.saturating_add(1);
            if probe || self.consecutive >= policy.failure_threshold {
                self.trips = self.trips.saturating_add(1);
                self.retry_at = Some(Instant::now() + policy.cooldown());
            }
        } else if error.is_none() {
            self.consecutive = 0;
            self.retry_at = None;
        }
    }
}

pub(super) struct Pool {
    pub(super) policy: Discovery,
    circuits: BTreeMap<String, Circuit>,
    last: String,
}

impl Pool {
    pub(super) fn cancel_probe(&mut self, name: &str, id: u64) {
        if let Some(circuit) = self.circuits.get_mut(name)
            && circuit.last_probe == id
        {
            circuit.probing = false;
        }
    }

    pub(super) fn available(&self, name: &str, now: Instant) -> bool {
        self.circuits.get(name).is_none_or(|c| c.available(now))
    }
}

impl Registration {
    pub(super) fn observe_attachment(&self, error: Option<&io::Error>) {
        let mut state = self.gateway.lock();
        let Registry {
            pool: Some(pool),
            sessions,
            ..
        } = &mut *state
        else {
            return;
        };
        let backend = &sessions[&self.id].binding.backend;
        if let Some(circuit) = pool.circuits.get_mut(backend) {
            circuit.observe(self.id, error, &pool.policy);
        }
    }
}

impl Registry {
    // An explicit entry, including an empty one, takes precedence over route
    // zero. Keep endpoint selection and reply validation on the same rule.
    fn probe_routes(&self, route: u16) -> impl Iterator<Item = &BTreeSet<String>> {
        self.routes.iter().flat_map(move |groups| {
            groups.iter().filter_map(move |(key, names)| {
                (key.route == route
                    || (key.route == 0
                        && !groups.contains_key(&crate::routing::RouteKey { route, ..*key })))
                .then_some(names)
            })
        })
    }

    // The caller has already selected the static target or intersected its
    // route with the discovery health set.
    pub(super) fn available_slots(&self, name: &str, now: Instant) -> usize {
        if self.sealed.contains_key(name)
            || self.uncertain.contains(name)
            || self
                .pool
                .as_ref()
                .is_some_and(|pool| !pool.available(name, now))
        {
            return 0;
        }
        self.slots[name].permits.available_permits()
    }

    pub(super) fn check_destination(&self, name: &str) -> io::Result<()> {
        if let Some(pool) = &self.pool
            && (!pool.policy.healthy.contains(name)
                || pool
                    .circuits
                    .get(name)
                    .is_some_and(|c| c.retry_at.is_some()))
        {
            return Err(busy("destination unhealthy or circuit not closed"));
        }
        Ok(())
    }

    pub(super) fn select_backend<'a>(
        &'a self,
        route: Option<crate::routing::RouteKey>,
        placement: Option<crate::Placement<'a>>,
        variant: Option<crate::rollout::Variant>,
    ) -> io::Result<&'a str> {
        if placement.is_some_and(|p| p.revision != self.config.revision) {
            return Err(invalid("stale placement revision"));
        }
        let targets = crate::routing::targets(self.routes.as_ref(), route)?;
        let group = self.rollout.as_ref().zip(variant).map(|(r, v)| r.group(v));
        if let Some(owner) = placement {
            self.address(owner.backend)?;
            if group.is_some_and(|names| !names.contains(owner.backend)) {
                return Err(invalid("issuer outside the account's assigned version"));
            }
            if targets.is_some_and(|names| !names.contains(owner.backend)) {
                return Err(invalid("owner outside route"));
            }
            if self
                .pool
                .as_ref()
                .is_some_and(|pool| !pool.policy.healthy.contains(owner.backend))
                || self.available_slots(owner.backend, Instant::now()) == 0
            {
                return Err(busy("owner unavailable"));
            }
            return Ok(owner.backend);
        }
        let Some(pool) = &self.pool else {
            let target = group.and_then(|g| g.first()).unwrap_or(&self.config.target);
            return Ok(target);
        };
        let now = Instant::now();
        // Compare occupied / capacity exactly. Include outstanding migration
        // reservations. Rotate ties, including when all instances are idle.
        group
            .or(targets)
            .unwrap_or(&pool.policy.healthy)
            .iter()
            .filter(|name| {
                (group.is_none() || targets.is_none_or(|names| names.contains(*name)))
                    && (group.is_none() && targets.is_none() || pool.policy.healthy.contains(*name))
            })
            .filter_map(|name| {
                let free = self.available_slots(name, now);
                let total = self.config.backends[name].capacity;
                (free != 0).then_some((name, free as u128, total as u128))
            })
            .max_by(|(a, af, ac), (b, bf, bc)| {
                (af * bc)
                    .cmp(&(bf * ac))
                    .then_with(|| (*a > &pool.last).cmp(&(*b > &pool.last)))
                    .then_with(|| b.cmp(a))
            })
            .map(|(name, _, _)| name.as_str())
            .ok_or_else(|| busy("no available healthy backend"))
    }

    pub(super) fn admit(
        &mut self,
        id: u64,
        route: Option<crate::routing::RouteKey>,
        placement: Option<crate::Placement<'_>>,
    ) -> io::Result<(String, OwnedSemaphorePermit)> {
        let variant = if placement.is_none() {
            self.anonymous_variant()?
        } else {
            None
        };
        let name = self.select_backend(route, placement, variant)?.to_owned();
        let slot = self.reserve(&name)?;
        let Some(pool) = self.pool.as_mut() else {
            return Ok((name, slot));
        };
        let circuit = pool.circuits.entry(name.clone()).or_default();
        if circuit.retry_at.is_some() {
            circuit.last_probe = id;
            circuit.probing = true;
        }
        pool.last.clone_from(&name);
        Ok((name, slot))
    }
}

impl Gateway {
    /// Build a pool using trusted health snapshots, proportional occupancy and circuit breakers.
    pub fn with_discovery(
        config: Config,
        limits: GatewayLimits,
        discovery: Discovery,
    ) -> io::Result<Self> {
        discovery.validate(&config)?;
        let gateway = Self::with_limits(config, limits)?;
        gateway.lock().pool = Some(Pool {
            policy: discovery,
            circuits: BTreeMap::new(),
            last: String::new(),
        });
        Ok(gateway)
    }

    /// Apply routes and availability atomically. In-flight probes, cooldowns,
    /// and existing session bindings survive a newer discovery revision.
    /// Scoped gateways require [Gateway::reload_routes] instead.
    pub fn reload_discovery(&self, config: Config, discovery: Discovery) -> io::Result<()> {
        discovery.validate(&config)?;
        self.install(config, Some(discovery), None, None)
    }

    /// Snapshot the revision and eligible addresses for readiness probes.
    /// Scoped listeners supply their fixed service route. For each region and
    /// realm an explicit group, even an empty one, overrides route zero.
    /// The addresses are unique and ordered by backend name. No slots are taken.
    pub fn probe_targets(&self, route: Option<u16>) -> (u64, Vec<SocketAddr>) {
        let state = self.lock();
        let revision = state.config.revision;
        if state.admissions_closed
            || state.sessions.len() >= self.0.limits.max_sessions
            || state.routes.is_some() != route.is_some()
        {
            return (revision, Vec::new());
        }
        let routed =
            route.map(|route| state.probe_routes(route).flatten().collect::<BTreeSet<_>>());
        let now = Instant::now();
        let addresses = state
            .config
            .backends
            .iter()
            .filter_map(|(name, backend)| {
                let healthy = match &state.pool {
                    Some(pool) => pool.policy.healthy.contains(name),
                    None => true,
                };
                (healthy
                    && state.routed(name)
                    && routed.as_ref().is_none_or(|names| names.contains(name))
                    && state.available_slots(name, now) > 0)
                    .then_some(backend.addr)
            })
            .collect();
        (revision, addresses)
    }

    /// Validate successful World protocol replies for one [Self::probe_targets]
    /// snapshot. During a rollout each active version needs a responding
    /// destination in every nonempty served scope. Without a rollout a single
    /// eligible reply suffices. Never combine replies from different probe runs.
    pub fn probes_ready(
        &self,
        route: Option<u16>,
        revision: u64,
        responsive: &BTreeSet<SocketAddr>,
    ) -> bool {
        let state = self.lock();
        if revision != state.config.revision
            || state.admissions_closed
            || state.sessions.len() >= self.0.limits.max_sessions
            || state.routes.is_some() != route.is_some()
            || responsive.is_empty()
        {
            return false;
        }
        let now = Instant::now();
        let available = |name: &String| {
            responsive.contains(&state.config.backends[name].addr)
                && state
                    .pool
                    .as_ref()
                    .is_none_or(|p| p.policy.healthy.contains(name))
                && state.available_slots(name, now) > 0
        };
        if let Some(policy) = &state.rollout {
            let covered = |names: Option<&BTreeSet<String>>| {
                policy.active_groups().all(|group| {
                    group
                        .iter()
                        .any(|name| names.is_none_or(|s| s.contains(name)) && available(name))
                })
            };
            if let Some(route) = route {
                let mut scopes = state
                    .probe_routes(route)
                    .filter(|s| !s.is_empty())
                    .peekable();
                return scopes.peek().is_some() && scopes.all(|scope| covered(Some(scope)));
            }
            return covered(None);
        }
        match route {
            Some(route) => state.probe_routes(route).flatten().any(available),
            None => state
                .config
                .backends
                .keys()
                .any(|name| state.routed(name) && available(name)),
        }
    }

    /// Sample all configured backends in name order, or just one exact name.
    /// An unknown name returns an empty list. Sampling never starts a probe.
    pub fn backend_stats(&self, only: Option<&str>) -> Vec<BackendStats> {
        let state = self.lock();
        let now = Instant::now();
        let accepting =
            !state.admissions_closed && state.sessions.len() < self.0.limits.max_sessions;
        let routed = state
            .routes
            .as_ref()
            .map(|routes| routes.values().flatten().collect::<BTreeSet<_>>());
        let bounds = match only {
            Some(name) => (Included(name), Included(name)),
            None => (Unbounded, Unbounded),
        };
        state
            .config
            .backends
            .range::<str, _>(bounds)
            .map(|(name, b)| {
                let slots = &state.slots[name];
                let free = slots.permits.available_permits();
                let target = name == &state.config.target;
                let healthy = state.pool.as_ref().map(|p| p.policy.healthy.contains(name));
                let sealed = state.sealed.contains_key(name);
                let uncertain = state.uncertain.contains(name);
                let breaker = state.pool.as_ref().and_then(|p| p.circuits.get(name));
                let circuit = match breaker {
                    None if healthy.is_none() => CircuitState::Disabled,
                    Some(c) if c.probing => CircuitState::Probing,
                    Some(c) if c.retry_at.is_some_and(|at| at > now) => CircuitState::Open,
                    Some(c) if c.retry_at.is_some() => CircuitState::HalfOpen,
                    _ => CircuitState::Closed,
                };
                BackendStats {
                    name: name.clone(),
                    revision: state.config.revision,
                    target,
                    healthy,
                    capacity: b.capacity,
                    occupied: b.capacity - free,
                    admitted_sessions: slots.admitted,
                    eligible: accepting
                        && routed.as_ref().is_none_or(|names| names.contains(name))
                        && !sealed
                        && !uncertain
                        && free > 0
                        && state.routed(name)
                        && healthy.unwrap_or(true)
                        && breaker.is_none_or(|c| c.available(now)),
                    sealed,
                    uncertain,
                    circuit,
                    attach_failures: breaker.map_or(0, |c| c.failures),
                    circuit_trips: breaker.map_or(0, |c| c.trips),
                }
            })
            .collect()
    }

    /// Prometheus text format 0.0.4. Labels contain only configured backend
    /// names. Aggregate and per-backend samples are collected independently.
    pub fn prometheus(&self) -> String {
        let stats = self.stats();
        let mut text = String::new();
        let mut metric = |name: &str, kind: &str, value: u64| {
            writeln!(
                text,
                "# TYPE liltwire_gateway_{name} {kind}\nliltwire_gateway_{name} {value}"
            )
            .unwrap();
        };
        metric("admissions_closed", "gauge", stats.admissions_closed.into());
        metric("active_sessions", "gauge", stats.active_sessions as u64);
        metric("moving_sessions", "gauge", stats.moving_sessions as u64);
        metric(
            "uncertain_backends",
            "gauge",
            stats.uncertain_backends as u64,
        );
        metric(
            "admitted_sessions_total",
            "counter",
            stats.admitted_sessions,
        );
        metric(
            "rejected_sessions_total",
            "counter",
            stats.rejected_sessions,
        );
        metric(
            "rate_limited_sessions_total",
            "counter",
            stats.rate_limited_sessions,
        );
        metric("client_messages_total", "counter", stats.client_messages);
        metric("server_messages_total", "counter", stats.server_messages);
        metric("client_bytes_total", "counter", stats.client_bytes);
        metric("server_bytes_total", "counter", stats.server_bytes);
        {
            let state = self.lock();
            metric("route_revision", "gauge", state.config.revision);
            if let Some(policy) = &state.rollout {
                metric(
                    "rollout_candidate_bps",
                    "gauge",
                    policy.candidate_bps.into(),
                );
            }
        }

        let backends: Vec<_> = self
            .backend_stats(None)
            .into_iter()
            .map(|b| {
                let label = b
                    .name
                    .replace('\\', "\\\\")
                    .replace('"', "\\\"")
                    .replace('\n', "\\n");
                (
                    label,
                    [
                        b.capacity as u64,
                        b.occupied as u64,
                        b.eligible.into(),
                        (b.circuit == CircuitState::Open).into(),
                        matches!(b.circuit, CircuitState::HalfOpen | CircuitState::Probing).into(),
                        b.attach_failures,
                        b.circuit_trips,
                        b.admitted_sessions,
                    ],
                )
            })
            .collect();
        let fields = [
            "capacity",
            "occupied",
            "eligible",
            "circuit_open",
            "circuit_half_open",
            "attach_failures_total",
            "circuit_trips_total",
            "admitted_sessions_total",
        ];
        for (index, field) in fields.iter().enumerate() {
            let kind = if field.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            writeln!(text, "# TYPE liltwire_gateway_backend_{field} {kind}").unwrap();
            for (label, values) in &backends {
                writeln!(
                    text,
                    "liltwire_gateway_backend_{field}{{backend=\"{label}\"}} {}",
                    values[index]
                )
                .unwrap();
            }
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stale_attachments_cannot_reset_or_reopen_a_newer_circuit() {
        let config = Discovery {
            healthy: BTreeSet::new(),
            cooldown_ms: 5000,
            failure_threshold: 2,
        };
        let mut circuit = Circuit::default();
        let error = io::Error::from(ErrorKind::TimedOut);
        circuit.observe(1, Some(&error), &config);
        assert!(circuit.available(Instant::now()));
        circuit.observe(2, Some(&error), &config);
        circuit.observe(3, None, &config);
        assert!(!circuit.available(Instant::now()));
        tokio::time::advance(config.cooldown()).await;
        circuit.last_probe = 5;
        circuit.probing = true;
        circuit.observe(5, None, &config);
        circuit.observe(4, Some(&error), &config);
        assert_eq!(circuit.consecutive, 0);
        assert!(circuit.available(Instant::now()));
    }
}
