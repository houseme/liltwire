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
    time::Duration,
};
use tokio::{sync::OwnedSemaphorePermit, time::Instant};

/// Explicitly supply healthy backend names. An empty set pauses new admissions.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Discovery {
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

    fn available(&self, name: &str, now: Instant) -> bool {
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

    pub(super) fn admit(
        &mut self,
        id: u64,
        placement: Option<crate::Placement<'_>>,
    ) -> io::Result<(String, OwnedSemaphorePermit)> {
        if placement.is_some_and(|p| p.revision != self.config.revision) {
            return Err(invalid("stale placement revision"));
        }
        let Some(pool) = &self.pool else {
            let name = placement.map_or(self.config.target.as_str(), |p| p.backend);
            return Ok((name.to_owned(), self.reserve(name)?));
        };
        let now = Instant::now();
        // Compare occupied / capacity exactly. Include outstanding migration
        // reservations. Rotate ties, including when all instances are idle.
        let name = pool
            .policy
            .healthy
            .iter()
            .filter(|name| {
                placement.is_none_or(|p| p.backend == name.as_str())
                    && !self.sealed.contains_key(*name)
                    && !self.uncertain.contains(*name)
                    && pool.available(name, now)
            })
            .filter_map(|name| {
                let free = self.slots[name].available_permits();
                let total = self.config.backends[name].capacity;
                (free != 0).then_some((name, free as u128, total as u128))
            })
            .max_by(|(a, af, ac), (b, bf, bc)| {
                (af * bc)
                    .cmp(&(bf * ac))
                    .then_with(|| (*a > &pool.last).cmp(&(*b > &pool.last)))
                    .then_with(|| b.cmp(a))
            })
            .map(|(name, _, _)| name.clone())
            .ok_or_else(|| busy("no available healthy backend"))?;
        let slot = self.reserve(&name)?;
        let pool = self.pool.as_mut().expect("discovery is enabled");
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
    pub fn reload_discovery(&self, config: Config, discovery: Discovery) -> io::Result<()> {
        discovery.validate(&config)?;
        self.install(config, Some(discovery))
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

        let state = self.lock();
        let now = Instant::now();
        let mut backends: Vec<_> = state
            .config
            .backends
            .iter()
            .map(|(name, b)| {
                let free = state.slots[name].available_permits();
                let eligible = !state.admissions_closed
                    && state.sessions.len() < self.0.limits.max_sessions
                    && !state.sealed.contains_key(name)
                    && !state.uncertain.contains(name)
                    && free > 0
                    && state
                        .pool
                        .as_ref()
                        .map_or(name == &state.config.target, |p| {
                            p.policy.healthy.contains(name) && p.available(name, now)
                        });
                let breaker = state.pool.as_ref().and_then(|p| p.circuits.get(name));
                let open = breaker.is_some_and(|c| c.retry_at.is_some_and(|at| at > now));
                let half_open = !open && breaker.is_some_and(|c| c.retry_at.is_some());
                (
                    name.clone(),
                    [
                        b.capacity as u64,
                        (b.capacity - free) as u64,
                        eligible.into(),
                        open.into(),
                        half_open.into(),
                        breaker.map_or(0, |c| c.failures),
                        breaker.map_or(0, |c| c.trips),
                    ],
                )
            })
            .collect();
        drop(state);
        for (label, _) in &mut backends {
            *label = label
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
        }
        let fields = [
            "capacity",
            "occupied",
            "eligible",
            "circuit_open",
            "circuit_half_open",
            "attach_failures_total",
            "circuit_trips_total",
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
