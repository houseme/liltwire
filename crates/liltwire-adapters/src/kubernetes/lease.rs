//! Coordinate a single leader with a Kubernetes Lease. Task cancellation and external write
//! fencing remain separate responsibilities.

use super::{KubernetesClient, decode, dns_label, transport};
use crate::{discovery::WorldTarget, valid_name};
use jiff::Timestamp;
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, sleep, sleep_until, timeout_at},
};
use tokio_util::sync::CancellationToken;

const GROUP: &str = "coordination.k8s.io";
const ASSIGNMENTS: &str = "liltwire.dev/assignments";

/// A dedicated Lease name and unique process identity.
#[derive(Debug, Clone)]
pub struct LeaderElectionConfig {
    name: String,
    identity: String,
    /// Whole seconds in 1..=3600. Never delete or recreate a live Lease.
    pub lease_seconds: u32,
    /// At most a third of the Lease duration.
    pub renew_interval: Duration,
}

impl LeaderElectionConfig {
    /// Defaults to renewing every five seconds with a 15 second lease.
    pub fn new(name: &str, identity: &str) -> Self {
        Self {
            name: name.into(),
            identity: identity.into(),
            lease_seconds: 15,
            renew_interval: Duration::from_secs(5),
        }
    }

    fn validate(&self) -> io::Result<()> {
        if !dns_label(&self.name)
            || !valid_name(&self.identity)
            || !(1..=3600).contains(&self.lease_seconds)
            || self.renew_interval < Duration::from_millis(100)
            || self.renew_interval > Duration::from_secs(self.lease_seconds.into()) / 3
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    resource_version: String,
    #[serde(default)]
    annotations: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Lease {
    metadata: Metadata,
    spec: Spec,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Spec {
    holder_identity: String,
    lease_duration_seconds: u32,
    lease_transitions: i32,
    renew_time: String,
}

impl Lease {
    fn plan(&self) -> io::Result<Option<Plan>> {
        let Some(data) = self.metadata.annotations.get(ASSIGNMENTS) else {
            return Ok(None);
        };
        let plan: Plan = serde_json::from_str(data).map_err(|_| ErrorKind::InvalidData)?;
        if plan.epoch == 0
            || plan.owners.len() > 1024
            || plan.owners.iter().any(|world| !valid_name(world))
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(Some(plan))
    }
}

impl KubernetesClient {
    async fn lease(&self, name: &str) -> io::Result<Option<Lease>> {
        let response = self
            .request(Method::GET, GROUP, &format!("leases/{name}"), &[])
            .await?
            .send()
            .await
            .map_err(transport)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let lease: Lease = decode(response).await?;
        if lease.metadata.resource_version.is_empty()
            || !valid_name(&lease.spec.holder_identity)
            || !(1..=3600).contains(&lease.spec.lease_duration_seconds)
            || lease.spec.lease_transitions < 1
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(Some(lease))
    }
}

// Ownership and leadership change with the same resourceVersion. A stale
// coordinator cannot overwrite assignments after losing the Lease.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Plan {
    epoch: u64,
    owners: Vec<String>,
}

struct Term {
    version: Option<String>,
    transitions: i32,
    plan: Option<Plan>,
    deadline: Instant,
}

struct Election {
    client: KubernetesClient,
    config: LeaderElectionConfig,
    coordinator: Option<(OwnershipCoordinator, watch::Receiver<Vec<WorldTarget>>)>,
}

impl Election {
    async fn acquire(&self) -> io::Result<Term> {
        let mut observed = None;
        loop {
            let old = self.client.lease(&self.config.name).await?;
            if let Some(old) = &old {
                let version = &old.metadata.resource_version;
                // Measure inactivity with our monotonic clock, independent
                // of other machines' wall clocks, even for a reused identity.
                let (seen, since) =
                    observed.get_or_insert_with(|| (version.clone(), Instant::now()));
                if seen != version {
                    *seen = version.clone();
                    *since = Instant::now();
                }
                if since.elapsed() < Duration::from_secs(old.spec.lease_duration_seconds.into()) {
                    sleep(self.config.renew_interval).await;
                    continue;
                }
            }
            let plan = old.as_ref().map(Lease::plan).transpose()?.flatten();
            if old.is_some() && plan.is_some() != self.coordinator.is_some() {
                return Err(io::Error::other("incompatible Kubernetes Lease purpose"));
            }
            let mut term = Term {
                transitions: old
                    .as_ref()
                    .map_or(0, |l| l.spec.lease_transitions)
                    .checked_add(1)
                    .ok_or(ErrorKind::InvalidData)?,
                version: old.map(|l| l.metadata.resource_version),
                plan,
                deadline: Instant::now(),
            };
            match self.write(&mut term, true).await {
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    sleep(self.config.renew_interval).await;
                }
                Err(error) => return Err(error),
                Ok(()) => return Ok(term),
            }
        }
    }

    async fn write(&self, term: &mut Term, takeover: bool) -> io::Result<()> {
        let config = &self.config;
        let mut metadata = json!({"name":config.name});
        let request = match &term.version {
            None => {
                self.client
                    .request(Method::POST, GROUP, "leases", &[])
                    .await?
            }
            Some(version) => {
                metadata["resourceVersion"] = version.clone().into();
                self.client
                    .request(Method::PUT, GROUP, &format!("leases/{}", config.name), &[])
                    .await?
            }
        };
        if let Some((coordinator, worlds)) = &self.coordinator {
            if worlds.has_changed().is_err() {
                return Err(ErrorKind::BrokenPipe.into());
            }
            let owners = coordinator.assign(&worlds.borrow())?;
            let plan = term.plan.get_or_insert_with(|| Plan {
                epoch: 0,
                owners: Vec::new(),
            });
            if takeover || owners != plan.owners {
                plan.epoch = plan.epoch.checked_add(1).ok_or(ErrorKind::InvalidData)?;
                plan.owners = owners;
            }
            metadata["annotations"] = json!({(ASSIGNMENTS):serde_json::to_string(plan)?});
        }
        let deadline = Instant::now() + Duration::from_secs(config.lease_seconds.into())
            - config.renew_interval;
        let body = json!({
            "apiVersion":"coordination.k8s.io/v1", "kind":"Lease","metadata":metadata,
            "spec":{
                "holderIdentity":config.identity,
                "leaseDurationSeconds":config.lease_seconds,
                "leaseTransitions":term.transitions,
                "renewTime":format!("{:.6}",Timestamp::now())
            }
        });
        let response = request.json(&body).send().await.map_err(transport)?;
        if response.status() == StatusCode::CONFLICT {
            return Err(ErrorKind::WouldBlock.into());
        }
        // Fail closed if admission changed the lease or stripped its assignment.
        let written: Lease = decode(response).await?;
        if written.metadata.resource_version.is_empty()
            || written.spec.holder_identity != config.identity
            || written.spec.lease_duration_seconds != config.lease_seconds
            || written.spec.lease_transitions != term.transitions
            || written.plan()? != term.plan
        {
            return Err(ErrorKind::InvalidData.into());
        }
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        term.version = Some(written.metadata.resource_version);
        term.deadline = deadline;
        Ok(())
    }

    async fn renew(&self, term: &mut Term) -> io::Result<()> {
        loop {
            let deadline = term.deadline;
            tokio::select! {
                biased;
                ()=sleep_until(deadline)=>return Err(ErrorKind::TimedOut.into()),
                result=async {
                    sleep(self.config.renew_interval).await;
                    self.write(term,false).await
                }=>result?,
            }
        }
    }
}

/// Wait for leadership and run one task until completion, shutdown or lost renewal.
/// A conflict or failed renewal cancels the task's token and returns an error.
/// The task must stop promptly, fence external writes and never detach work.
/// The Lease is left to expire. The host may restart this future after failure.
pub async fn run_leader_elected<F: Future<Output = io::Result<()>>>(
    client: KubernetesClient,
    config: LeaderElectionConfig,
    shutdown: CancellationToken,
    task: impl FnOnce(CancellationToken) -> F,
) -> io::Result<()> {
    config.validate()?;
    let election = Election {
        client,
        config,
        coordinator: None,
    };
    let mut term = tokio::select! {
        biased;
        ()=shutdown.cancelled()=>return Ok(()),
        term=election.acquire()=>term?,
    };
    let token = shutdown.child_token();
    let _guard = token.clone().drop_guard();
    let task = task(token.clone());
    tokio::pin!(task);
    let result = tokio::select! {
        biased;
        ()=shutdown.cancelled()=>Ok(()),
        result=election.renew(&mut term)=>result,
        result=&mut task=>return result,
    };
    token.cancel();
    let cleanup = timeout_at(
        term.deadline
            .min(Instant::now() + election.config.renew_interval),
        task,
    )
    .await?;
    result.and(cleanup)
}

/// Publish a deterministic partition table in the leader Lease. Keep the
/// partition count fixed and limit it to 1024 to bound the annotation size.
#[derive(Debug, Clone)]
pub struct OwnershipCoordinator {
    partitions: usize,
}

impl OwnershipCoordinator {
    /// Reject zero partitions or an oversized assignment table.
    pub fn new(partitions: usize) -> io::Result<Self> {
        if !(1..=1024).contains(&partitions) {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self { partitions })
    }

    fn assign(&self, worlds: &[WorldTarget]) -> io::Result<Vec<String>> {
        if worlds.len() > 64 || worlds.iter().any(|w| w.validate().is_err()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut ids: Vec<_> = worlds.iter().map(|w| &w.world_id).collect();
        ids.sort_unstable();
        if ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(ids
            .into_iter()
            .cycle()
            .take(self.partitions)
            .cloned()
            .collect())
    }

    /// Wait for election, then sample the latest Worlds at each renewal.
    /// A closed input fails the task. An empty set withdraws all assignments.
    pub async fn run(
        self,
        client: KubernetesClient,
        config: LeaderElectionConfig,
        worlds: watch::Receiver<Vec<WorldTarget>>,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        config.validate()?;
        let election = Election {
            client,
            config,
            coordinator: Some((self, worlds)),
        };
        tokio::select! {
            biased;
            ()=shutdown.cancelled()=>Ok(()),
            result=async { election.renew(&mut election.acquire().await?).await }=>result,
        }
    }
}

/// Read-only assignment access. Keep clocks synchronized for expiry checks.
#[derive(Debug, Clone)]
pub struct OwnershipObserver {
    client: KubernetesClient,
    name: String,
}

impl OwnershipObserver {
    /// Select the coordinator's dedicated Lease.
    pub fn new(client: KubernetesClient, name: &str) -> io::Result<Self> {
        if !dns_label(name) {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            client,
            name: name.into(),
        })
    }

    /// Fetch the current assignment. Missing or expired state fails closed.
    pub async fn read(&self) -> io::Result<Assignments> {
        let lease = self
            .client
            .lease(&self.name)
            .await?
            .ok_or(ErrorKind::NotFound)?;
        let plan = lease.plan()?.ok_or(ErrorKind::InvalidData)?;
        let renewed: Timestamp = lease
            .spec
            .renew_time
            .parse()
            .map_err(|_| ErrorKind::InvalidData)?;
        let expires = renewed
            .checked_add(Duration::from_secs(
                lease.spec.lease_duration_seconds.into(),
            ))
            .map_err(|_| ErrorKind::InvalidData)?;
        if Timestamp::now() >= expires {
            return Err(ErrorKind::TimedOut.into());
        }
        Ok(Assignments {
            epoch: plan.epoch,
            owners: plan.owners,
            expires,
        })
    }
}

/// Point-in-time view. Recheck the epoch before processing a routed command.
/// Durable writers must independently reject superseded epochs.
#[derive(Debug, Clone)]
pub struct Assignments {
    /// Monotone while the dedicated Lease is retained.
    pub epoch: u64,
    owners: Vec<String>,
    expires: Timestamp,
}

impl Assignments {
    /// Return the assigned World for a zero-based partition while this view is live.
    pub fn owner(&self, partition: usize) -> io::Result<&str> {
        if Timestamp::now() >= self.expires {
            return Err(ErrorKind::TimedOut.into());
        }
        self.owners
            .get(partition)
            .map(String::as_str)
            .ok_or(ErrorKind::NotFound.into())
    }
}
