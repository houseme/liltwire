//! Renewable per-window jobs. Jobs prepare pure data. Only publish the
//! committed result, using the window key to make downstream writes idempotent.
mod cron;
mod executor;
mod lock;
pub mod offline;
use async_trait::async_trait;
pub use cron::Cron;
use liltwire_profile::Store;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, SystemTime},
};
use tokio_util::sync::CancellationToken;

/// Versioned schedule for future task windows.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskDefinition {
    /// Stable task key within the scheduler namespace.
    pub id: String,
    /// Minute, hour, day, month and weekday.
    pub cron: String,
    /// UTC or an available zoneinfo name.
    pub timezone: String,
    /// Allow new windows to be claimed.
    pub enabled: bool,
    /// Increasing revision pinned when a window is created.
    pub rule_version: u64,
}

/// Durable state of a single execution window.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum JobOutcome {
    /// Lease held while preparing a result.
    Running,
    /// Waiting for a retry deadline.
    Retry,
    /// Committed bytes eligible for downstream delivery.
    Succeeded(Vec<u8>),
    /// Terminal failure after the attempt budget.
    Failed,
    /// Cooperative cancellation, eligible for a new claim.
    Cancelled,
}

/// Lease, rules and result for a single task window.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskRun {
    /// Rules captured at the first claim.
    pub task: TaskDefinition,
    /// Scheduled instant in Unix seconds.
    pub window_id: i64,
    /// Increasing lease generation used to fence stale workers.
    pub epoch: u64,
    /// Attempt counter adjusted on cooperative cancellation.
    pub attempt: u32,
    /// Lease or retry deadline in Unix seconds.
    pub until: i64,
    /// Current execution state.
    pub outcome: JobOutcome,
}

impl TaskRun {
    /// Stable downstream idempotency key for this task and window.
    pub fn key(&self) -> String {
        run_key(&self.task.id, self.window_id)
    }
    /// True for success or exhausted retries.
    pub fn terminal(&self) -> bool {
        matches!(self.outcome, JobOutcome::Succeeded(_) | JobOutcome::Failed)
    }
}

/// Pure preparation step executed under a renewable lease.
#[async_trait]
pub trait Job: Send + Sync {
    /// Compute up to 32 KiB without external side effects. May be called
    /// again after timeout or lease loss. Honor the captured rule version.
    async fn prepare(&self, run: &TaskRun) -> io::Result<Vec<u8>>;
}

/// Persistence and execution interface for scheduled work.
#[async_trait]
pub trait Scheduler: Send + Sync {
    /// Publish new rules or accept an identical retry.
    async fn register_task(&self, task: TaskDefinition) -> io::Result<()>;
    /// Explicitly claim a nonfuture UTC window, independent of cron alignment.
    async fn trigger(
        &self,
        id: &str,
        window: i64,
        job: &dyn Job,
        stop: CancellationToken,
    ) -> io::Result<TaskRun>;
    /// Point lookup for up to 128 known windows, in caller-supplied order.
    async fn list_runs(&self, id: &str, windows: &[i64]) -> io::Result<Vec<TaskRun>>;
}

/// Bounds shared by all tasks of an engine.
#[derive(Clone, Copy)]
pub struct Policy {
    /// Claim lifetime in seconds, renewed during preparation.
    pub lease_seconds: u32,
    /// Maximum time for one preparation attempt.
    pub timeout: Duration,
    /// Attempt cap including the initial run.
    pub max_attempts: u32,
    /// Base retry delay in seconds before exponential backoff.
    pub retry_seconds: u32,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            lease_seconds: 30,
            timeout: Duration::from_secs(60),
            max_attempts: 5,
            retry_seconds: 1,
        }
    }
}

/// Scheduler backed by per-window compare-and-swap records.
#[derive(Clone)]
pub struct Engine {
    store: Store,
    policy: Policy,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    failures: Arc<AtomicU64>,
}

fn valid(id: &str) -> io::Result<()> {
    if !(1..=64).contains(&id.len())
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}
fn run_key(id: &str, window: i64) -> String {
    format!("sched:run:{id}:{window}")
}

impl Engine {
    /// Validate limits and use the system UTC clock.
    pub fn new(store: Store, policy: Policy) -> io::Result<Self> {
        Self::with_clock(store, policy, || {
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs() as i64)
        })
    }
    /// Supply a synchronized clock shared across replicas, in Unix seconds.
    pub fn with_clock(
        store: Store,
        policy: Policy,
        clock: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> io::Result<Self> {
        if !(3..=86400).contains(&policy.lease_seconds)
            || policy.timeout.is_zero()
            || policy.timeout > Duration::from_secs(86400)
            || !(1..=32).contains(&policy.max_attempts)
            || !(1..=3600).contains(&policy.retry_seconds)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            store,
            policy,
            clock: Arc::new(clock),
            failures: Default::default(),
        })
    }
    /// Terminal failures observed by this engine and its clones.
    pub fn failures(&self) -> u64 {
        self.failures.load(Relaxed)
    }

    /// Load the latest registered schedule by ID.
    pub async fn definition(&self, id: &str) -> io::Result<TaskDefinition> {
        valid(id)?;
        self.store
            .read::<Option<TaskDefinition>>(&format!("sched:def:{id}"))
            .await?
            .ok_or(ErrorKind::NotFound.into())
    }
}

#[async_trait]
impl Scheduler for Engine {
    async fn register_task(&self, task: TaskDefinition) -> io::Result<()> {
        valid(&task.id)?;
        if task.rule_version == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Cron::parse(&task.cron, &task.timezone)?.next_after((self.clock)())?;
        self.store
            .update(
                &format!("sched:def:{}", task.id),
                |old: &mut Option<TaskDefinition>| {
                    if let Some(prev) = old
                        && prev != &task
                        && prev.rule_version >= task.rule_version
                    {
                        return Err(ErrorKind::InvalidInput.into());
                    }
                    *old = Some(task.clone());
                    Ok(())
                },
            )
            .await
    }

    async fn trigger(
        &self,
        id: &str,
        window: i64,
        job: &dyn Job,
        stop: CancellationToken,
    ) -> io::Result<TaskRun> {
        let task = self.definition(id).await?;
        if window > (self.clock)() {
            return Err(ErrorKind::InvalidInput.into());
        }
        if stop.is_cancelled() {
            return Err(ErrorKind::Interrupted.into());
        }
        let run = self.claim(task, window).await?;
        if run.terminal() {
            return Ok(run);
        }
        self.execute(run, job, stop).await
    }
    async fn list_runs(&self, id: &str, windows: &[i64]) -> io::Result<Vec<TaskRun>> {
        valid(id)?;
        if windows.len() > 128 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut result = Vec::new();
        for w in windows {
            if let Some(run) = self.store.read::<Option<TaskRun>>(&run_key(id, *w)).await? {
                result.push(run)
            }
        }
        Ok(result)
    }
}
