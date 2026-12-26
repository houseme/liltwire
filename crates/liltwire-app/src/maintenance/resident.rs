//! Supervise payment and revocation work either independently or for the
//! lifetime of a validated coordinator term. Scrapes perform no network I/O.
use super::{CancellationToken, SweepPolicy, SweepReport};
#[cfg(feature = "postgres")]
use crate::cluster::{Coordinator, Owner, TakeoverController, TakeoverState};
use crate::{
    World,
    adapters::messaging::SessionControlTransport,
    capacity::notifications::publish_transition,
    commerce::{PaymentReconciler, PaymentTask},
    eventbus::{Event, Publisher},
    infrastructure::AccountFloors,
    profile::Store,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fmt::Write,
    io::{self, ErrorKind},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, sleep, timeout};

/// Stable, bounded task identities. Lookup slots follow the configured
/// channel order. Keep that order stable for each alert stream.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum ResidentTask {
    /// Index into the trusted order-total allowlist, from 0 to 15.
    Lookup(u8),
    /// Pending fulfillment.
    Delivery,
    /// Terminal ledger verification.
    Audit,
    /// Durable revocation retries.
    Revocations,
}

impl ResidentTask {
    fn label(self) -> String {
        match self {
            Self::Lookup(i) => format!("lookup_{i}"),
            Self::Delivery => "delivery".into(),
            Self::Audit => "audit".into(),
            Self::Revocations => "revocations".into(),
        }
    }
}

/// Alert policy independent of the cadence of the individual workers.
#[derive(Debug, Clone, Copy)]
pub struct ResidentLimits {
    /// Initial page budget and tolerance after the next scheduled poll.
    pub stale_after: Duration,
    /// Consecutive failing sweeps or unsuccessful index reads.
    pub failures: u32,
}

impl Default for ResidentLimits {
    fn default() -> Self {
        Self {
            stale_after: Duration::from_secs(60),
            failures: 3,
        }
    }
}

/// Low-cardinality conditions for operators. A normal standby is not ready
/// for traffic, but does not produce a failure notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResidentAlert {
    /// Supervisor exited or was aborted.
    Stopped,
    /// Election or renewal failure.
    Authority,
    /// A worker missed its first reporting deadline.
    Missing(ResidentTask),
    /// A worker exceeded its advertised retry delay plus tolerance.
    Stale(ResidentTask),
    /// Failed sweeps reached the configured threshold.
    Failures(ResidentTask),
    /// An imported statement still has unresolved differences.
    Statement,
}

/// The complete active set. An empty set closes a previously published alert.
#[derive(Default, PartialEq, Serialize, Deserialize)]
pub struct ResidentNotice {
    /// No raw merchant, account, channel, gateway or transaction identifiers.
    pub active: Vec<ResidentAlert>,
}
impl Event for ResidentNotice {
    const TOPIC: &'static str = "resident.alerts";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Sample {
    indexed: bool,
    pages: u64,
    completed: u64,
    deferred: u64,
    errors: u64,
    streak: u32,
    failed_sweep: bool,
    last: Option<Instant>,
    success: Option<Instant>,
    retry: Duration,
}

impl Sample {
    fn record(&mut self, page: &SweepReport) {
        let now = Instant::now();
        self.last = Some(now);
        self.indexed |= page.scan_error.is_none();
        self.retry = page.retry_in;
        self.pages = self.pages.saturating_add(1);
        self.completed = self.completed.saturating_add(page.completed as u64);
        self.deferred = self.deferred.saturating_add(page.deferred as u64);
        let errors = page.failures.len() as u64 + u64::from(page.scan_error.is_some());
        self.errors = self.errors.saturating_add(errors);
        if errors > 0 {
            if !self.failed_sweep || page.scan_error.is_some() {
                self.streak = self.streak.saturating_add(1);
            }
            // An index read failure leaves the cursor unchanged. The retry
            // belongs to the same sweep, so it can still finish cleanly.
            self.failed_sweep |= page.scan_error.is_none();
        }
        // A successful empty page at the cursor boundary must not mask
        // a failed earlier item in the same sweep.
        if page.wrapped {
            if !self.failed_sweep {
                self.streak = 0;
                self.success = Some(now);
            }
            self.failed_sweep = false;
        }
    }
}

#[derive(Default)]
struct State {
    started: Option<Instant>,
    stopped: bool,
    samples: BTreeMap<ResidentTask, Sample>,
    #[cfg(feature = "postgres")]
    election: Option<tokio::sync::watch::Receiver<TakeoverState>>,
    #[cfg(feature = "statements")]
    differences: BTreeMap<[u8; 32], usize>,
    publication_errors: u64,
}

impl State {
    fn alerts(&self, limits: ResidentLimits) -> Vec<ResidentAlert> {
        let mut active = Vec::new();
        if self.stopped {
            active.push(ResidentAlert::Stopped);
        }
        #[cfg(feature = "postgres")]
        if !self.stopped
            && let Some(view) = &self.election
            && let TakeoverState::Standby {
                last_error: Some(error),
            } = *view.borrow()
            && error != ErrorKind::WouldBlock
        {
            active.push(ResidentAlert::Authority);
        }
        if let Some(started) = self.started {
            for (&task, s) in &self.samples {
                match s.last {
                    None if started.elapsed() >= limits.stale_after => {
                        active.push(ResidentAlert::Missing(task))
                    }
                    Some(last) if last.elapsed() >= s.retry.saturating_add(limits.stale_after) => {
                        active.push(ResidentAlert::Stale(task))
                    }
                    _ => {}
                }
                if s.streak >= limits.failures {
                    active.push(ResidentAlert::Failures(task));
                }
            }
        }
        #[cfg(feature = "statements")]
        if !self.differences.is_empty() {
            active.push(ResidentAlert::Statement);
        }
        active
    }
    fn ready(&self, active: &[ResidentAlert]) -> bool {
        #[cfg(feature = "postgres")]
        if self
            .election
            .as_ref()
            .is_some_and(|v| !matches!(*v.borrow(), TakeoverState::Serving { .. }))
        {
            return false;
        }
        self.started.is_some()
            && !self.stopped
            && active.is_empty()
            && self.samples.values().all(|s| s.indexed)
    }
}

/// Share this handle with the local metrics listener and a stable alert producer.
#[derive(Clone)]
pub struct ResidentMonitor {
    limits: ResidentLimits,
    state: Arc<Mutex<State>>,
}

impl ResidentMonitor {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// True after every task has read its index and there are no active alerts.
    /// Never use this local observation as authorization for a write.
    pub fn ready(&self) -> bool {
        let state = self.lock();
        state.ready(&state.alerts(self.limits))
    }
    /// Evaluate time-based conditions even when workers stop reporting.
    pub fn alerts(&self) -> Vec<ResidentAlert> {
        self.lock().alerts(self.limits)
    }

    /// Keep the most recent difference count per file in process memory.
    /// Only a clean recheck of the same file and expected index clears it. Replay
    /// unresolved files after restart from the host's restricted archive.
    ///
    /// # Errors
    /// At most 256 distinct unresolved files can be tracked per manager.
    #[cfg(feature = "statements")]
    pub fn record_statement(
        &self,
        report: &crate::commerce::statement::StatementReport,
    ) -> io::Result<()> {
        let mut state = self.lock();
        if report.issues.is_empty() {
            state.differences.remove(&report.comparison);
        } else {
            if state.differences.len() >= 256 && !state.differences.contains_key(&report.comparison)
            {
                return Err(ErrorKind::StorageFull.into());
            }
            state
                .differences
                .insert(report.comparison, report.issues.len());
        }
        Ok(())
    }

    /// Append bounded Prometheus metrics. Ages of -1 indicate no report yet.
    pub fn append_metrics(&self, out: &mut String) {
        let state = self.lock();
        let active = state.alerts(self.limits);
        let _ = writeln!(
            out,
            "liltwire_resident_ready {}",
            u8::from(state.ready(&active))
        );
        let _ = writeln!(
            out,
            "liltwire_resident_running {}",
            u8::from(state.started.is_some())
        );
        let _ = writeln!(out, "liltwire_resident_alerts {}", active.len());
        let _ = writeln!(
            out,
            "liltwire_resident_publish_errors_total {}",
            state.publication_errors
        );
        #[cfg(feature = "postgres")]
        if let Some(view) = &state.election {
            let term = match *view.borrow() {
                TakeoverState::Serving { term, .. } => term,
                _ => 0,
            };
            let _ = writeln!(out, "liltwire_resident_serving_term {term}");
        }
        #[cfg(feature = "statements")]
        let _ = writeln!(
            out,
            "liltwire_resident_statement_differences {}",
            state.differences.values().sum::<usize>()
        );
        for (&task, s) in &state.samples {
            let label = task.label();
            for (name, value) in [
                ("pages_total", s.pages),
                ("completed_total", s.completed),
                ("deferred_total", s.deferred),
                ("failures_total", s.errors),
                ("failure_streak", u64::from(s.streak)),
                (
                    "missing",
                    u64::from(active.contains(&ResidentAlert::Missing(task))),
                ),
                (
                    "stale",
                    u64::from(active.contains(&ResidentAlert::Stale(task))),
                ),
                (
                    "failing",
                    u64::from(active.contains(&ResidentAlert::Failures(task))),
                ),
            ] {
                let _ = writeln!(out, "liltwire_resident_{name}{{task=\"{label}\"}} {value}");
            }
            for (name, at) in [("page", s.last), ("success", s.success)] {
                let age = at.map_or(-1.0, |i| i.elapsed().as_secs_f64());
                let _ = writeln!(
                    out,
                    "liltwire_resident_{name}_age_seconds{{task=\"{label}\"}} {age}"
                );
            }
        }
    }

    /// Publish changed conditions and recovery using durable sequence numbers.
    /// Use a dedicated store key and one producer per monitored instance.
    pub async fn publish_alerts(
        &self,
        store: &Store,
        bus: &dyn Publisher,
        producer: &str,
        at: i64,
    ) -> io::Result<usize> {
        publish_transition(store, bus, producer, at, "resident", || ResidentNotice {
            active: self.alerts(),
        })
        .await
    }

    /// Poll independently of worker progress, retrying interrupted publications
    /// with the original UUID. Use a separate token when draining final alerts.
    pub async fn run_alerts(
        &self,
        store: &Store,
        bus: &dyn Publisher,
        producer: &str,
        interval: Duration,
        stop: CancellationToken,
    ) -> io::Result<()> {
        if interval < Duration::from_millis(1) || Instant::now().checked_add(interval).is_none() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let worker = async {
            loop {
                let at = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(io::Error::other)?
                    .as_secs();
                match timeout(
                    crate::DEADLINE,
                    self.publish_alerts(store, bus, producer, at as i64),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(e))
                        if matches!(e.kind(), ErrorKind::InvalidInput | ErrorKind::InvalidData) =>
                    {
                        return Err(e);
                    }
                    _ => {
                        let mut s = self.lock();
                        s.publication_errors = s.publication_errors.saturating_add(1);
                    }
                }
                sleep(interval).await;
            }
        };
        tokio::select! {biased;()=stop.cancelled()=>Ok(()),result=worker=>result}
    }
}

/// One merchant and revocation scope. Dropping the supervisor withdraws
/// readiness and drops all worker futures, including an in-flight lookup.
pub struct ResidentManager<'a> {
    payments: PaymentReconciler<'a>,
    floors: &'a AccountFloors,
    worlds: &'a [World],
    control: &'a dyn SessionControlTransport,
    policy: SweepPolicy,
    monitor: ResidentMonitor,
}

impl Drop for ResidentManager<'_> {
    fn drop(&mut self) {
        let mut state = self.monitor.lock();
        state.started = None;
        state.stopped = true;
    }
}

impl<'a> ResidentManager<'a> {
    /// Bind trusted host adapters and initialize a bounded task roster.
    pub fn new(
        payments: PaymentReconciler<'a>,
        floors: &'a AccountFloors,
        worlds: &'a [World],
        control: &'a dyn SessionControlTransport,
        policy: SweepPolicy,
        limits: ResidentLimits,
    ) -> io::Result<Self> {
        policy.validate()?;
        payments.validate()?;
        if limits.failures == 0 || limits.stale_after.is_zero() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut state = State::default();
        for task in [
            ResidentTask::Delivery,
            ResidentTask::Audit,
            ResidentTask::Revocations,
        ] {
            state.samples.insert(task, Sample::default());
        }
        for index in 0..payments.order_total_channels.len() {
            state
                .samples
                .insert(ResidentTask::Lookup(index as u8), Sample::default());
        }
        let monitor = ResidentMonitor {
            limits,
            state: Arc::new(Mutex::new(state)),
        };
        Ok(Self {
            payments,
            floors,
            worlds,
            control,
            policy,
            monitor,
        })
    }

    /// Obtain a shareable handle before starting this supervisor.
    pub fn monitor(&self) -> ResidentMonitor {
        self.monitor.clone()
    }

    /// Run all tasks immediately without an election. Keep the observer fast
    /// and send identifiers only to a restricted operations system.
    pub async fn run(
        self,
        stop: CancellationToken,
        observe: impl Fn(ResidentTask, SweepReport) + Sync,
    ) -> io::Result<()> {
        self.work(stop, &observe).await
    }

    async fn work(
        &self,
        stop: CancellationToken,
        observe: &(impl Fn(ResidentTask, SweepReport) + Sync),
    ) -> io::Result<()> {
        {
            let mut state = self.monitor.lock();
            state.started = Some(Instant::now());
            for s in state.samples.values_mut() {
                s.indexed = false;
                s.last = None;
                s.success = None;
                s.failed_sweep = false;
            }
        }
        struct Running<'a>(&'a ResidentMonitor);
        impl Drop for Running<'_> {
            fn drop(&mut self) {
                self.0.lock().started = None;
            }
        }
        let _running = Running(&self.monitor);
        let record = |task, page: SweepReport| {
            if let Some(s) = self.monitor.lock().samples.get_mut(&task) {
                s.record(&page);
            }
            observe(task, page);
        };
        let payments = self.payments.run(self.policy, stop.clone(), |task, page| {
            let id = match task {
                PaymentTask::Delivery => ResidentTask::Delivery,
                PaymentTask::Audit => ResidentTask::Audit,
                PaymentTask::Lookup(channel) => {
                    let index = self
                        .payments
                        .order_total_channels
                        .iter()
                        .position(|&name| name == channel)
                        .expect("validated channel");
                    ResidentTask::Lookup(index as u8)
                }
            };
            record(id, page);
        });
        let revocations = self.floors.run_revocation_retries(
            self.worlds,
            self.control,
            self.policy,
            stop,
            |page| record(ResidentTask::Revocations, page),
        );
        tokio::try_join!(payments, revocations)?;
        Ok(())
    }

    /// Run workers only during a verified PostgreSQL serving term. Restore
    /// assignments in the callback and return a future owning the host service.
    /// Term loss cancels the child token and retires all three services.
    #[cfg(feature = "postgres")]
    pub async fn run_with_controller<R, S>(
        self,
        controller: TakeoverController,
        stop: CancellationToken,
        mut restore: impl FnMut(Coordinator, Vec<Owner>, CancellationToken) -> R,
        observe: impl Fn(ResidentTask, SweepReport) + Sync,
    ) -> io::Result<()>
    where
        R: std::future::Future<Output = io::Result<S>>,
        S: std::future::Future<Output = io::Result<()>>,
    {
        self.monitor.lock().election = Some(controller.subscribe());
        controller
            .run(stop.clone(), |leader, owners| {
                let token = stop.child_token();
                let guard = token.clone().drop_guard();
                let recovery = restore(leader, owners, token.clone());
                let manager = &self;
                let observer = &observe;
                async move {
                    let service = recovery.await?;
                    Ok(async move {
                        let _guard = guard;
                        tokio::select! {
                            result=service=>result,
                            result=manager.work(token,observer)=>result,
                        }
                    })
                }
            })
            .await
    }
}
