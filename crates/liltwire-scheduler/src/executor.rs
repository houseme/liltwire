use super::*;
use tokio::time::{sleep, timeout};

impl Engine {
    pub(super) async fn execute(
        &self,
        run: TaskRun,
        job: &dyn Job,
        stop: CancellationToken,
    ) -> io::Result<TaskRun> {
        let work = timeout(self.policy.timeout, job.prepare(&run));
        tokio::pin!(work);
        let result = loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => break JobOutcome::Cancelled,
                result = &mut work => break match result {
                    Ok(Ok(value)) if value.len() <= 32768 => JobOutcome::Succeeded(value),
                    _ if run.attempt < self.policy.max_attempts => JobOutcome::Retry,
                    _ => JobOutcome::Failed,
                },
                _ = sleep(Duration::from_secs((self.policy.lease_seconds / 3).into())) => {
                    self.save(&run, JobOutcome::Running).await?;
                }
            }
        };
        self.save(&run, result).await
    }

    /// Drive a single task after a persisted lower bound. Re-read rules while
    /// waiting for a new window. Pin a started window across all retries.
    ///
    /// The lower bound is exclusive and expressed in Unix seconds. The host
    /// persists its recovery position separately. Cancellation can leave a
    /// committed result awaiting delivery, so reconcile before advancing it.
    pub async fn run_until(
        &self,
        id: &str,
        mut after: i64,
        job: &dyn Job,
        stop: CancellationToken,
    ) -> io::Result<()> {
        let mut active = None;
        loop {
            if stop.is_cancelled() {
                return Ok(());
            }
            let now = (self.clock)();
            let wait = if let Some(window) = active {
                match self.trigger(id, window, job, stop.clone()).await {
                    Ok(done) if done.terminal() => {
                        after = window;
                        active = None;
                        // Memory-backed reads and an immediately ready job may
                        // never suspend. Share the runtime during catch-up.
                        tokio::task::consume_budget().await;
                        continue;
                    }
                    Ok(done) => done.until.saturating_sub((self.clock)()),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => 1,
                    Err(e) if e.kind() == ErrorKind::Interrupted && stop.is_cancelled() => {
                        return Ok(());
                    }
                    Err(e) => return Err(e),
                }
            } else {
                let task = self.definition(id).await?;
                if task.enabled {
                    let window = Cron::parse(&task.cron, &task.timezone)?.next_after(after)?;
                    if window <= now {
                        active = Some(window);
                        continue;
                    }
                    window.saturating_sub(now)
                } else {
                    after = after.max(now);
                    1
                }
            };
            tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                _ = sleep(Duration::from_secs(wait.clamp(1, 30) as u64)) => {}
            }
        }
    }
}
