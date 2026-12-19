use super::*;

impl Engine {
    pub(super) async fn claim(&self, task: TaskDefinition, window: i64) -> io::Result<TaskRun> {
        let key = run_key(&task.id, window);
        let (run, failed) = self
            .store
            .update(&key, |record: &mut Option<TaskRun>| {
                let now = (self.clock)();
                if record.is_none() && !task.enabled {
                    return Err(ErrorKind::PermissionDenied.into());
                }
                let run = record.get_or_insert_with(|| TaskRun {
                    task: task.clone(),
                    window_id: window,
                    epoch: 0,
                    attempt: 0,
                    until: now,
                    outcome: JobOutcome::Retry,
                });
                if run.terminal() {
                    return Ok((run.clone(), false));
                }
                if run.until > now {
                    return Err(ErrorKind::WouldBlock.into());
                }
                if run.attempt >= self.policy.max_attempts {
                    run.outcome = JobOutcome::Failed;
                    return Ok((run.clone(), true));
                }
                run.attempt += 1;
                run.epoch = run.epoch.checked_add(1).ok_or(ErrorKind::InvalidData)?;
                run.until = now
                    .checked_add(self.policy.lease_seconds.into())
                    .ok_or(ErrorKind::InvalidInput)?;
                run.outcome = JobOutcome::Running;
                Ok((run.clone(), false))
            })
            .await?;
        if failed {
            self.alert(&run)
        }
        Ok(run)
    }

    /// Check epoch, state and deadline in the CAS loop that writes the result.
    pub(super) async fn save(&self, run: &TaskRun, result: JobOutcome) -> io::Result<TaskRun> {
        let saved = self
            .store
            .update(&run.key(), |record: &mut Option<TaskRun>| {
                let current = record.as_mut().ok_or(ErrorKind::NotFound)?;
                let now = (self.clock)();
                if current.epoch != run.epoch
                    || current.outcome != JobOutcome::Running
                    || current.until <= now
                {
                    return Err(ErrorKind::PermissionDenied.into());
                }
                let delay = match result {
                    JobOutcome::Running => i64::from(self.policy.lease_seconds),
                    JobOutcome::Retry => {
                        i64::from(self.policy.retry_seconds)
                            * (1 << run.attempt.saturating_sub(1).min(10))
                    }
                    JobOutcome::Cancelled => {
                        current.attempt = current.attempt.saturating_sub(1);
                        0
                    }
                    _ => 0,
                };
                current.until = now.checked_add(delay).ok_or(ErrorKind::InvalidInput)?;
                current.outcome = result.clone();
                Ok(current.clone())
            })
            .await?;
        if saved.outcome == JobOutcome::Failed {
            self.alert(&saved)
        }
        Ok(saved)
    }

    fn alert(&self, run: &TaskRun) {
        self.failures.fetch_add(1, Relaxed);
        tracing::error!(task=%run.task.id,window=run.window_id,attempts=run.attempt,"scheduled task exhausted attempts");
    }
}
