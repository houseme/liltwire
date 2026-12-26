//! Bounded, cancellable scans over durable work. Cursors are scheduling
//! hints only. Every restart begins at zero and reuses original business IDs.
use std::{
    future::Future,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout};
pub use tokio_util::sync::CancellationToken;
#[cfg(feature = "commerce")]
mod resident;
#[cfg(feature = "commerce")]
pub use resident::{
    ResidentAlert, ResidentLimits, ResidentManager, ResidentMonitor, ResidentNotice, ResidentTask,
};

/// One serial page per interval per task. The first page runs immediately.
#[derive(Debug, Clone, Copy)]
pub struct SweepPolicy {
    /// Minimum pause after each page. No catch-up bursts after slow I/O.
    pub interval: Duration,
    /// Maximum IDs per page, from one through 64.
    pub page_size: usize,
    /// Separate budget for the page lookup and each individual operation.
    pub timeout: Duration,
    /// Maximum exponential delay on consecutive failed pages. Explicit
    /// provider Retry-After delays can exceed this value.
    pub max_backoff: Duration,
}

impl Default for SweepPolicy {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(5),
            page_size: 16,
            timeout: Duration::from_secs(30),
            max_backoff: Duration::from_secs(60),
        }
    }
}

/// One completed page. Treat the IDs as private operational data.
/// Never use individual account or order numbers as metric labels.
#[derive(Debug, Default)]
pub struct SweepReport {
    /// Successful operations, including work already completed by a peer.
    pub completed: usize,
    /// Provider has yet to confirm the payment.
    pub deferred: usize,
    /// Failed IDs and sanitized reasons. A timeout can leave an effect committed.
    pub failures: Vec<(u64, ErrorKind)>,
    /// The index could not be read. The cursor is unchanged.
    pub scan_error: Option<ErrorKind>,
    /// The next page starts at the beginning of the index.
    pub wrapped: bool,
    /// Actual delay before the next page, including provider backoff.
    pub retry_in: Duration,
}

pub(crate) enum Outcome {
    Complete,
    #[cfg(feature = "commerce")]
    Deferred,
    #[cfg(feature = "commerce")]
    Throttled(Duration),
}

impl SweepPolicy {
    fn validate(self) -> io::Result<()> {
        if !(1..=64).contains(&self.page_size)
            || self.interval < Duration::from_millis(1)
            || self.timeout.is_zero()
            || self.max_backoff < self.interval
            || [self.timeout, self.max_backoff]
                .iter()
                .any(|d| Instant::now().checked_add(*d).is_none())
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    pub(crate) async fn run<L, I>(
        self,
        stop: &CancellationToken,
        mut list: impl FnMut(u64, usize) -> L,
        mut item: impl FnMut(u64) -> I,
        mut report: impl FnMut(SweepReport),
    ) -> io::Result<()>
    where
        L: Future<Output = io::Result<Vec<u64>>>,
        I: Future<Output = io::Result<Outcome>>,
    {
        self.validate()?;
        let mut after = 0;
        let mut backoff = self.interval;
        let worker = async move {
            loop {
                let mut page = SweepReport::default();
                let scan = timeout(self.timeout, list(after, self.page_size))
                    .await
                    .map_err(io::Error::from)
                    .and_then(|r| r);
                match scan {
                    Err(error) => page.scan_error = Some(error.kind()),
                    Ok(ids) => {
                        let end = ids.len() < self.page_size;
                        let mut processed = 0;
                        for &id in &ids {
                            if stop.is_cancelled() {
                                return Ok(());
                            }
                            // Advance on a failed item too. It stays in durable
                            // storage for the next sweep without starving later IDs.
                            after = id;
                            processed += 1;
                            match timeout(self.timeout, item(id))
                                .await
                                .map_err(io::Error::from)
                                .and_then(|r| r)
                            {
                                Ok(Outcome::Complete) => page.completed += 1,
                                #[cfg(feature = "commerce")]
                                Ok(Outcome::Deferred) => page.deferred += 1,
                                #[cfg(feature = "commerce")]
                                Ok(Outcome::Throttled(delay)) => {
                                    page.failures.push((id, ErrorKind::WouldBlock));
                                    page.retry_in = delay;
                                    break;
                                }
                                Err(error) => page.failures.push((id, error.kind())),
                            }
                        }
                        if end && processed == ids.len() {
                            after = 0;
                            page.wrapped = true;
                        }
                    }
                }
                if page.scan_error.is_some() || !page.failures.is_empty() {
                    backoff = backoff.saturating_mul(2).min(self.max_backoff);
                } else {
                    backoff = self.interval;
                }
                page.retry_in = page.retry_in.max(backoff);
                let next = Instant::now()
                    .checked_add(page.retry_in)
                    .ok_or(ErrorKind::InvalidData)?;
                report(page);
                sleep_until(next).await;
            }
        };
        tokio::select! {
            biased;
            ()=stop.cancelled()=>Ok(()),
            result=worker=>result,
        }
    }
}
