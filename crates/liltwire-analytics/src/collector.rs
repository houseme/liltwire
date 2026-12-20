use super::*;
use crossbeam_channel::{Receiver, Sender};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

#[derive(Default)]
struct Counters {
    dropped: AtomicU64,
    accepted: AtomicU64,
    rejected: AtomicU64,
    failed_export: AtomicU64,
    exported: AtomicU64,
}
/// Cumulative counters, sampled independently during live collection.
#[derive(Debug, PartialEq, Eq)]
pub struct Stats {
    /// Valid events lost to a full or disconnected queue.
    pub dropped: u64,
    /// Events admitted to the queue.
    pub accepted: u64,
    /// Inputs rejected before queueing.
    pub rejected: u64,
    /// Events in failed batches, including possible partial writes.
    pub failed_export: u64,
    /// Events in successfully exported batches.
    pub exported: u64,
}
/// Cloneable, nonblocking producer for the simulation loop.
#[derive(Clone)]
pub struct Collector {
    salt: [u8; 32],
    sender: Sender<AnalyticsEvent>,
    counts: Arc<Counters>,
}
/// Blocking consumer owned by a dedicated export thread.
pub struct Worker {
    receiver: Receiver<AnalyticsEvent>,
    counts: Arc<Counters>,
}
/// Create a bounded queue with a server-only pseudonymization key.
pub fn channel(capacity: usize, salt: [u8; 32]) -> io::Result<(Collector, Worker)> {
    if !(1..=65536).contains(&capacity) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let (sender, receiver) = crossbeam_channel::bounded(capacity);
    let counts = Arc::new(Counters::default());
    Ok((
        Collector {
            salt,
            sender,
            counts: counts.clone(),
        },
        Worker { receiver, counts },
    ))
}
impl Collector {
    /// True on enqueue. A full or disconnected channel drops the record immediately.
    pub fn collect(&self, input: Observation<'_>) -> io::Result<bool> {
        let event = input.sanitize(&self.salt).inspect_err(|_| {
            self.counts.rejected.fetch_add(1, Relaxed);
        })?;
        let ok = self.sender.try_send(event).is_ok();
        let count = if ok {
            &self.counts.accepted
        } else {
            &self.counts.dropped
        };
        count.fetch_add(1, Relaxed);
        Ok(ok)
    }
    /// Sample producer and exporter counters without draining the queue.
    pub fn stats(&self) -> Stats {
        self.counts.snapshot()
    }
}
impl Counters {
    fn snapshot(&self) -> Stats {
        Stats {
            dropped: self.dropped.load(Relaxed),
            accepted: self.accepted.load(Relaxed),
            rejected: self.rejected.load(Relaxed),
            failed_export: self.failed_export.load(Relaxed),
            exported: self.exported.load(Relaxed),
        }
    }
}
impl Worker {
    /// Blocks until the last producer drops, draining the final batch on shutdown.
    /// A failed batch may have partially reached the sink. Count it and continue.
    pub fn run(self, exporter: &mut impl Exporter) -> Stats {
        let mut batch = Vec::with_capacity(256);
        while let Ok(first) = self.receiver.recv() {
            batch.push(first);
            batch.extend(self.receiver.try_iter().take(255));
            let count = if exporter.export(&batch).is_ok() {
                &self.counts.exported
            } else {
                &self.counts.failed_export
            };
            count.fetch_add(batch.len() as u64, Relaxed);
            batch.clear();
        }
        self.counts.snapshot()
    }
}
