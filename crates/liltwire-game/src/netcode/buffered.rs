//! Optional reordering for a single authenticated stream of view updates.

use super::{Apply, Frame, Replica};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
};

/// Cumulative per-stream view counters, suitable for aggregation without identifiers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ViewStats {
    /// Total installed frames including drained deltas.
    pub applied: u64,
    /// Installed full views, including the initial view.
    pub full: u64,
    /// Unrecoverable gaps and queue overflows requiring a full view.
    pub resyncs: u64,
    /// Distinct-base capacity rejections.
    pub overflows: u64,
}
/// A replica with a bounded queue of deltas whose bases have not arrived.
/// Keep one per epoch and visibility scope. The host bounds decoded bytes
/// and decides how long to wait for missing frames.
pub struct BufferedReplica<T> {
    stats: ViewStats,
    replica: Replica<T>,
    max_pending: usize,
    // For a given base, the newest delta replaces every earlier one.
    pending: BTreeMap<u64, Frame<T>>,
}

impl<T> BufferedReplica<T> {
    /// All limits and the epoch must be positive. Each pending frame is
    /// subject to the same entry count limit as the replica.
    pub fn new(epoch: u64, max_entities: usize, max_pending: usize) -> io::Result<Self> {
        if max_pending == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            stats: ViewStats::default(),
            replica: Replica::new(epoch, max_entities)?,
            max_pending,
            pending: BTreeMap::new(),
        })
    }

    /// Current cumulative counters. A stream reset also resets the counters.
    pub fn stats(&self) -> ViewStats {
        self.stats
    }

    fn resync(&mut self) -> Option<Apply> {
        self.discard_pending();
        self.stats.resyncs = self.stats.resyncs.saturating_add(1);
        Some(Apply::NeedFull)
    }
    /// Only the installed tick can be acknowledged, even after a partial drain.
    pub fn replica(&self) -> &Replica<T> {
        &self.replica
    }

    /// Number of distinct future bases waiting for a predecessor.
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Drop unresolved deltas on a host timeout and request a full frame.
    /// The last installed state is retained.
    pub fn discard_pending(&mut self) {
        self.pending.clear();
    }

    /// Apply one update and drain all deltas that become applicable.
    ///
    /// `None` means the delta is waiting for its base or was superseded in the
    /// queue. [Apply::NeedFull] clears the queue on overflow or a missed base.
    /// A full update can itself unlock later deltas. Read [Self::replica] for
    /// the final tick, which may be newer than the incoming frame.
    ///
    /// # Errors
    /// A malformed frame never partially applies. An invalid queued delta
    /// clears the queue and leaves the successfully installed prefix intact.
    pub fn push(&mut self, frame: Frame<T>) -> io::Result<Option<Apply>> {
        if let Some(base) = frame.base
            && self.replica.tick().is_none_or(|tick| base > tick)
        {
            if frame.epoch != self.replica.epoch
                || frame.tick <= base
                || frame.entries.len() > self.replica.max_entities
                || frame.entries.first().is_some_and(|e| e.0 == 0)
                || frame.entries.windows(2).any(|pair| pair[0].0 >= pair[1].0)
            {
                return Err(ErrorKind::InvalidData.into());
            }
            if let Some(current) = self.pending.get_mut(&base) {
                if frame.tick > current.tick {
                    *current = frame;
                }
            } else if self.pending.len() == self.max_pending {
                self.stats.overflows = self.stats.overflows.saturating_add(1);
                return Ok(self.resync());
            } else {
                self.pending.insert(base, frame);
            }
            return Ok(None);
        }

        let mut tick = frame.tick;
        let full = frame.base.is_none();
        match self.replica.apply(frame)? {
            Apply::Stale => return Ok(Some(Apply::Stale)),
            Apply::NeedFull => return Ok(self.resync()),
            Apply::Applied => {}
        }
        self.stats.applied = self.stats.applied.saturating_add(1);
        self.stats.full = self.stats.full.saturating_add(u64::from(full));
        // A newer full view or a jump can skip a queued base. Only ask for
        // resync if the reachable chain fails to cover that frame's tick.
        let mut newest = tick;
        while self
            .pending
            .first_key_value()
            .is_some_and(|(&base, _)| base <= tick)
        {
            let (base, next) = self.pending.pop_first().expect("checked pending head");
            newest = newest.max(next.tick);
            if base == tick {
                tick = next.tick;
                if let Err(error) = self.replica.apply(next) {
                    self.discard_pending();
                    return Err(error);
                }
                self.stats.applied = self.stats.applied.saturating_add(1);
            }
        }
        if tick < newest {
            return Ok(self.resync());
        }
        Ok(Some(Apply::Applied))
    }
}
