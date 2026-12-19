//! Client presentation of received state. Interpolation and prediction use local history
//! without granting authority to a predicted entity.

use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, ErrorKind},
    time::Duration,
};

/// Bracketing states borrowed from a single remote entity's history.
#[derive(Debug)]
pub struct Sample<'a, T> {
    /// State at or before the delayed render time.
    pub previous: &'a T,
    /// State after the render time, or the same value for an exact tick.
    pub next: &'a T,
    /// Fraction of the interval to blend toward the next state.
    pub alpha: f64,
}

/// Presentation samples for one remote entity. Insert complete states from
/// applied views. Discard this buffer on despawn, teleport or stream change.
#[derive(Debug)]
pub struct Interpolation<T> {
    samples: VecDeque<(u64, T)>,
    capacity: usize,
    period: Duration,
    min_delay: u64,
    max_delay: u64,
    delay: u64,
    last_arrival: Duration,
    newest_arrival: Duration,
}

impl<T> Interpolation<T> {
    /// Reserve at least two slots. Delay bounds are whole simulation ticks.
    /// Equal bounds select a fixed delay.
    pub fn new(
        capacity: usize,
        period: Duration,
        min_delay: u64,
        max_delay: u64,
    ) -> io::Result<Self> {
        if capacity < 2 || period.is_zero() || min_delay > max_delay {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut samples = VecDeque::new();
        samples
            .try_reserve_exact(capacity)
            .map_err(io::Error::other)?;
        Ok(Self {
            samples,
            capacity,
            period,
            min_delay,
            max_delay,
            delay: min_delay,
            last_arrival: Duration::ZERO,
            newest_arrival: Duration::ZERO,
        })
    }

    /// Current number of ticks subtracted from the estimated server time.
    pub fn delay_ticks(&self) -> u64 {
        self.delay
    }

    /// Insert by authoritative tick with monotonic local arrival time. Return
    /// false for duplicate ticks and samples older than a full window.
    /// Extra delay tracks arrival jitter or the distance of a late tick.
    /// Each fresh sample can reduce the delay by at most one tick.
    pub fn insert(&mut self, tick: u64, value: T, arrival: Duration) -> io::Result<bool> {
        if arrival < self.last_arrival {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.last_arrival = arrival;
        let Some(&(latest, _)) = self.samples.back() else {
            self.samples.push_back((tick, value));
            self.newest_arrival = arrival;
            return Ok(true);
        };
        if tick > latest {
            // Compare elapsed time with the tick gap to tolerate sparse snapshots.
            let period = self.period.as_nanos();
            let elapsed = ((arrival - self.newest_arrival).as_nanos() + period / 2) / period;
            let jitter = elapsed.abs_diff(u128::from(tick - latest));
            let target = self
                .min_delay
                .saturating_add(u64::try_from(jitter).unwrap_or(u64::MAX));
            self.delay = self.delay.saturating_sub(1).max(target).min(self.max_delay);
            self.newest_arrival = arrival;
            if self.samples.len() == self.capacity {
                self.samples.pop_front();
            }
            self.samples.push_back((tick, value));
        } else {
            let Err(mut index) = self.samples.binary_search_by_key(&tick, |(t, _)| *t) else {
                return Ok(false);
            };
            if self.samples.len() == self.capacity {
                if index == 0 {
                    return Ok(false);
                }
                self.samples.pop_front();
                index -= 1;
            }
            self.samples.insert(index, (tick, value));
            let target = self.min_delay.saturating_add(latest - tick);
            self.delay = self.delay.max(target).min(self.max_delay);
        }
        Ok(true)
    }

    /// Sample at estimated server tick plus a fraction in [0, 1), minus the
    /// current delay. Return None outside the retained range. The game chooses
    /// the blend function and how to present missing samples.
    pub fn sample(&self, server_tick: u64, fraction: f64) -> io::Result<Option<Sample<'_, T>>> {
        if !(0.0..1.0).contains(&fraction) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let Some(tick) = server_tick.checked_sub(self.delay) else {
            return Ok(None);
        };
        let upper = self.samples.partition_point(|(t, _)| *t <= tick);
        if upper == 0 {
            return Ok(None);
        }
        let (start, previous) = &self.samples[upper - 1];
        if tick == *start && fraction == 0.0 {
            return Ok(Some(Sample {
                previous,
                next: previous,
                alpha: 0.0,
            }));
        }
        let Some((end, next)) = self.samples.get(upper) else {
            return Ok(None);
        };
        let alpha = ((tick - start) as f64 + fraction) / (end - start) as f64;
        Ok(Some(Sample {
            previous,
            next,
            alpha,
        }))
    }
}

/// Correlation token sent with a predicted action and echoed in the authorized
/// player's view. Never use this key to establish identity or ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PredictionKey {
    epoch: u64,
    sequence: u64,
}

/// A temporary entity to replace with the corresponding authoritative entity.
#[derive(Debug, PartialEq, Eq)]
pub struct EntityMatch<T> {
    /// Client handle registered for this prediction.
    pub temporary: T,
    /// Nonzero ID from the validated server view.
    pub authoritative: u64,
}

/// Bounded one-shot matches for a single player's stream. Use a fresh epoch
/// when restarting the generator. Advance before processing each tick.
#[derive(Debug)]
pub struct PredictedEntities<T> {
    epoch: u64,
    capacity: usize,
    ttl: u64,
    tick: u64,
    issued: u64,
    pending: BTreeMap<u64, (u64, T)>,
}

impl<T> PredictedEntities<T> {
    /// Start at tick zero. Epoch, capacity and lifetime in ticks must be positive.
    pub fn new(epoch: u64, capacity: usize, ttl: u64) -> io::Result<Self> {
        if epoch == 0 || capacity == 0 || ttl == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            epoch,
            capacity,
            ttl,
            tick: 0,
            issued: 0,
            pending: BTreeMap::new(),
        })
    }

    /// Move the local clock forward. Return handles expiring at or before
    /// this tick in registration order so the host can remove those entities.
    pub fn advance_to(&mut self, tick: u64) -> io::Result<Vec<T>> {
        if tick < self.tick {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.tick = tick;
        let mut expired = Vec::new();
        // Constant TTL and monotonic registration imply monotonic deadlines.
        while let Some(entry) = self.pending.first_entry() {
            if entry.get().0 > tick {
                break;
            }
            expired.push(entry.remove().1);
        }
        Ok(expired)
    }

    /// Allocate a fresh key for a temporary handle. A full table returns WouldBlock.
    pub fn register(&mut self, temporary: T) -> io::Result<PredictionKey> {
        if self.pending.len() == self.capacity {
            return Err(ErrorKind::WouldBlock.into());
        }
        let deadline = self
            .tick
            .checked_add(self.ttl)
            .ok_or(ErrorKind::InvalidInput)?;
        let sequence = self.issued.checked_add(1).ok_or(ErrorKind::InvalidInput)?;
        self.pending.insert(sequence, (deadline, temporary));
        self.issued = sequence;
        Ok(PredictionKey {
            epoch: self.epoch,
            sequence,
        })
    }

    /// Consume a live key once. Foreign, expired and already matched keys yield None.
    pub fn resolve(
        &mut self,
        key: PredictionKey,
        authoritative: u64,
    ) -> io::Result<Option<EntityMatch<T>>> {
        if authoritative == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.epoch != key.epoch {
            return Ok(None);
        }
        Ok(self
            .pending
            .remove(&key.sequence)
            .map(|(_, temporary)| EntityMatch {
                temporary,
                authoritative,
            }))
    }
}
