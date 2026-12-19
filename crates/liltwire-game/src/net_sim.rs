//! Reproducible, one-way packet simulation with an explicit monotonic clock.
//! Use separate links and seeds for traffic in opposite directions. Poll
//! [SimulatedLink::receive] before sending to release due packets' queue space.
//! The caller controls both packet encoding and the declared size on the wire.

use std::{collections::BTreeMap, io, time::Duration};

/// Defaults deliver immediately, with no loss or duplication. All rates are
/// probabilities in the inclusive range 0 to 1. Both queue limits apply.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NetSimConfig {
    /// Replay a run with the same seed and sequence of calls.
    pub seed: u64,
    /// Minimum propagation time after serialization.
    pub latency: Duration,
    /// Uniform extra propagation delay up to this amount, sampled per copy.
    pub jitter: Duration,
    /// Probability of losing a send before it enters the simulated link.
    pub loss_rate: f64,
    /// Probability of sending a second copy of a surviving packet.
    pub duplicate_rate: f64,
    /// Probability of adding an extra delay to a copy so later packets can overtake it.
    pub reorder_rate: f64,
    /// Additional propagation time for a selected copy.
    pub reorder_delay: Duration,
    /// Optional positive serialization speed. Each copy rounds up to a whole nanosecond.
    pub bytes_per_second: Option<u64>,
    /// Maximum outstanding packet count, including duplicate copies.
    pub max_packets: usize,
    /// Maximum total declared bytes. Bound the size of the payload type separately.
    pub max_bytes: usize,
}

impl Default for NetSimConfig {
    fn default() -> Self {
        Self {
            seed: 0,
            latency: Duration::ZERO,
            jitter: Duration::ZERO,
            loss_rate: 0.0,
            duplicate_rate: 0.0,
            reorder_rate: 0.0,
            reorder_delay: Duration::ZERO,
            bytes_per_second: None,
            max_packets: 1024,
            max_bytes: 4 * 1024 * 1024,
        }
    }
}

/// Disposition of one original packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendOutcome {
    /// Only the original fit or duplication was not selected.
    Queued,
    /// Both copies were queued.
    Duplicated,
    /// Simulated loss discarded the packet before duplication.
    DroppedByLoss,
    /// No room for the original, so no bandwidth was reserved.
    DroppedByCapacity,
}

// SplitMix64 gives repeatable test draws across targets, including seed zero.
#[derive(Debug, Clone, Copy)]
struct Draws(u64);

impl Draws {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn hits(&mut self, rate: f64) -> bool {
        rate > 0.0 && ((self.next() >> 11) as f64) < rate * (1_u64 << 53) as f64
    }
}

/// A bounded queue ordered by delivery time, with FIFO ties. No I/O or timers.
#[derive(Debug)]
pub struct SimulatedLink<T> {
    config: NetSimConfig,
    draws: Draws,
    now: Duration,
    free_at: Duration,
    order: u64,
    queued_bytes: usize,
    queue: BTreeMap<(Duration, u64), (usize, T)>,
}

impl<T> SimulatedLink<T> {
    /// Start an empty simulation at time zero.
    ///
    /// # Errors
    ///
    /// Rejects zero limits and rates outside the probability range.
    pub fn new(config: NetSimConfig) -> io::Result<Self> {
        if config.max_packets == 0
            || config.max_bytes == 0
            || config.bytes_per_second == Some(0)
            || [config.loss_rate, config.duplicate_rate, config.reorder_rate]
                .iter()
                .any(|rate| !(0.0..=1.0).contains(rate))
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            config,
            draws: Draws(config.seed),
            now: Duration::ZERO,
            free_at: Duration::ZERO,
            order: 0,
            queued_bytes: 0,
            queue: BTreeMap::new(),
        })
    }

    /// Earliest time to call [Self::receive] for a nonempty batch. Returns the
    /// current simulation time if a send advanced the clock past an arrival.
    pub fn next_delivery(&self) -> Option<Duration> {
        self.queue
            .first_key_value()
            .map(|(&(at, _), _)| at.max(self.now))
    }

    /// Advance time and remove all packets due at or before `now` in arrival order.
    ///
    /// # Errors
    ///
    /// Rejects time moving backwards, including relative to a dropped send.
    pub fn receive(&mut self, now: Duration) -> io::Result<Vec<T>> {
        if now < self.now {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.now = now;
        let mut ready = Vec::new();
        while let Some(entry) = self
            .queue
            .first_entry()
            .filter(|entry| entry.key().0 <= now)
        {
            let (size, packet) = entry.remove();
            self.queued_bytes -= size;
            ready.push(packet);
        }
        Ok(ready)
    }

    /// Advance time and submit one packet. Drops advance time without using
    /// bandwidth. A duplicate only enters the queue if both copies fit.
    /// Supply the encoded packet length in `bytes`. A successful call may
    /// report either simulated loss or queue pressure via [`SendOutcome`].
    ///
    /// # Errors
    ///
    /// Rejects a zero size, time regression or scheduling overflow. Errors
    /// leave the queue, clock, random stream and bandwidth budget unchanged.
    pub fn send(&mut self, now: Duration, bytes: usize, packet: T) -> io::Result<SendOutcome>
    where
        T: Clone,
    {
        let invalid = io::ErrorKind::InvalidInput;
        if now < self.now || bytes == 0 {
            return Err(invalid.into());
        }
        let cfg = &self.config;
        let slots = cfg.max_packets - self.queue.len();
        let space = cfg.max_bytes - self.queued_bytes;
        if slots == 0 || bytes > space {
            self.now = now;
            return Ok(SendOutcome::DroppedByCapacity);
        }
        let mut draws = self.draws;
        if draws.hits(cfg.loss_rate) {
            self.now = now;
            self.draws = draws;
            return Ok(SendOutcome::DroppedByLoss);
        }
        let duplicate = slots >= 2 && bytes <= space / 2 && draws.hits(cfg.duplicate_rate);
        let transmission = cfg.bytes_per_second.map_or(Duration::ZERO, |rate| {
            Duration::from_nanos_u128((bytes as u128 * 1_000_000_000).div_ceil(u128::from(rate)))
        });
        // Stage both deadlines before charging the queue. Only serialization
        // delays the next transmission, so independent propagation can reorder.
        let mut free_at = self.free_at.max(now);
        let mut order = self.order;
        let mut schedule = || {
            order = order.checked_add(1).ok_or(invalid)?;
            free_at = free_at.checked_add(transmission).ok_or(invalid)?;
            let mut due = free_at.checked_add(cfg.latency).ok_or(invalid)?;
            if !cfg.jitter.is_zero() {
                // A Duration in nanoseconds fits in 94 bits. Scaling by a
                // 32-bit fraction stays within u128 even at Duration::MAX.
                let nanos = (cfg.jitter.as_nanos() * u128::from(draws.next() >> 32)) >> 32;
                due = due
                    .checked_add(Duration::from_nanos_u128(nanos))
                    .ok_or(invalid)?;
            }
            if draws.hits(cfg.reorder_rate) {
                due = due.checked_add(cfg.reorder_delay).ok_or(invalid)?;
            }
            Ok::<_, io::ErrorKind>((due, order))
        };
        let first = schedule()?;
        if duplicate {
            let second = schedule()?;
            self.queue.insert(second, (bytes, packet.clone()));
            self.queued_bytes += bytes;
        }
        self.queue.insert(first, (bytes, packet));
        self.queued_bytes += bytes;
        self.free_at = free_at;
        self.now = now;
        self.order = order;
        self.draws = draws;
        Ok(if duplicate {
            SendOutcome::Duplicated
        } else {
            SendOutcome::Queued
        })
    }
}
