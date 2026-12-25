//! Tick estimation, redundant input streams, replication, prediction and server-side rewind.
//!
//! Use one history per visibility scope. Filter private fields before recording
//! a replicated view. Use a separate, authoritative history for hit checks.
//! Reset both sides on an epoch change and discard old acknowledgements.
//! Hosts must authenticate the stream and bound decoded payload and input sizes.
//! Counts here limit entities, retained ticks and queued inputs, not bytes.

mod buffered;
pub use buffered::{BufferedReplica, ViewStats};
mod input;
pub use input::{
    Input, InputAck, InputPacket, InputReceiver, InputSender, ReceivedInputs, TickEstimate,
    TickProbe, TickResponse,
};
mod presentation;
pub use presentation::{EntityMatch, Interpolation, PredictedEntities, PredictionKey, Sample};

use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, ErrorKind},
};

/// A full view when base is absent, otherwise a patch against exactly that
/// acknowledged tick. A missing value deletes an entity. IDs are strictly sorted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frame<T> {
    /// Generation of the stream. Start a fresh replica when ownership changes.
    pub epoch: u64,
    /// Authoritative simulation tick represented by this update.
    pub tick: u64,
    /// Acknowledged starting tick of a delta. None denotes a complete replacement.
    pub base: Option<u64>,
    /// Entity IDs with replacement values or a deletion marker for delta frames.
    pub entries: Vec<(u64, Option<T>)>,
}

/// Server history of complete, immutable states after simulation steps.
pub struct History<T> {
    epoch: u64,
    max_frames: usize,
    max_entities: usize,
    rewind_ticks: u64,
    frames: VecDeque<(u64, BTreeMap<u64, T>)>,
}

impl<T> History<T> {
    /// Both limits apply. A zero rewind window keeps only the current tick.
    pub fn new(
        epoch: u64,
        max_frames: usize,
        max_entities: usize,
        rewind_ticks: u64,
    ) -> io::Result<Self> {
        if epoch == 0 || max_frames == 0 || max_entities == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            epoch,
            max_frames,
            max_entities,
            rewind_ticks,
            frames: VecDeque::new(),
        })
    }

    /// Gaps are allowed. An absent step is never invented or interpolated.
    pub fn record(&mut self, tick: u64, state: BTreeMap<u64, T>) -> io::Result<()> {
        if state.len() > self.max_entities
            || state.contains_key(&0)
            || self.frames.back().is_some_and(|(last, _)| tick <= *last)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        while self.frames.front().is_some_and(|(first, _)| {
            self.frames.len() >= self.max_frames || tick - first > self.rewind_ticks
        }) {
            self.frames.pop_front();
        }
        self.frames.push_back((tick, state));
        Ok(())
    }

    fn lookup(&self, tick: u64) -> Option<&BTreeMap<u64, T>> {
        let index = self.frames.binary_search_by_key(&tick, |(t, _)| *t).ok()?;
        Some(&self.frames[index].1)
    }

    /// Query an exact sample. Use the server's current simulation tick for
    /// now, even if history capture was temporarily suspended.
    pub fn at(&self, now: u64, tick: u64) -> Option<&BTreeMap<u64, T>> {
        if now.checked_sub(tick)? > self.rewind_ticks || now < self.frames.back()?.0 {
            return None;
        }
        self.lookup(tick)
    }
}

impl<T: Clone + Eq> History<T> {
    /// Send the latest state relative to the last *applied* frame, not the
    /// last packet sent. Pass None for a forced full refresh. No output when
    /// empty or already current. Missing or expired bases fall back to full.
    pub fn frame(&self, acknowledged: Option<u64>) -> Option<Frame<T>> {
        let (tick, current) = self.frames.back()?;
        if acknowledged == Some(*tick) {
            return None;
        }
        if let Some(base) = acknowledged
            && let Some(old) = self.lookup(base)
        {
            // Both views are ordered. Merge in one pass, without hashing or
            // sorting the changed entities again for each subscriber.
            let mut previous = old.iter().peekable();
            let mut entries = Vec::new();
            for (&id, value) in current {
                while let Some((&removed, _)) = previous.next_if(|(key, _)| **key < id) {
                    entries.push((removed, None));
                }
                if previous
                    .next_if(|(key, _)| **key == id)
                    .is_none_or(|(_, old)| old != value)
                {
                    entries.push((id, Some(value.clone())));
                }
            }
            // Each remaining old ID needs a deletion marker. Compare entry
            // counts here because the host chooses the wire encoding.
            if entries.len() + previous.len() > current.len() {
                return Some(self.full(*tick, current));
            }
            entries.extend(previous.map(|(&id, _)| (id, None)));
            return Some(Frame {
                epoch: self.epoch,
                tick: *tick,
                base: Some(base),
                entries,
            });
        }
        Some(self.full(*tick, current))
    }

    fn full(&self, tick: u64, current: &BTreeMap<u64, T>) -> Frame<T> {
        Frame {
            epoch: self.epoch,
            tick,
            base: None,
            entries: current
                .iter()
                .map(|(&id, value)| (id, Some(value.clone())))
                .collect(),
        }
    }
}

impl History<(i32, i32)> {
    /// Rewind both positions to the same step. Validate the actor, target
    /// and allowed shot time on the server. None means no usable sample.
    pub fn in_range(
        &self,
        now: u64,
        shot_tick: u64,
        actor: u64,
        target: u64,
        radius: u32,
    ) -> Option<bool> {
        let positions = self.at(now, shot_tick)?;
        let &(x, y) = positions.get(&actor)?;
        let &(a, b) = positions.get(&target)?;
        let dx = u128::from(x.abs_diff(a));
        let dy = u128::from(y.abs_diff(b));
        Some(dx * dx + dy * dy <= u128::from(radius).pow(2))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Result of checking and installing one authoritative state update.
pub enum Apply {
    /// The replica now represents the incoming tick.
    Applied,
    /// The replica already holds this tick or a later one.
    Stale,
    /// Keep the current view and request a full frame.
    NeedFull,
}

/// Client-side view. Never apply half of a malformed or out-of-base patch.
pub struct Replica<T> {
    epoch: u64,
    max_entities: usize,
    tick: Option<u64>,
    state: BTreeMap<u64, T>,
}

impl<T> Replica<T> {
    /// Create an empty replica for one nonzero stream generation with a bounded entity count.
    pub fn new(epoch: u64, max_entities: usize) -> io::Result<Self> {
        if epoch == 0 || max_entities == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            epoch,
            max_entities,
            tick: None,
            state: BTreeMap::new(),
        })
    }

    /// Last installed tick, or None before the first complete state.
    pub fn tick(&self) -> Option<u64> {
        self.tick
    }
    /// Current entity values in ID order. Rejected updates leave this view intact.
    pub fn state(&self) -> &BTreeMap<u64, T> {
        &self.state
    }

    /// Validate epoch, order, base and entity limits before mutating the local state.
    pub fn apply(&mut self, frame: Frame<T>) -> io::Result<Apply> {
        if frame.epoch != self.epoch {
            return Err(ErrorKind::InvalidData.into());
        }
        if self.tick.is_some_and(|tick| frame.tick <= tick) {
            return Ok(Apply::Stale);
        }
        if frame.entries.len() > self.max_entities
            || frame.base.is_some_and(|base| base >= frame.tick)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        if frame.base.is_some() && frame.base != self.tick {
            return Ok(Apply::NeedFull);
        }

        // Validate the entire patch against the old state before removing
        // anything. An invalid final entry must leave earlier IDs untouched.
        let mut previous = 0;
        let mut retained = self.state.len();
        let mut additions = 0;
        for (id, value) in &frame.entries {
            if *id <= previous {
                return Err(ErrorKind::InvalidData.into());
            }
            previous = *id;
            if value.is_none() {
                if frame.base.is_none() || !self.state.contains_key(id) {
                    return Err(ErrorKind::InvalidData.into());
                }
                retained -= 1;
            } else if !self.state.contains_key(id) {
                additions += 1;
            }
        }
        if frame.base.is_none() {
            self.state.clear();
        } else {
            if additions > self.max_entities - retained {
                return Err(ErrorKind::InvalidData.into());
            }
            // Free slots first even when a replacement has a lower ID.
            for (id, value) in &frame.entries {
                if value.is_none() {
                    self.state.remove(id);
                }
            }
        }
        for (id, value) in frame.entries {
            if let Some(value) = value {
                self.state.insert(id, value);
            }
        }
        self.tick = Some(frame.tick);
        Ok(Apply::Applied)
    }
}

/// Client-side deterministic prediction. Each input represents one local
/// simulation step. The transition must be deterministic and side-effect free.
pub struct Prediction<S, I> {
    epoch: u64,
    tick: u64,
    applied: u64,
    issued: u64,
    state: S,
    step: fn(&mut S, &I),
    max_pending: usize,
    pending: VecDeque<(u64, I)>,
}

impl<S, I> Prediction<S, I> {
    /// Seed prediction from an authoritative tick and sequence. The supplied step must be deterministic.
    pub fn new(
        epoch: u64,
        tick: u64,
        last_sequence: u64,
        state: S,
        max_pending: usize,
        step: fn(&mut S, &I),
    ) -> io::Result<Self> {
        if epoch == 0 || max_pending == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            epoch,
            tick,
            applied: last_sequence,
            issued: last_sequence,
            state,
            step,
            max_pending,
            pending: VecDeque::new(),
        })
    }

    /// Read the predicted state after applying all outstanding inputs in sequence order.
    pub fn state(&self) -> &S {
        &self.state
    }

    /// Unconfirmed inputs in their original order, e.g. for retransmission.
    pub fn pending(&self) -> impl ExactSizeIterator<Item = (u64, &I)> {
        self.pending
            .iter()
            .map(|(sequence, input)| (*sequence, input))
    }

    /// Return a positive input sequence. A full buffer never drops old inputs.
    pub fn predict(&mut self, input: I) -> io::Result<u64> {
        if self.pending.len() >= self.max_pending {
            return Err(ErrorKind::WouldBlock.into());
        }
        let next = self.issued.checked_add(1).ok_or(ErrorKind::InvalidInput)?;
        (self.step)(&mut self.state, &input);
        self.pending.push_back((next, input));
        self.issued = next;
        Ok(next)
    }

    /// The authoritative state must already reflect the cumulative input
    /// watermark (not merely network receipt). Reject regression before mutation.
    /// Return the number of unconfirmed inputs reapplied to the corrected state.
    pub fn reconcile(
        &mut self,
        epoch: u64,
        tick: u64,
        applied: u64,
        mut state: S,
    ) -> io::Result<usize> {
        if epoch != self.epoch
            || tick <= self.tick
            || applied < self.applied
            || applied > self.issued
        {
            return Err(ErrorKind::InvalidData.into());
        }
        // The correction already includes this prefix. Reapplying it would
        // count confirmed movement twice.
        while self.pending.front().is_some_and(|(seq, _)| *seq <= applied) {
            self.pending.pop_front();
        }
        for (_, input) in &self.pending {
            (self.step)(&mut state, input);
        }
        self.state = state;
        self.tick = tick;
        self.applied = applied;
        Ok(self.pending.len())
    }
}
