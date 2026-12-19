//! Fixed steps, bounded recording and snapshot-checked replay for deterministic games.
//! Use deterministic iteration and seeded randomness. Calling these callbacks
//! during replay must not emit side effects (payments, messages, persistence).

use crate::{Game, Snapshot};
use std::{collections::VecDeque, io, time::Duration};

/// Convert host-supplied elapsed time into consecutive logical steps. For
/// custom simulation loops. [crate::Room] already supplies its own ticks.
#[derive(Debug)]
pub struct FixedStepClock {
    tick: u64,
    period: Duration,
    max_steps: u32,
    backlog: Duration,
}

impl FixedStepClock {
    /// Start after a checkpoint tick. Both period and per-call limit must be positive.
    pub fn new(tick: u64, period: Duration, max_steps: u32) -> io::Result<Self> {
        if period.is_zero() || max_steps == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            tick,
            period,
            max_steps,
            backlog: Duration::ZERO,
        })
    }

    /// Last completed step.
    pub fn tick(&self) -> u64 {
        self.tick
    }

    /// Unconsumed time, including the fractional remainder.
    pub fn backlog(&self) -> Duration {
        self.backlog
    }

    /// Run at most the configured number of steps and return the count.
    /// Pass zero to drain existing backlog. Overflow fails before any callbacks.
    /// Pass only time elapsed since the previous call. Unconsumed whole steps
    /// and fractional time are already included in [`Self::backlog`].
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidInput`] if adding the elapsed time or
    /// advancing the tick counter would overflow. The clock remains unchanged.
    pub fn advance(&mut self, elapsed: Duration, mut step: impl FnMut(u64)) -> io::Result<u32> {
        let backlog = self
            .backlog
            .checked_add(elapsed)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let count =
            (backlog.as_nanos() / self.period.as_nanos()).min(u128::from(self.max_steps)) as u32;
        self.tick
            .checked_add(u64::from(count))
            .ok_or(io::ErrorKind::InvalidInput)?;
        self.backlog = backlog;
        for _ in 0..count {
            step(self.tick + 1);
            self.tick += 1;
            self.backlog -= self.period;
        }
        Ok(count)
    }
}

/// Inputs in the exact order applied, including empty steps.
pub struct TickRecord<C, S> {
    /// Consecutive simulation step that produced this record.
    pub tick: u64,
    /// Inputs in application order. An empty vector still represents a simulation step.
    pub commands: Vec<C>,
    /// Expected snapshot after running the step.
    pub state: S,
}

/// The base snapshot precedes the first retained step. Only the host knows how
/// to load a full game checkpoint for it. Snapshot equality cannot attest to
/// hidden state omitted by the game. Use a complete deterministic view when
/// checking simulation correctness.
pub struct ReplayLog<C, S> {
    /// Checkpoint immediately before the first retained tick.
    pub base: Snapshot<S>,
    /// Retained steps ordered from oldest to newest.
    pub ticks: VecDeque<TickRecord<C, S>>,
}

impl<C: Clone + Send + 'static, S: PartialEq + Send + Sync + 'static> ReplayLog<C, S> {
    /// Reconstruct from a trusted checkpoint and check every retained tick.
    /// Reject stale checkpoints, gaps, duplicate ticks and divergent state.
    /// The game must use deterministic inputs. Applying commands during
    /// verification must not emit external side effects.
    pub fn replay<G: Game<Command = C, Snapshot = S>>(
        &self,
        mut game: G,
        mut tick: u64,
    ) -> io::Result<G> {
        if tick != self.base.tick || game.snapshot() != self.base.state {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replay base mismatch",
            ));
        }
        for step in &self.ticks {
            if tick.checked_add(1) != Some(step.tick) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "nonconsecutive replay tick",
                ));
            }
            for command in &step.commands {
                game.apply(command.clone());
            }
            tick = step.tick;
            game.tick(tick);
            if game.snapshot() != step.state {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("simulation diverged at tick {tick}"),
                ));
            }
        }
        Ok(game)
    }
}

/// Opt-in recorder for [crate::Room]. Pass the same starting tick here and to
/// [crate::Room::spawn_at]. The room bounds commands per step. This wrapper
/// retains the newest max_ticks steps plus the snapshot preceding them.
/// The host must bound individual command and snapshot sizes.
pub struct Recorded<G: Game> {
    game: G,
    log: ReplayLog<G::Command, G::Snapshot>,
    pending: Vec<G::Command>,
    max_ticks: usize,
}

impl<G: Game> Recorded<G> {
    /// Record at most the specified number of steps starting at the supplied checkpoint tick.
    pub fn new(game: G, tick: u64, max_ticks: usize) -> io::Result<Self> {
        if max_ticks == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "empty recording window",
            ));
        }
        let base = Snapshot {
            tick,
            state: game.snapshot(),
        };
        Ok(Self {
            game,
            log: ReplayLog {
                base,
                ticks: VecDeque::new(),
            },
            pending: Vec::new(),
            max_ticks,
        })
    }

    /// Borrow the current game without bypassing the recorder's mutation path.
    pub fn game(&self) -> &G {
        &self.game
    }

    /// Inspect the retained window and its current replay base.
    pub fn log(&self) -> &ReplayLog<G::Command, G::Snapshot> {
        &self.log
    }

    /// Consume the recorder and return the game together with its completed tick history.
    pub fn into_parts(self) -> (G, ReplayLog<G::Command, G::Snapshot>) {
        (self.game, self.log)
    }
}

impl<G: Game> Game for Recorded<G>
where
    G::Command: Clone,
    G::Snapshot: Clone,
{
    type Command = G::Command;
    type Snapshot = G::Snapshot;

    fn apply(&mut self, command: Self::Command) {
        self.pending.push(command.clone());
        self.game.apply(command);
    }

    fn tick(&mut self, tick: u64) {
        self.game.tick(tick);
        let commands = std::mem::take(&mut self.pending);
        if self.log.ticks.len() == self.max_ticks {
            let mut previous = self
                .log
                .ticks
                .pop_front()
                .expect("positive recording window");
            // The evicted step's result is the starting state for the new
            // oldest step. Replaying its inputs again would shift the window.
            self.log.base = Snapshot {
                tick: previous.tick,
                state: previous.state,
            };
            // Recycle the evicted step's buffer for the next input batch.
            previous.commands.clear();
            self.pending = previous.commands;
        }
        self.log.ticks.push_back(TickRecord {
            tick,
            commands,
            state: self.game.snapshot(),
        });
    }

    fn snapshot(&self) -> Self::Snapshot {
        self.log
            .ticks
            .back()
            .map_or(&self.log.base.state, |step| &step.state)
            .clone()
    }
}
