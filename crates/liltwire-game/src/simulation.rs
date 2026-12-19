//! Bounded recording and snapshot-checked replay for deterministic games.
//! Use deterministic iteration and seeded randomness. Calling these callbacks
//! during replay must not emit side effects (payments, messages, persistence).

use crate::{Game, Snapshot};
use std::{collections::VecDeque, io};

/// Inputs in the exact order applied, including empty steps.
pub struct TickRecord<C, S> {
    pub tick: u64,
    pub commands: Vec<C>,
    pub state: S,
}

/// The base snapshot precedes the first retained step. Only the host knows how
/// to load a full game checkpoint for it. Snapshot equality cannot attest to
/// hidden state omitted by the game. Use a complete deterministic view when
/// checking simulation correctness.
pub struct ReplayLog<C, S> {
    pub base: Snapshot<S>,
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

    pub fn game(&self) -> &G {
        &self.game
    }

    pub fn log(&self) -> &ReplayLog<G::Command, G::Snapshot> {
        &self.log
    }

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
