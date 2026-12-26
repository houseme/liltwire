//! Single-owner game rooms independent of network protocols.
//!
//! A room applies accepted commands in FIFO order, advances one logical tick,
//! then publishes a complete immutable snapshot. Slow readers skip old states.
//! Use a separate reliable path for events that must be delivered individually.
//!
//! Only the room task mutates game state. Callbacks must be short and synchronous.
//! Authenticate clients, bound payload sizes and decode commands before admission.
//!
//! # Composing a game
//!
//! Match players in [`lobby::Lobby`] and bind their commands to seats in
//! [`scene::Scenes`]. Decode inputs with [`router::Router`] before calling
//! [`Room::try_send`]. Recheck each seat when the command runs because a
//! reconnect can replace it while the command waits in the queue.
//!
//! Use [`aoi::Grid`] to select visible entities and [`netcode::History`] to
//! replicate a filtered view. Keep full state for [`storage::record`] and
//! [`Recorded`]. Run [`transaction::Ledger`] operations outside the room task.
//!
//! # Example
//!
//! ```
//! use liltwire_game::{Game, Room, RoomConfig};
//!
//! struct Score(u32);
//! impl Game for Score {
//!     type Command = u16;
//!     type Snapshot = u32;
//!     fn apply(&mut self, points: u16) {
//!         self.0 = self.0.saturating_add(u32::from(points));
//!     }
//!     fn tick(&mut self, _: u64) {}
//!     fn snapshot(&self) -> u32 { self.0 }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let (room, owner) = Room::spawn(Score(0), RoomConfig::default())?;
//! let mut spectator = room.subscribe();
//! assert_eq!(spectator.latest().state, 0);
//! room.try_send(5)?;
//! assert_eq!(spectator.changed().await.unwrap().state, 5);
//! room.shutdown();
//! let final_score = owner.await?;
//! assert_eq!(final_score.0, 5);
//! # Ok(())
//! # }
//! ```

pub mod aoi;
pub mod lobby;
pub mod net_sim;
pub mod netcode;
pub mod router;
pub mod scene;
pub mod storage;
pub mod transaction;

use std::{io, sync::Arc, time::Duration};
use tokio::{
    sync::{Semaphore, mpsc, mpsc::error::TrySendError, watch},
    task::{Id, JoinHandle},
    time::{Instant, MissedTickBehavior, interval_at},
};

mod simulation;
pub use simulation::{FixedStepClock, Recorded, ReplayLog, TickRecord};

/// Application code owns game rules and the meaning of commands and snapshots.
///
/// [`Room`] runs these callbacks on one task. For each step it selects a
/// bounded batch, calls [`Self::apply`] once per input in queue order, then
/// calls [`Self::tick`] once even for an empty batch. It publishes the result
/// of [`Self::snapshot`] after the tick returns. Keep blocking I/O off this task.
pub trait Game: Send + 'static {
    /// Input accepted by the room queue and applied before a simulation step.
    type Command: Send + 'static;
    /// Self-contained immutable state shared by all subscribers for a completed step.
    type Snapshot: Send + Sync + 'static;

    /// Apply one input before simulation. Check player and generation here if needed.
    fn apply(&mut self, command: Self::Command);
    /// Advance exactly one step. A new game starts at 1, a restored game
    /// continues one step after the checkpoint.
    fn tick(&mut self, tick: u64);
    /// Build a self-contained view of the room for subscribers.
    fn snapshot(&self) -> Self::Snapshot;
}

#[derive(Clone, Copy, Debug)]
/// Scheduling and queue limits for one room owner. Bound command sizes separately.
pub struct RoomConfig {
    /// First simulation step after this interval. Missed deadlines are skipped,
    /// so stalls slow simulation instead of triggering a burst of catch-up steps.
    pub tick_period: Duration,
    /// Maximum queued command count, independent of command size.
    pub command_capacity: usize,
    /// Bound work per step even if senders keep filling the queue.
    pub max_commands_per_tick: usize,
}

impl Default for RoomConfig {
    fn default() -> Self {
        Self {
            tick_period: Duration::from_millis(50),
            command_capacity: 256,
            max_commands_per_tick: 64,
        }
    }
}

impl RoomConfig {
    /// Check a destination before accepting responsibility for a restored room.
    pub fn validate_at(self, tick: u64) -> io::Result<()> {
        self.schedule(tick).map(|_| ())
    }

    fn schedule(self, tick: u64) -> io::Result<(Instant, u64)> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid room limits");
        if self.tick_period < Duration::from_millis(1)
            || !(1..=Semaphore::MAX_PERMITS).contains(&self.command_capacity)
            || self.max_commands_per_tick == 0
        {
            return Err(invalid());
        }
        // Even at one command per step, all already admitted inputs must fit
        // before the last representable tick. Never wrap a restored tick ID.
        let stop_at = u64::MAX - self.command_capacity as u64;
        if tick >= stop_at {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "insufficient remaining ticks",
            ));
        }
        let first = Instant::now()
            .checked_add(self.tick_period)
            .ok_or_else(invalid)?;
        Ok((first, stop_at))
    }
}

/// Tick 0 is the initial game state before any commands are applied.
#[derive(Debug)]
pub struct Snapshot<S> {
    /// Logical step represented by this view, including the initial or restored step.
    pub tick: u64,
    /// Complete application view after all commands and simulation work for this tick.
    pub state: S,
}

/// A latest-state cursor. All readers share each immutable snapshot.
/// No borrowed watch lock can be held across a network write.
pub struct Subscriber<S>(watch::Receiver<Arc<Snapshot<S>>>);

impl<S> Subscriber<S> {
    /// Read the newest snapshot and mark it seen.
    pub fn latest(&mut self) -> Arc<Snapshot<S>> {
        Arc::clone(&self.0.borrow_and_update())
    }

    /// Wait for a newer snapshot. After the final update, returns None on exit.
    /// Cancelling the wait leaves the cursor unchanged.
    pub async fn changed(&mut self) -> Option<Arc<Snapshot<S>>> {
        self.0.changed().await.ok()?;
        Some(self.latest())
    }
}

/// Cloneable command and subscription handle. Dropping the last handle requests shutdown.
pub struct Room<G: Game> {
    commands: mpsc::Sender<G::Command>,
    snapshots: watch::Receiver<Arc<Snapshot<G::Snapshot>>>,
    stop: watch::Sender<Phase>,
    owner: Id,
    config: RoomConfig,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Running,
    Closing,
    Joined,
}

/// A fully stopped room. There is no running source task, and every old
/// command handle is permanently closed. The game must contain all authoritative
/// state (including member IDs, pending effects, and random generator state).
/// This value intentionally does not implement Clone.
pub struct FrozenRoom<G: Game> {
    tick: u64,
    game: G,
    config: RoomConfig,
}

impl<G: Game> FrozenRoom<G> {
    /// Last published step after draining every admitted command.
    pub fn tick(&self) -> u64 {
        self.tick
    }

    /// Borrow the stopped game to encode authoritative state while retaining rollback capability.
    pub fn game(&self) -> &G {
        &self.game
    }

    /// Consume the stopped owner for transfer. Never start a target until
    /// the coordinator has fenced other owners of this room generation.
    pub fn into_parts(self) -> (u64, G) {
        (self.tick, self.game)
    }

    /// Restart locally after a cancelled move, only if ownership is certain.
    /// Rebind all members to the returned room. The old handles stay closed.
    pub fn resume(self) -> io::Result<(Room<G>, JoinHandle<G>)> {
        Room::spawn_at(self.game, self.tick, self.config)
    }
}

impl<G: Game> Clone for Room<G> {
    fn clone(&self) -> Self {
        Self {
            commands: self.commands.clone(),
            snapshots: self.snapshots.clone(),
            stop: self.stop.clone(),
            owner: self.owner,
            config: self.config,
        }
    }
}

impl<G: Game> Room<G> {
    /// Start inside a Tokio runtime with timers enabled. The owner task returns
    /// the final game on normal exit. Await the task to observe completion or panic.
    pub fn spawn(game: G, config: RoomConfig) -> io::Result<(Self, JoinHandle<G>)> {
        Self::spawn_at(game, 0, config)
    }

    /// Start from state after the given tick. Restoring persistent state
    /// requires the host to verify the room identity, version and ownership.
    pub fn spawn_at(
        mut game: G,
        mut tick: u64,
        config: RoomConfig,
    ) -> io::Result<(Self, JoinHandle<G>)> {
        let (first, stop_at) = config.schedule(tick)?;
        let (commands, mut queue) = mpsc::channel(config.command_capacity);
        let (stop, mut shutdown) = watch::channel(Phase::Running);
        let (publish, snapshots) = watch::channel(Arc::new(Snapshot {
            tick,
            state: game.snapshot(),
        }));
        let owner = tokio::spawn(async move {
            let mut clock = interval_at(first, config.tick_period);
            clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut draining = false;
            loop {
                if tick == stop_at {
                    queue.close();
                    draining = true;
                }
                let limit = if draining {
                    config.max_commands_per_tick
                } else {
                    tokio::select! {
                        // Prefer closure over a simultaneous clock tick so an
                        // empty room cannot advance again during shutdown.
                        biased;
                        _ = shutdown.changed() => {
                            queue.close();
                            draining = true;
                            continue;
                        }
                        // Freeze the input boundary before calling game code.
                        _ = clock.tick() => queue.len().min(config.max_commands_per_tick),
                    }
                };

                for index in 0..limit {
                    match queue.recv().await {
                        Some(command) => game.apply(command),
                        // A closed queue waits for outstanding reservations before EOF.
                        None if index == 0 => return game,
                        None => break,
                    }
                }
                tick += 1;
                game.tick(tick);
                publish.send_replace(Arc::new(Snapshot {
                    tick,
                    state: game.snapshot(),
                }));
            }
        });
        Ok((
            Self {
                commands,
                snapshots,
                stop,
                owner: owner.id(),
                config,
            },
            owner,
        ))
    }

    /// Synchronous admission. Full and Closed return the original command to the caller.
    ///
    /// Success transfers the input to the room. It may wait several steps
    /// behind earlier inputs. To identify the result of this specific command,
    /// include a reply channel in [`Game::Command`] and complete it when the
    /// game resolves the input. Dropping the receiver cannot cancel queued work.
    ///
    /// # Errors
    ///
    /// `Full` means the queue has no space now. `Closed` means this room no
    /// longer accepts inputs. Retrying against the same closed handle cannot
    /// make progress.
    pub fn try_send(&self, command: G::Command) -> Result<(), TrySendError<G::Command>> {
        // Hold the read guard through admission so shutdown cannot overtake a
        // producer between the phase check and enqueue.
        let phase = self.stop.borrow();
        if *phase != Phase::Running {
            return Err(TrySendError::Closed(command));
        }
        self.commands.try_send(command)
    }

    /// Subscribe from the current tick. Call [`Subscriber::latest`] for an
    /// immediate view or [`Subscriber::changed`] to wait for a later publication.
    /// A slow subscriber may skip ticks. A new snapshot can also represent an
    /// empty tick, so its arrival alone cannot confirm a particular command.
    pub fn subscribe(&self) -> Subscriber<G::Snapshot> {
        let mut cursor = self.snapshots.clone();
        cursor.mark_unchanged();
        Subscriber(cursor)
    }

    /// Stop admission. Finish already accepted commands in bounded steps without
    /// waiting for wall-clock deadlines, then exit without an extra empty tick.
    pub fn shutdown(&self) {
        self.stop.send_if_modified(|phase| {
            if *phase != Phase::Running {
                return false;
            }
            *phase = Phase::Closing;
            true
        });
    }

    /// Seal the whole room, flush accepted inputs in tick order and await the
    /// matching owner. The owner handle must not have been joined elsewhere.
    /// Cancelling this wait still stops admission. Retry with the same handle.
    /// A task failure is not a snapshot and must be handled by the host.
    pub async fn freeze(&self, owner: &mut JoinHandle<G>) -> io::Result<FrozenRoom<G>> {
        if self.owner != owner.id() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "different room owner",
            ));
        }
        if *self.stop.borrow() == Phase::Joined {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        self.shutdown();
        let result = owner.await;
        self.stop.send_replace(Phase::Joined);
        Ok(FrozenRoom {
            tick: self.snapshots.borrow().tick,
            game: result.map_err(io::Error::other)?,
            config: self.config,
        })
    }
}
