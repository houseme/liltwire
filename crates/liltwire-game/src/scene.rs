//! Single-owner, tick-driven scene membership. The lobby chooses a roster;
//! the scene owner admits authenticated players and checks their [Seat] before
//! applying game commands. Store seats on the server, never trust a client ID.
//!
//! Call [Scenes::advance_to] at a consistent simulation boundary. Only this
//! logical clock expires reservations, so command replay needs no wall clock.
//! Publish [Scenes::members] through a room snapshot for slow observers. No
//! per-observer queues or background tasks are maintained here.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
};

/// A player binding valid within this directory's lifetime. Its generation is
/// independent of the gateway session generation and cluster ownership epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seat {
    /// Scene that owns this membership.
    pub scene: u64,
    /// Authenticated player bound to the seat.
    pub player: u64,
    /// Incarnation assigned on admission or resume. Keep it on queued inputs.
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Lifecycle state controlling admission, readiness and gameplay.
pub enum Phase {
    /// Roster setup is open and connected players can change readiness.
    Waiting,
    /// The scene accepts gameplay from current online seats.
    Running,
    /// Gameplay has stopped. The host can settle results and release the roster.
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Connection and readiness state of an allocated seat.
pub enum Presence {
    /// Connected but not marked ready.
    Online,
    /// Connected and prepared to start the scene.
    Ready,
    /// The seat counts towards capacity until this tick, exclusive.
    Offline {
        /// First tick at which advancing the scene clock releases the reservation.
        until: u64,
    },
}

struct Scene {
    capacity: usize,
    min_ready: usize,
    phase: Phase,
    players: BTreeSet<u64>,
}

/// At most one seat and one pending expiry per player across all scenes.
pub struct Scenes {
    max_scenes: usize,
    max_players: usize,
    grace_ticks: u64,
    tick: u64,
    generation: u64,
    scenes: BTreeMap<u64, Scene>,
    players: BTreeMap<u64, (Seat, Presence)>,
    deadlines: BTreeSet<(u64, u64)>,
}

impl Scenes {
    /// Set positive scene and player limits and the reconnect grace period in logical ticks.
    pub fn new(max_scenes: usize, max_players: usize, grace_ticks: u64) -> io::Result<Self> {
        if max_scenes == 0 || max_players == 0 || grace_ticks == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            max_scenes,
            max_players,
            grace_ticks,
            tick: 0,
            generation: 0,
            scenes: BTreeMap::new(),
            players: BTreeMap::new(),
            deadlines: BTreeSet::new(),
        })
    }

    /// Allocate a waiting scene. All participants must be ready at start,
    /// even when the number of participants exceeds the minimum.
    pub fn create(&mut self, scene: u64, capacity: usize, min_ready: usize) -> io::Result<()> {
        if scene == 0 || min_ready == 0 || min_ready > capacity || capacity > self.max_players {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.scenes.contains_key(&scene) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if self.scenes.len() == self.max_scenes {
            return Err(ErrorKind::WouldBlock.into());
        }
        self.scenes.insert(
            scene,
            Scene {
                capacity,
                min_ready,
                phase: Phase::Waiting,
                players: BTreeSet::new(),
            },
        );
        Ok(())
    }

    /// Look up a scene's lifecycle phase without changing its roster.
    pub fn phase(&self, scene: u64) -> Option<Phase> {
        self.scenes.get(&scene).map(|s| s.phase)
    }

    /// Look up a binding for host bookkeeping. Never refresh the seat on
    /// an already queued command, which must retain its original generation.
    pub fn seat(&self, player: u64) -> Option<Seat> {
        self.players.get(&player).map(|entry| entry.0)
    }

    /// Complete roster including reservations, in player ID order.
    pub fn members(
        &self,
        scene: u64,
    ) -> io::Result<impl ExactSizeIterator<Item = (Seat, Presence)> + '_> {
        let scene = self.scenes.get(&scene).ok_or(ErrorKind::NotFound)?;
        Ok(scene.players.iter().map(|id| self.players[id]))
    }

    fn presence(&self, seat: Seat) -> io::Result<Presence> {
        let &(current, presence) = self.players.get(&seat.player).ok_or(ErrorKind::NotFound)?;
        if seat != current {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(presence)
    }

    fn online(&self, seat: Seat) -> io::Result<()> {
        if matches!(self.presence(seat)?, Presence::Offline { .. }) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    /// Reject stale, offline and out-of-round commands.
    pub fn check(&self, seat: Seat) -> io::Result<()> {
        self.online(seat)?;
        if self.phase(seat.scene) != Some(Phase::Running) {
            return Err(ErrorKind::WouldBlock.into());
        }
        Ok(())
    }

    fn next_seat(&mut self, scene: u64, player: u64) -> io::Result<Seat> {
        // Keep one counter across scenes so closing and reusing a scene ID
        // cannot make a delayed command valid for a later round.
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("scene generations exhausted"))?;
        Ok(Seat {
            scene,
            player,
            generation: self.generation,
        })
    }

    fn admit(&mut self, scene: u64, player: u64) -> io::Result<Seat> {
        let target = self.scenes.get(&scene).ok_or(ErrorKind::NotFound)?;
        if target.phase != Phase::Waiting || target.players.len() == target.capacity {
            return Err(ErrorKind::WouldBlock.into());
        }
        // Validate all fallible conditions before changing either roster.
        let seat = self.next_seat(scene, player)?;
        if let Some((old, _)) = self.players.insert(player, (seat, Presence::Online)) {
            self.scenes
                .get_mut(&old.scene)
                .expect("source scene")
                .players
                .remove(&player);
        }
        self.scenes
            .get_mut(&scene)
            .expect("target scene")
            .players
            .insert(player);
        Ok(seat)
    }

    /// Admit an unassigned player to an eligible scene and issue a fresh generation.
    pub fn join(&mut self, scene: u64, player: u64) -> io::Result<Seat> {
        if player == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.players.contains_key(&player) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if self.players.len() == self.max_players {
            return Err(ErrorKind::WouldBlock.into());
        }
        self.admit(scene, player)
    }

    /// Move to a waiting scene atomically, clearing readiness. The host decides
    /// whether a departure from the current round is permitted by its rules.
    /// The source keeps its phase even if the last player moves away.
    pub fn transfer(&mut self, seat: Seat, target: u64) -> io::Result<Seat> {
        self.online(seat)?;
        if seat.scene == target {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.admit(target, seat.player)
    }

    /// Update an online seat's readiness while its scene is waiting.
    pub fn set_ready(&mut self, seat: Seat, ready: bool) -> io::Result<()> {
        self.online(seat)?;
        if self.phase(seat.scene) != Some(Phase::Waiting) {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.players.get_mut(&seat.player).expect("online player").1 = if ready {
            Presence::Ready
        } else {
            Presence::Online
        };
        Ok(())
    }

    /// Begin gameplay only when the minimum roster is present and every member is ready.
    pub fn start(&mut self, scene: u64) -> io::Result<()> {
        let scene = self.scenes.get_mut(&scene).ok_or(ErrorKind::NotFound)?;
        if scene.phase != Phase::Waiting {
            return Err(ErrorKind::InvalidInput.into());
        }
        if scene.players.len() < scene.min_ready
            || scene
                .players
                .iter()
                .any(|id| self.players[id].1 != Presence::Ready)
        {
            return Err(ErrorKind::WouldBlock.into());
        }
        for id in &scene.players {
            self.players.get_mut(id).expect("ready player").1 = Presence::Online;
        }
        scene.phase = Phase::Running;
        Ok(())
    }

    /// Stop accepting game commands. The roster stays available for settlement.
    pub fn finish(&mut self, scene: u64) -> io::Result<()> {
        let scene = self.scenes.get_mut(&scene).ok_or(ErrorKind::NotFound)?;
        if scene.phase != Phase::Running {
            return Err(ErrorKind::InvalidInput.into());
        }
        scene.phase = Phase::Finished;
        Ok(())
    }

    /// A second disconnect cannot extend the original reconnect window.
    pub fn disconnect(&mut self, seat: Seat) -> io::Result<()> {
        self.online(seat)?;
        let until = self
            .tick
            .checked_add(self.grace_ticks)
            .ok_or(ErrorKind::InvalidInput)?;
        self.deadlines.insert((until, seat.player));
        self.players.get_mut(&seat.player).expect("online player").1 = Presence::Offline { until };
        Ok(())
    }

    /// Call after verifying the reconnect credential. Old commands and delayed
    /// disconnects are fenced. A waiting player must confirm readiness again.
    pub fn resume(&mut self, seat: Seat) -> io::Result<Seat> {
        let Presence::Offline { until } = self.presence(seat)? else {
            return Err(ErrorKind::AlreadyExists.into());
        };
        let new = self.next_seat(seat.scene, seat.player)?;
        self.deadlines.remove(&(until, seat.player));
        self.players.insert(seat.player, (new, Presence::Online));
        Ok(new)
    }

    /// Release the exact online seat immediately without a reconnect reservation.
    pub fn leave(&mut self, seat: Seat) -> io::Result<()> {
        self.online(seat)?;
        self.players.remove(&seat.player);
        self.scenes
            .get_mut(&seat.scene)
            .expect("player scene")
            .players
            .remove(&seat.player);
        Ok(())
    }

    /// Release reservations in (deadline, player ID) order. Equal ticks are
    /// idempotent. Expiry never implicitly starts or ends a round.
    pub fn advance_to(&mut self, tick: u64) -> io::Result<Vec<Seat>> {
        if tick < self.tick {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.tick = tick;
        let mut expired = Vec::new();
        while let Some(&(deadline, id)) = self.deadlines.first() {
            if deadline > tick {
                break;
            }
            self.deadlines.pop_first();
            let (seat, _) = self.players.remove(&id).expect("reserved player");
            self.scenes
                .get_mut(&seat.scene)
                .expect("player scene")
                .players
                .remove(&id);
            expired.push(seat);
        }
        Ok(expired)
    }

    /// Cancel a waiting scene or dispose of a finished one. A running scene
    /// needs explicit finish first. Even an empty scene persists until closed.
    pub fn close(&mut self, scene: u64) -> io::Result<Vec<Seat>> {
        if self.phase(scene) == Some(Phase::Running) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let scene = self.scenes.remove(&scene).ok_or(ErrorKind::NotFound)?;
        let mut removed = Vec::with_capacity(scene.players.len());
        for id in scene.players {
            let (seat, presence) = self.players.remove(&id).expect("scene member");
            if let Presence::Offline { until } = presence {
                self.deadlines.remove(&(until, id));
            }
            removed.push(seat);
        }
        Ok(removed)
    }
}
