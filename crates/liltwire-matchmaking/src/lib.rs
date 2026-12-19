//! One matchmaker per region and realm. Lobby owns capacity and membership,
//! the matchmaker indexes its tickets as indivisible, FIFO-ordered parties.
mod policy;
mod rating;
use liltwire_cluster::{Client, Owner};
use liltwire_game::lobby::Lobby;
pub use policy::RatingPolicy;
pub use rating::{MemoryRatings, Outcome, Rating, RatingStore};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::time::Instant;

pub type Player = (u32, u32, u64);
pub struct MatchRequest {
    pub mode: u32,
    /// Verified players and preferred positions. No rating is accepted here.
    pub members: Vec<(Player, u16)>,
}

struct Party {
    request: MatchRequest,
    joined: Instant,
    expires: Instant,
    elo: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MatchResult {
    pub room: u64,
    pub revision: u64,
    pub members: Vec<Player>,
}

impl MatchResult {
    /// Only the host supplies global room numbers. On an ambiguous failure
    /// retain this match and inspect the same room using a fresh client.
    pub async fn assign(&self, client: &mut Client) -> io::Result<Owner> {
        client.assign(self.room).await
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Status {
    Absent,
    Waiting,
    Matched(u64),
}

pub struct Matchmaker<R> {
    scope: (u32, u32),
    ratings: R,
    policy: RatingPolicy,
    lobby: Lobby,
    parties: Vec<Party>,
    active: BTreeMap<u64, u64>,
    max_rooms: usize,
}

impl<R: RatingStore> Matchmaker<R> {
    pub fn new(
        scope: (u32, u32),
        ratings: R,
        policy: RatingPolicy,
        max_rooms: usize,
        max_waiting: usize,
    ) -> io::Result<Self> {
        policy.validate()?;
        if scope.0 == 0 || scope.1 == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            scope,
            ratings,
            lobby: Lobby::new(max_rooms, max_waiting, policy.positions.len())?,
            policy,
            parties: Vec::new(),
            active: BTreeMap::new(),
            max_rooms,
        })
    }
    /// Access the authoritative store to settle a completed game.
    pub fn ratings(&self) -> &R {
        &self.ratings
    }
    /// Replace the tier and matching policy without changing room capacity.
    pub fn publish(&mut self, next: RatingPolicy) -> io::Result<()> {
        next.validate()?;
        if next.revision <= self.policy.revision
            || next.positions.len() != self.policy.positions.len()
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.policy = next;
        Ok(())
    }
    pub fn status(&self, player: Player) -> Status {
        if (player.0, player.1) != self.scope {
            return Status::Absent;
        }
        if let Some(room) = self.lobby.room_of(player.2)
            && let Some(&global) = self.active.get(&room)
        {
            return Status::Matched(global);
        }
        if self
            .parties
            .iter()
            .any(|p| p.expires > Instant::now() && p.request.members.iter().any(|m| m.0 == player))
        {
            Status::Waiting
        } else {
            Status::Absent
        }
    }
    fn purge(&mut self) {
        let now = Instant::now();
        self.parties.retain(|p| {
            if now < p.expires {
                return true;
            }
            for &(id, _) in &p.request.members {
                self.lobby.cancel(id.2);
            }
            false
        })
    }
    pub fn cancel(&mut self, player: Player) -> bool {
        self.purge();
        let Some(index) = self
            .parties
            .iter()
            .position(|p| p.request.members.iter().any(|m| m.0 == player))
        else {
            return false;
        };
        for (id, _) in self.parties.remove(index).request.members {
            self.lobby.cancel(id.2);
        }
        true
    }
    pub async fn enqueue(&mut self, request: MatchRequest) -> io::Result<()> {
        if request.mode == 0
            || request.members.is_empty()
            || request.members.len() > self.policy.positions.len()
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut sum = 0u64;
        for &(id, _) in &request.members {
            if (id.0, id.1) != self.scope || id.2 == 0 {
                return Err(ErrorKind::InvalidInput.into());
            }
            sum += u64::from(self.ratings.load(id).await?.elo);
        }
        self.purge();
        let joined = Instant::now();
        let expires = joined
            .checked_add(Duration::from_secs(self.policy.expire_seconds.into()))
            .ok_or(ErrorKind::InvalidInput)?;
        for (i, &(id, _)) in request.members.iter().enumerate() {
            if let Err(err) = self.lobby.enqueue(id.2, request.mode) {
                for &(prior, _) in &request.members[..i] {
                    self.lobby.cancel(prior.2);
                }
                return Err(err);
            }
        }
        let elo = (sum / request.members.len() as u64) as u32;
        self.parties.push(Party {
            request,
            joined,
            expires,
            elo,
        });
        Ok(())
    }
    /// Greedy oldest-first selection. A relaxed anchor drops role and score limits.
    pub fn poll(&mut self, mode: u32, global_room: u64) -> io::Result<Option<MatchResult>> {
        if global_room == 0 || mode == 0 || self.active.values().any(|&id| id == global_room) {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.purge();
        let Some(anchor) = self.parties.iter().find(|p| p.request.mode == mode) else {
            return Ok(None);
        };
        let elapsed = anchor.joined.elapsed().as_secs() as u32;
        let relaxed = elapsed >= self.policy.relax_seconds;
        let mut slots = self.policy.positions.clone();
        let mut available = Vec::with_capacity(slots.len());
        let mut selected = Vec::new();
        let mut players = Vec::new();
        for (index, p) in self.parties.iter().enumerate() {
            if p.request.mode != mode || p.request.members.len() > slots.len() {
                continue;
            }
            if !relaxed && anchor.elo.abs_diff(p.elo) > self.policy.gap(elapsed) {
                continue;
            }
            available.clone_from(&slots);
            for &(_, position) in &p.request.members {
                let Some(i) = available.iter().position(|&s| relaxed || s == position) else {
                    break;
                };
                available.swap_remove(i);
            }
            if slots.len() - available.len() != p.request.members.len() {
                continue;
            }
            std::mem::swap(&mut slots, &mut available);
            selected.push(index);
            players.extend(p.request.members.iter().map(|m| m.0));
            if slots.is_empty() {
                break;
            }
        }
        if !slots.is_empty() {
            return Ok(None);
        }
        if self.lobby.room_count() >= self.max_rooms {
            return Err(ErrorKind::WouldBlock.into());
        }
        // No await here. Reserve only after checking capacity. Selected players
        // become a private group in mode zero, leaving other tickets untouched.
        for &(_, _, user) in &players {
            self.lobby.cancel(user);
        }
        for &i in selected.iter().rev() {
            self.parties.remove(i);
        }
        let local = self.bind(&players).inspect_err(|_| {
            for &(_, _, id) in &players {
                self.lobby.cancel(id);
            }
        })?;
        self.active.insert(local, global_room);
        Ok(Some(MatchResult {
            room: global_room,
            members: players,
            revision: self.policy.revision,
        }))
    }
    fn bind(&mut self, players: &[Player]) -> io::Result<u64> {
        for &(_, _, user) in players {
            self.lobby.enqueue(user, 0)?;
        }
        self.lobby
            .match_room(0)?
            .ok_or(ErrorKind::InvalidData.into())
    }
    /// Close after the authoritative owner has released the global room.
    pub fn close(&mut self, global_room: u64) -> io::Result<()> {
        let (&local, _) = self
            .active
            .iter()
            .find(|&(_, id)| *id == global_room)
            .ok_or(ErrorKind::NotFound)?;
        self.lobby.close(local)?;
        self.active.remove(&local);
        Ok(())
    }
}
