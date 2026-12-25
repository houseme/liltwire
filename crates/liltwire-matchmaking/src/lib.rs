//! One matchmaker per region and realm. Lobby owns capacity and membership,
//! the matchmaker indexes its tickets as indivisible, FIFO-ordered parties.
mod durable;
mod policy;
pub use durable::DurableQueue;
mod rating;
use liltwire_cluster::{Client, Owner};
use liltwire_game::lobby::Lobby;
pub use policy::RatingPolicy;
pub use rating::{MemoryRatings, Outcome, Rating, RatingStore};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::time::Instant;

/// Region, realm and player number from trusted membership.
pub type Player = (u32, u32, u64);
/// An indivisible party joining one queue.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MatchRequest {
    /// Nonzero game mode shared by every member.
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

/// A committed roster awaiting host placement.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MatchResult {
    /// Unique room number supplied by the host.
    pub room: u64,
    /// Rating policy used to select this group.
    pub revision: u64,
    /// Players in seat assignment order.
    pub members: Vec<Player>,
}

impl MatchResult {
    /// Only the host supplies global room numbers. On an ambiguous failure
    /// retain this match and inspect the same room using a fresh client.
    pub async fn assign(&self, client: &mut Client) -> io::Result<Owner> {
        client.assign(self.room).await
    }
}

/// Membership observed at query time.
#[derive(Debug, PartialEq, Eq)]
pub enum Status {
    /// No active queue ticket or room.
    Absent,
    /// Queued in a live party.
    Waiting,
    /// Seated in the given global room.
    Matched(u64),
}

/// Single-writer matching queue for one region and realm.
pub struct Matchmaker<R> {
    scope: (u32, u32),
    ratings: R,
    policy: RatingPolicy,
    seats: BTreeMap<u16, u128>,
    lobby: Lobby,
    parties: VecDeque<Party>,
    active: BTreeMap<u64, u64>,
    global_to_local: BTreeMap<u64, u64>,
    next_expiry: Option<Instant>,
}

impl<R: RatingStore> Matchmaker<R> {
    // Called only after validation (at most 128 seats). Each set bit is
    // one occurrence, so repeated roles do not require a linear scan.
    fn index_seats(policy: &RatingPolicy) -> BTreeMap<u16, u128> {
        let mut seats = BTreeMap::new();
        for (i, &role) in policy.positions.iter().enumerate() {
            *seats.entry(role).or_default() |= 1u128 << i;
        }
        seats
    }

    /// Validate capacity and policy before accepting any players.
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
            seats: Self::index_seats(&policy),
            policy,
            parties: VecDeque::new(),
            active: BTreeMap::new(),
            global_to_local: BTreeMap::new(),
            next_expiry: None,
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
        self.seats = Self::index_seats(&next);
        self.policy = next;
        Ok(())
    }
    /// Read membership without renewing or consuming a ticket.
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
        // Cancellation may leave an earlier bound. Changing the policy can
        // also give a newly arrived party the earliest deadline.
        if self.next_expiry.is_none_or(|expiry| now < expiry) {
            return;
        }
        self.next_expiry = None;
        self.parties.retain(|p| {
            if now < p.expires {
                self.next_expiry =
                    Some(self.next_expiry.map_or(p.expires, |old| old.min(p.expires)));
                return true;
            }
            for &(id, _) in &p.request.members {
                self.lobby.cancel(id.2);
            }
            false
        })
    }
    /// Cancel the entire waiting party containing this character.
    pub fn cancel(&mut self, player: Player) -> bool {
        self.purge();
        let Some(index) = self
            .parties
            .iter()
            .position(|p| p.request.members.iter().any(|m| m.0 == player))
        else {
            return false;
        };
        let party = self.parties.remove(index).expect("index from this queue");
        for (id, _) in party.request.members {
            self.lobby.cancel(id.2);
        }
        true
    }
    /// Load authoritative ratings and admit all members or roll back the party.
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
        self.next_expiry = Some(self.next_expiry.map_or(expires, |old| old.min(expires)));
        self.parties.push_back(Party {
            request,
            joined,
            expires,
            elo,
        });
        Ok(())
    }
    /// Greedy oldest-first selection. A relaxed anchor drops role and score limits.
    pub fn poll(&mut self, mode: u32, global_room: u64) -> io::Result<Option<MatchResult>> {
        if global_room == 0 || mode == 0 || self.global_to_local.contains_key(&global_room) {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.purge();
        self.select(mode, global_room, None)
    }

    fn select(
        &mut self,
        mode: u32,
        global_room: u64,
        waited: Option<u32>,
    ) -> io::Result<Option<MatchResult>> {
        let Some(anchor) = self.parties.iter().find(|p| p.request.mode == mode) else {
            return Ok(None);
        };
        let elapsed = waited.unwrap_or_else(|| anchor.joined.elapsed().as_secs() as u32);
        let relaxed = elapsed >= self.policy.relax_seconds;
        let capacity = self.policy.positions.len();
        let mut occupied = 0u128;
        let gap = self.policy.gap(elapsed);
        let mut prefix = 0;
        let mut scattered = Vec::new();
        let mut players = Vec::new();
        'parties: for (index, p) in self.parties.iter().enumerate() {
            if p.request.mode != mode || p.request.members.len() > capacity - players.len() {
                continue;
            }
            if !relaxed {
                if anchor.elo.abs_diff(p.elo) > gap {
                    continue;
                }
                // Commit the tentative seats only if every party member fits.
                let mut proposed = occupied;
                for (_, position) in &p.request.members {
                    let free = self.seats.get(position).copied().unwrap_or(0) & !proposed;
                    if free == 0 {
                        continue 'parties;
                    }
                    proposed |= free.isolate_lowest_one();
                }
                occupied = proposed;
            }
            if index == prefix {
                prefix += 1;
            } else {
                scattered.push(index);
            }
            players.extend(p.request.members.iter().map(|m| m.0));
            if players.len() == capacity {
                break;
            }
        }
        if players.len() != capacity {
            return Ok(None);
        }
        let local = self
            .lobby
            .match_selected(mode, players.iter().map(|p| p.2).collect())?;
        // The common FIFO case needs neither an index allocation nor a
        // traversal of unrelated parties. Scattered indices are pre-drain.
        self.parties.drain(..prefix);
        if !scattered.is_empty() {
            let mut selected = scattered.into_iter().peekable();
            let mut index = prefix;
            self.parties.retain(|_| {
                let keep = selected.next_if_eq(&index).is_none();
                index += 1;
                keep
            });
        }
        self.active.insert(local, global_room);
        self.global_to_local.insert(global_room, local);
        Ok(Some(MatchResult {
            room: global_room,
            members: players,
            revision: self.policy.revision,
        }))
    }
    /// Close after the authoritative owner has released the global room.
    pub fn close(&mut self, global_room: u64) -> io::Result<()> {
        let &local = self
            .global_to_local
            .get(&global_room)
            .ok_or(ErrorKind::NotFound)?;
        self.lobby.close(local)?;
        self.active.remove(&local);
        self.global_to_local.remove(&global_room);
        Ok(())
    }
}
