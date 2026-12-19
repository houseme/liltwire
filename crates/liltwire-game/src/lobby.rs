//! Single-owner matchmaking and room membership. Each player is either
//! waiting in one mode, assigned to one room, or absent. Room IDs are local
//! to this lobby's lifetime. Authenticate players before admitting them.
//!
//! A match is committed only when all seats and a room are available. If
//! starting the simulation fails, close the room to release all players.
//! Timed tickets expire on Tokio's monotonic clock. Admission, matchmaking
//! and cancellation reclaim expired tickets without a background task.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::time::Instant;

struct Ticket {
    mode: u32,
    number: u64,
    deadline: Option<Instant>,
}

/// Single-owner queue and roster directory with a shared limit across matchmaking modes.
pub struct Lobby {
    max_rooms: usize,
    max_waiting: usize,
    room_capacity: usize,
    // Tickets allow cancellation without scanning a queue or leaving tombstones.
    next_ticket: u64,
    waiting: BTreeMap<u64, Ticket>,
    queues: BTreeMap<u32, BTreeMap<u64, u64>>,
    // A player holds at most one ticket, even across modes.
    deadlines: BTreeSet<(Instant, u64)>,
    next_room: u64,
    rooms: BTreeMap<u64, Vec<u64>>,
    assigned: BTreeMap<u64, u64>,
}

impl Lobby {
    /// The queue limit applies across modes and must fit at least one match.
    pub fn new(max_rooms: usize, max_waiting: usize, room_capacity: usize) -> io::Result<Self> {
        if max_rooms == 0 || room_capacity == 0 || room_capacity > max_waiting {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid lobby limits",
            ));
        }
        Ok(Self {
            max_rooms,
            max_waiting,
            room_capacity,
            next_ticket: 0,
            waiting: BTreeMap::new(),
            queues: BTreeMap::new(),
            deadlines: BTreeSet::new(),
            next_room: 0,
            rooms: BTreeMap::new(),
            assigned: BTreeMap::new(),
        })
    }

    /// Count live tickets, excluding expired entries awaiting cleanup.
    pub fn waiting_count(&self) -> usize {
        if self.deadlines.is_empty() {
            return self.waiting.len();
        }
        let expired = self.deadlines.range(..=(Instant::now(), u64::MAX)).count();
        self.waiting.len() - expired
    }

    /// Reclaim tickets whose deadlines have been reached, returning the number
    /// removed by this call. The host can call this while the lobby is idle.
    pub fn purge_expired(&mut self) -> usize {
        if self.deadlines.is_empty() {
            return 0;
        }
        let before = self.waiting.len();
        let now = Instant::now();
        while let Some(&(deadline, player)) = self.deadlines.first() {
            if deadline > now {
                break;
            }
            self.remove_waiter(player);
        }
        before - self.waiting.len()
    }

    /// Count allocated rooms, including private rooms that have not filled yet.
    pub fn room_count(&self) -> usize {
        self.rooms.len()
    }

    /// Borrow the current roster in admission order, or None for a released room.
    pub fn members(&self, room: u64) -> Option<&[u64]> {
        self.rooms.get(&room).map(Vec::as_slice)
    }

    /// Return the current assignment. Waiting and absent players have no room.
    pub fn room_of(&self, player: u64) -> Option<u64> {
        self.assigned.get(&player).copied()
    }

    fn check_available(&mut self, player: u64) -> io::Result<()> {
        self.purge_expired();
        if player == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.waiting.contains_key(&player) || self.assigned.contains_key(&player) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        Ok(())
    }

    fn allocate_room(&mut self) -> io::Result<u64> {
        if self.rooms.len() >= self.max_rooms {
            return Err(io::Error::new(ErrorKind::WouldBlock, "room limit reached"));
        }
        self.next_room = self
            .next_room
            .checked_add(1)
            .ok_or_else(|| io::Error::other("room IDs exhausted"))?;
        Ok(self.next_room)
    }

    /// Create a room directly, e.g. for a private party.
    pub fn create(&mut self, player: u64) -> io::Result<u64> {
        self.check_available(player)?;
        let room = self.allocate_room()?;
        self.rooms.insert(room, vec![player]);
        self.assigned.insert(player, room);
        Ok(room)
    }

    /// The host decides whether joining a particular running game is allowed.
    pub fn join(&mut self, room: u64, player: u64) -> io::Result<()> {
        self.check_available(player)?;
        let members = self.rooms.get_mut(&room).ok_or(ErrorKind::NotFound)?;
        if members.len() >= self.room_capacity {
            return Err(io::Error::new(ErrorKind::WouldBlock, "room full"));
        }
        members.push(player);
        self.assigned.insert(player, room);
        Ok(())
    }

    /// Wait indefinitely until cancelled or matched.
    pub fn enqueue(&mut self, player: u64, mode: u32) -> io::Result<()> {
        self.enqueue_until(player, mode, None)
    }

    /// Queue a player for up to `timeout`. At the deadline the ticket can
    /// no longer be matched, even if a room was previously unavailable.
    ///
    /// # Errors
    /// Zero or unrepresentable timeouts and zero player IDs return
    /// [`ErrorKind::InvalidInput`]. An occupied player returns
    /// [`ErrorKind::AlreadyExists`], a full queue [`ErrorKind::WouldBlock`].
    pub fn enqueue_with_timeout(
        &mut self,
        player: u64,
        mode: u32,
        timeout: Duration,
    ) -> io::Result<()> {
        if timeout.is_zero() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(ErrorKind::InvalidInput)?;
        self.enqueue_until(player, mode, Some(deadline))
    }

    fn enqueue_until(
        &mut self,
        player: u64,
        mode: u32,
        deadline: Option<Instant>,
    ) -> io::Result<()> {
        self.check_available(player)?;
        if self.waiting.len() >= self.max_waiting {
            return Err(io::Error::new(ErrorKind::WouldBlock, "match queue full"));
        }
        self.next_ticket = self
            .next_ticket
            .checked_add(1)
            .ok_or_else(|| io::Error::other("queue tickets exhausted"))?;
        self.queues
            .entry(mode)
            .or_default()
            .insert(self.next_ticket, player);
        self.waiting.insert(
            player,
            Ticket {
                mode,
                number: self.next_ticket,
                deadline,
            },
        );
        if let Some(deadline) = deadline {
            self.deadlines.insert((deadline, player));
        }
        Ok(())
    }

    /// Return false for an absent, expired or already matched player.
    pub fn cancel(&mut self, player: u64) -> bool {
        self.purge_expired();
        self.remove_waiter(player)
    }

    fn remove_waiter(&mut self, player: u64) -> bool {
        // Every exit path must unlink the original deadline before the same
        // player can requeue, or an old timeout could cancel a new ticket.
        let Some(ticket) = self.waiting.remove(&player) else {
            return false;
        };
        if let Some(deadline) = ticket.deadline {
            self.deadlines.remove(&(deadline, player));
        }
        let queue = self.queues.get_mut(&ticket.mode).expect("indexed queue");
        queue.remove(&ticket.number);
        if queue.is_empty() {
            self.queues.remove(&ticket.mode);
        }
        true
    }

    /// Take the oldest full group of one mode. None means too few players.
    /// WouldBlock leaves all unexpired tickets in place.
    pub fn match_room(&mut self, mode: u32) -> io::Result<Option<u64>> {
        self.purge_expired();
        if self
            .queues
            .get(&mode)
            .is_none_or(|q| q.len() < self.room_capacity)
        {
            return Ok(None);
        }
        let room = self.allocate_room()?;
        let members: Vec<_> = self.queues[&mode]
            .values()
            .take(self.room_capacity)
            .copied()
            .collect();
        self.seat(room, members);
        Ok(Some(room))
    }

    /// Commit a full group chosen by an external matching policy. The player
    /// order becomes the roster order. Every player must still hold a live
    /// ticket in this mode. Invalid groups and capacity failures preserve
    /// all unexpired tickets and their original deadlines.
    pub fn match_selected(&mut self, mode: u32, members: Vec<u64>) -> io::Result<u64> {
        self.purge_expired();
        let mut seen = BTreeSet::new();
        if members.len() != self.room_capacity
            || members.iter().any(|player| {
                !seen.insert(*player)
                    || self
                        .waiting
                        .get(player)
                        .is_none_or(|ticket| ticket.mode != mode)
            })
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let room = self.allocate_room()?;
        self.seat(room, members);
        Ok(room)
    }

    fn seat(&mut self, room: u64, members: Vec<u64>) {
        for &player in &members {
            self.remove_waiter(player);
            self.assigned.insert(player, room);
        }
        self.rooms.insert(room, members);
    }

    /// Require the original room ID to protect newer assignments from a stale
    /// leave event. The last player releases the room.
    pub fn leave(&mut self, room: u64, player: u64) -> io::Result<()> {
        if self.room_of(player) != Some(room) {
            return Err(ErrorKind::NotFound.into());
        }
        let members = self.rooms.get_mut(&room).expect("assigned room");
        members.retain(|&id| id != player);
        self.assigned.remove(&player);
        if members.is_empty() {
            self.rooms.remove(&room);
        }
        Ok(())
    }

    /// Release the entire roster in join order.
    pub fn close(&mut self, room: u64) -> io::Result<Vec<u64>> {
        let members = self.rooms.remove(&room).ok_or(ErrorKind::NotFound)?;
        for player in &members {
            self.assigned.remove(player);
        }
        Ok(members)
    }
}
