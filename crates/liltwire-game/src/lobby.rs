//! Single-owner matchmaking and room membership. Each player is either
//! waiting in one mode, assigned to one room, or absent. Room IDs are local
//! to this lobby's lifetime. Authenticate players before admitting them.
//!
//! A match is committed only when all seats and a room are available. If
//! starting the simulation fails, close the room to release all players.

use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
};

pub struct Lobby {
    max_rooms: usize,
    max_waiting: usize,
    room_capacity: usize,
    // Tickets allow cancellation without scanning a queue or leaving tombstones.
    next_ticket: u64,
    waiting: BTreeMap<u64, (u32, u64)>,
    queues: BTreeMap<u32, BTreeMap<u64, u64>>,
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
            next_room: 0,
            rooms: BTreeMap::new(),
            assigned: BTreeMap::new(),
        })
    }

    pub fn waiting_count(&self) -> usize {
        self.waiting.len()
    }

    pub fn room_count(&self) -> usize {
        self.rooms.len()
    }

    pub fn members(&self, room: u64) -> Option<&[u64]> {
        self.rooms.get(&room).map(Vec::as_slice)
    }

    pub fn room_of(&self, player: u64) -> Option<u64> {
        self.assigned.get(&player).copied()
    }

    fn check_available(&self, player: u64) -> io::Result<()> {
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

    pub fn enqueue(&mut self, player: u64, mode: u32) -> io::Result<()> {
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
        self.waiting.insert(player, (mode, self.next_ticket));
        Ok(())
    }

    /// Cancellation after assignment cannot evict a matched player.
    pub fn cancel(&mut self, player: u64) -> bool {
        let Some((mode, ticket)) = self.waiting.remove(&player) else {
            return false;
        };
        let queue = self.queues.get_mut(&mode).expect("indexed queue");
        queue.remove(&ticket);
        if queue.is_empty() {
            self.queues.remove(&mode);
        }
        true
    }

    /// Take the oldest full group of one mode. None means too few players.
    /// WouldBlock leaves all tickets in place until a room is released.
    pub fn match_room(&mut self, mode: u32) -> io::Result<Option<u64>> {
        if self
            .queues
            .get(&mode)
            .is_none_or(|q| q.len() < self.room_capacity)
        {
            return Ok(None);
        }
        let room = self.allocate_room()?;
        let queue = self.queues.get_mut(&mode).expect("ready queue");
        let mut members = Vec::with_capacity(self.room_capacity);
        for _ in 0..self.room_capacity {
            let (_, player) = queue.pop_first().expect("full group");
            self.waiting.remove(&player);
            self.assigned.insert(player, room);
            members.push(player);
        }
        if queue.is_empty() {
            self.queues.remove(&mode);
        }
        self.rooms.insert(room, members);
        Ok(Some(room))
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
