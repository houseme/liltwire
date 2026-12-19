//! Process-local authenticated sessions. Use a confidential, authenticated
//! transport for both login credentials and bearer tickets. The host verifies
//! credentials, authorizes the room and limits login attempts. Never log tickets.
//!
//! One registry spans all frontends for a game. A dropped session remains
//! resumable for a bounded grace period. A successful resume immediately rotates
//! the ticket and fences the previous writer, even before TCP detects a disconnect.
//! Registry state and input high-water marks do not survive process restarts.

use crate::{busy, invalid};
use std::{
    collections::{BTreeSet, HashMap},
    io::{self, ErrorKind},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::time::Instant;
use zeroize::Zeroizing;

type Ticket = Zeroizing<[u8; 32]>;

/// Login result from the host. Load the sequence from the authoritative
/// room state, never from the login message. Use zero for a new player.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedPlayer {
    pub player: u64,
    pub last_sequence: u64,
}

fn issue_ticket() -> io::Result<Ticket> {
    let mut bytes = Zeroizing::new([0; 32]);
    getrandom::fill(bytes.as_mut()).map_err(|_| io::Error::other("ticket issuance failed"))?;
    Ok(bytes)
}

fn denied() -> io::Error {
    ErrorKind::PermissionDenied.into()
}

struct Lease {
    player: u64,
    room: u64,
    generation: u64,
    ticket: Ticket,
    // A revoked lease has no right to submit commands. The lock serializes
    // replacement with admission to this player's queue only.
    sequence: Mutex<Option<u64>>,
}

struct Record {
    lease: Arc<Lease>,
    expires: Option<Instant>,
}

#[derive(Default)]
struct State {
    next_generation: u64,
    players: HashMap<u64, Record>,
    // Exactly one entry per disconnected player, none for active players.
    expiry: BTreeSet<(Instant, u64)>,
}

impl State {
    fn expire(&mut self) {
        let now = Instant::now();
        while let Some(&(deadline, player)) = self.expiry.first() {
            if deadline > now {
                break;
            }
            self.expiry.pop_first();
            self.players.remove(&player);
        }
    }

    fn install(
        &mut self,
        player: u64,
        room: u64,
        ticket: Ticket,
        last: u64,
    ) -> io::Result<Arc<Lease>> {
        self.next_generation = self
            .next_generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("session generation exhausted"))?;
        let lease = Arc::new(Lease {
            player,
            room,
            generation: self.next_generation,
            ticket,
            sequence: Mutex::new(Some(last)),
        });
        let previous = self.players.insert(
            player,
            Record {
                lease: lease.clone(),
                expires: None,
            },
        );
        if let Some(deadline) = previous.and_then(|r| r.expires) {
            self.expiry.remove(&(deadline, player));
        }
        Ok(lease)
    }
}

/// Clones share one capacity limit, including disconnected players in grace.
#[derive(Clone)]
pub struct SessionRegistry {
    max_players: usize,
    reconnect_ttl: Duration,
    state: Arc<Mutex<State>>,
}

impl SessionRegistry {
    pub fn new(max_players: usize, reconnect_ttl: Duration) -> io::Result<Self> {
        if max_players == 0
            || reconnect_ttl.is_zero()
            || Instant::now().checked_add(reconnect_ttl).is_none()
        {
            return Err(invalid("invalid player capacity or reconnect grace period"));
        }
        Ok(Self {
            max_players,
            reconnect_ttl,
            state: Arc::new(Mutex::new(State::default())),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("player registry poisoned")
    }

    /// Verify credentials outside the registry lock. The callback must return a
    /// nonzero stable account ID authorized for this nonzero room. Errors are
    /// redacted. A second login cannot silently reset an existing session.
    pub fn login(
        &self,
        credential: &[u8],
        verify: impl FnOnce(&[u8]) -> io::Result<u64>,
        room: u64,
    ) -> io::Result<PlayerSession> {
        self.login_at(
            credential,
            |data| {
                Ok(VerifiedPlayer {
                    player: verify(data)?,
                    last_sequence: 0,
                })
            },
            room,
        )
    }

    /// Authenticate after a room transfer or restart without resetting the
    /// input watermark. Credentials and membership are checked again.
    pub fn login_at(
        &self,
        credential: &[u8],
        verify: impl FnOnce(&[u8]) -> io::Result<VerifiedPlayer>,
        room: u64,
    ) -> io::Result<PlayerSession> {
        if room == 0 {
            return Err(invalid("room id must be nonzero"));
        }
        if credential.is_empty() {
            return Err(denied());
        }
        let VerifiedPlayer {
            player,
            last_sequence,
        } = verify(credential).map_err(|_| denied())?;
        if player == 0 {
            return Err(denied());
        }
        let ticket = issue_ticket()?;
        let mut state = self.lock();
        state.expire();
        if state.players.contains_key(&player) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if state.players.len() >= self.max_players {
            return Err(busy("player capacity exhausted"));
        }
        let lease = state.install(player, room, ticket, last_sequence)?;
        Ok(PlayerSession {
            registry: self.clone(),
            lease,
        })
    }

    /// Redeem a ticket once. Returns the original room and last accepted
    /// sequence with a new generation and ticket. A failed redemption does
    /// not consume a valid ticket or extend the disconnect deadline.
    pub fn resume(&self, player: u64, ticket: &[u8]) -> io::Result<PlayerSession> {
        self.redeem(player, ticket, None)
    }

    /// A backend serving a particular room must check the binding before
    /// taking over a session. A mismatched request leaves the old owner intact.
    pub fn resume_in_room(
        &self,
        player: u64,
        ticket: &[u8],
        room: u64,
    ) -> io::Result<PlayerSession> {
        self.redeem(player, ticket, Some(room))
    }

    fn redeem(&self, player: u64, ticket: &[u8], room: Option<u64>) -> io::Result<PlayerSession> {
        let previous = {
            let mut state = self.lock();
            state.expire();
            state.players.get(&player).ok_or_else(denied)?.lease.clone()
        };
        if !bool::from(previous.ticket.as_slice().ct_eq(ticket))
            || room.is_some_and(|required| required != previous.room)
        {
            return Err(denied());
        }
        let next = issue_ticket()?;
        // Do not hold the registry lock while waiting for a submit to finish.
        let mut old = previous.sequence.lock().map_err(|_| denied())?;
        let last = old.ok_or_else(denied)?;
        let mut state = self.lock();
        state.expire();
        if !state
            .players
            .get(&player)
            .is_some_and(|record| Arc::ptr_eq(&record.lease, &previous))
        {
            return Err(denied());
        }
        let lease = state.install(player, previous.room, next, last)?;
        *old = None;
        Ok(PlayerSession {
            registry: self.clone(),
            lease,
        })
    }
}

/// Unique connection handle. Keep it for the lifetime of the authenticated link.
/// Dropping a replaced handle never changes the current generation.
pub struct PlayerSession {
    registry: SessionRegistry,
    lease: Arc<Lease>,
}

impl PlayerSession {
    pub fn player(&self) -> u64 {
        self.lease.player
    }
    pub fn room(&self) -> u64 {
        self.lease.room
    }
    pub fn generation(&self) -> u64 {
        self.lease.generation
    }
    /// Deliver once over a protected connection; the caller owns any copies.
    pub fn ticket(&self) -> &[u8; 32] {
        &self.lease.ticket
    }
    /// Current admission watermark. Returns zero for a revoked handle.
    pub fn last_sequence(&self) -> u64 {
        self.lease
            .sequence
            .lock()
            .ok()
            .and_then(|s| *s)
            .unwrap_or(0)
    }
    /// Point-in-time check for outbound traffic. Use submit for input fencing.
    pub fn is_current(&self) -> bool {
        self.lease.sequence.lock().is_ok_and(|s| s.is_some())
    }

    /// Admit a strictly increasing positive sequence, allowing gaps. Returns
    /// false for a duplicate or reordered input. The high-water mark advances
    /// only on successful enqueue, not when the simulation applies the command.
    /// Use a short, nonblocking callback that does not reenter this session.
    pub fn submit(&self, seq: u64, enqueue: impl FnOnce() -> io::Result<()>) -> io::Result<bool> {
        let mut current = self.lease.sequence.lock().map_err(|_| denied())?;
        let last = current.as_mut().ok_or_else(denied)?;
        if seq <= *last {
            return Ok(false);
        }
        enqueue()?;
        *last = seq;
        Ok(true)
    }

    /// End the current session without a reconnect grace period.
    pub fn logout(self) {
        let mut state = self.registry.lock();
        if state
            .players
            .get(&self.player())
            .is_some_and(|r| Arc::ptr_eq(&r.lease, &self.lease))
        {
            state.players.remove(&self.player());
        }
    }
}

impl Drop for PlayerSession {
    fn drop(&mut self) {
        let mut state = self.registry.lock();
        let player = self.player();
        let Some(record) = state.players.get_mut(&player) else {
            return;
        };
        if !Arc::ptr_eq(&record.lease, &self.lease) {
            return;
        }
        if let Some(deadline) = Instant::now().checked_add(self.registry.reconnect_ttl) {
            record.expires = Some(deadline);
            state.expiry.insert((deadline, player));
        } else {
            state.players.remove(&player);
        }
    }
}
