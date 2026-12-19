//! Opaque one-use grants bound to this registry. Only a digest is retained.
//! A pending grant occupies its own slot until admission, expiry or revocation.
use super::{PlayerSession, SessionRegistry, Ticket, denied, issue_ticket};
use crate::{busy, invalid};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::time::Instant;

/// Authorized account, routing scope and playable character. Account generation
/// is an issuer-provided revocation version independent of connection generation.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Identity {
    /// Stable account that can own several characters.
    pub account_id: u64,
    /// Region authorized by the login service.
    pub region_id: u32,
    /// Realm within that region.
    pub realm_id: u32,
    /// Character unique within the realm. Used as the session's player key.
    pub user_id: u64,
    /// Account version verified at issuance.
    pub generation: u64,
}

impl Identity {
    /// Validate the identifiers before using this identity for storage or admission.
    /// The issuer must separately authorize the account, scope and character.
    pub fn validate(&self) -> io::Result<()> {
        if self.region_id == 0 || self.realm_id == 0 || self.user_id == 0 || self.account_id == 0 {
            return Err(invalid(
                "identity requires nonzero region, realm, user and account",
            ));
        }
        Ok(())
    }
}

/// Decide how admission handles a second grant for an occupied character.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DuplicateLogin {
    /// Refuse a new login while a writer is connected. A fresh grant may
    /// reclaim this account's disconnected seat during its grace period.
    RejectNew,
    /// Replace the same account's writer, retaining its input watermark.
    KickExisting,
}

/// Settings for one process-local Region and Realm. Both TTLs are whole
/// seconds in 1..=3600. The disconnect grace passed at build time is separate.
#[derive(Clone, Copy, Debug)]
pub struct TicketPolicy {
    /// Nonzero region served by this registry.
    pub region_id: u32,
    /// Nonzero realm served by this registry.
    pub realm_id: u32,
    /// Time for an issued grant to reach admission. Defaults to one minute.
    pub login_ttl: Duration,
    /// Absolute validity of each newly issued reconnect credential.
    pub reconnect_ttl: Duration,
    /// Behavior on a second login. A valid resume always replaces the writer.
    pub duplicate: DuplicateLogin,
    /// Maximum explicit account floors. Floors are never evicted automatically.
    pub max_account_versions: usize,
}

impl Default for TicketPolicy {
    fn default() -> Self {
        Self {
            region_id: 1,
            realm_id: 1,
            login_ttl: Duration::from_secs(60),
            reconnect_ttl: Duration::from_secs(1800),
            duplicate: DuplicateLogin::RejectNew,
            max_account_versions: 65_536,
        }
    }
}

/// One-use bearer secret. Pass to the authenticated client over a protected
/// transport. It deliberately has no Debug or Display implementation.
pub struct LoginTicket(Ticket);

impl LoginTicket {
    /// The credential payload of a login frame. Do not log or persist it.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

#[derive(Clone, Copy)]
struct Grant {
    identity: Identity,
    room: u64,
    last: u64,
    deadline: Instant,
}

#[derive(Default)]
pub(super) struct TicketBook {
    pending: BTreeMap<[u8; 32], Grant>,
    deadlines: BTreeSet<(Instant, [u8; 32])>,
    floors: BTreeMap<u64, u64>,
}

impl TicketBook {
    pub(super) fn expire(&mut self, now: Instant) {
        while let Some(&(at, key)) = self.deadlines.first() {
            if at > now {
                break;
            }
            self.deadlines.pop_first();
            self.pending.remove(&key);
        }
    }

    pub(super) fn permits(&self, id: Identity) -> bool {
        self.floors
            .get(&id.account_id)
            .is_none_or(|&floor| id.generation >= floor)
    }
}

impl SessionRegistry {
    /// Create a registry that disables the credential callback path. Up to
    /// `max_players` pending login grants may coexist with the player seats.
    ///
    /// # Errors
    ///
    /// Rejects zero capacities or scope IDs, invalid disconnect grace and
    /// lifetimes outside the whole-second range required by [TicketPolicy].
    pub fn ticketed(max_players: usize, grace: Duration, policy: TicketPolicy) -> io::Result<Self> {
        if policy.region_id == 0
            || policy.realm_id == 0
            || policy.max_account_versions == 0
            || [policy.login_ttl, policy.reconnect_ttl]
                .iter()
                .any(|ttl| ttl.subsec_nanos() != 0 || !(1..=3600).contains(&ttl.as_secs()))
        {
            return Err(invalid(
                "invalid ticket scope, version capacity or lifetime",
            ));
        }
        let mut registry = Self::new(max_players, grace)?;
        registry.policy = Some(policy);
        Ok(registry)
    }

    /// Grant access after the host has verified credentials, character
    /// ownership, scope and room membership. Supply the last applied input.
    ///
    /// # Errors
    ///
    /// Requires a ticketed registry, a matching scope, nonzero account, room
    /// and character IDs, and an account generation above or at its floor.
    /// A full pending grant table returns [ErrorKind::WouldBlock].
    pub fn issue_login(&self, identity: Identity, room: u64, last: u64) -> io::Result<LoginTicket> {
        let policy = self.policy.ok_or_else(denied)?;
        if room == 0
            || identity.validate().is_err()
            || identity.region_id != policy.region_id
            || identity.realm_id != policy.realm_id
        {
            return Err(denied());
        }
        let token = issue_ticket()?;
        let key = *blake3::hash(token.as_slice()).as_bytes();
        let mut state = self.lock();
        state.expire();
        let book = &mut state.tickets;
        if !book.permits(identity) {
            return Err(denied());
        }
        if book.pending.len() >= self.max_players {
            return Err(busy("pending login capacity exhausted"));
        }
        if book.pending.contains_key(&key) {
            return Err(io::Error::other("login ticket issuance failed"));
        }
        let deadline = Instant::now() + policy.login_ttl;
        book.pending.insert(
            key,
            Grant {
                identity,
                room,
                last,
                deadline,
            },
        );
        book.deadlines.insert((deadline, key));
        Ok(LoginTicket(token))
    }

    /// Verify before routing without granting a seat, consuming a ticket or
    /// extending a deadline. Pass None for login, or the claimed player ID
    /// for reconnect. Returns the identity, a stable replay key and an
    /// absolute expiry for the admission store. Never log the replay key.
    /// The owning World must still redeem the original ticket atomically.
    ///
    /// # Errors
    ///
    /// Rejects mismatched purposes, issuers, rooms and players, expired or
    /// revoked tickets, and registries using a credential callback.
    pub fn inspect_ticket(
        &self,
        ticket: &[u8],
        room: u64,
        reconnect: Option<u64>,
    ) -> io::Result<(Identity, String, SystemTime)> {
        if ticket.len() != 32 || self.policy.is_none() {
            return Err(denied());
        }
        let digest = blake3::hash(ticket);
        let mut state = self.lock();
        state.expire();
        let (id, deadline) = if let Some(player) = reconnect {
            let record = state
                .players
                .get(&player)
                .filter(|r| r.lease.room == room && r.accepts(&digest))
                .ok_or_else(denied)?;
            (
                record.lease.identity.ok_or_else(denied)?,
                record.ticket_expires.ok_or_else(denied)?,
            )
        } else {
            let grant = state
                .tickets
                .pending
                .get(digest.as_bytes())
                .filter(|g| g.room == room)
                .ok_or_else(denied)?;
            (grant.identity, grant.deadline)
        };
        if !state.tickets.permits(id) {
            return Err(denied());
        }
        drop(state);
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(denied());
        }
        let expiry = SystemTime::now()
            .checked_add(remaining)
            .ok_or_else(denied)?;
        Ok((id, digest.to_hex().to_string(), expiry))
    }

    /// Redeem an opaque grant. Capacity, duplicate policy, writer replacement
    /// and grant consumption share a commit point. Rejection leaves a valid
    /// grant available for retry until its original deadline.
    ///
    /// # Errors
    ///
    /// A missing, expired or mismatched grant returns [ErrorKind::PermissionDenied].
    /// A conflicting seat can return [ErrorKind::AlreadyExists]. A full registry
    /// returns [ErrorKind::WouldBlock] when a new seat is required.
    pub fn login_ticket(&self, ticket: &[u8], room: u64) -> io::Result<PlayerSession> {
        let policy = self.policy.ok_or_else(denied)?;
        if ticket.len() != 32 {
            return Err(denied());
        }
        let key = *blake3::hash(ticket).as_bytes();
        let (grant, previous) = {
            let mut state = self.lock();
            state.expire();
            let grant = *state
                .tickets
                .pending
                .get(&key)
                .filter(|g| g.room == room)
                .ok_or_else(denied)?;
            let previous = state.players.get(&grant.identity.user_id);
            if let Some(record) = previous {
                let old = &record.lease;
                let id = old.identity.ok_or_else(denied)?;
                if old.room != room
                    || id.account_id != grant.identity.account_id
                    || id.generation > grant.identity.generation
                {
                    return Err(denied());
                }
                if record.expires.is_none() && policy.duplicate == DuplicateLogin::RejectNew {
                    return Err(ErrorKind::AlreadyExists.into());
                }
            }
            (grant, previous.map(|r| r.lease.clone()))
        };
        let next = issue_ticket()?;
        // Enqueue holds only the player's lock. Never wait for it while
        // holding the registry lock. Recheck both records after reacquiring.
        let mut writer = previous
            .as_ref()
            .map(|old| old.sequence.lock().map_err(|_| denied()))
            .transpose()?;
        let mut state = self.lock();
        state.expire();
        if !state.tickets.pending.contains_key(&key) {
            return Err(denied());
        }
        let player = grant.identity.user_id;
        let mut last = grant.last;
        if let Some(current) = state.players.get(&player) {
            if !previous
                .as_ref()
                .is_some_and(|old| Arc::ptr_eq(&current.lease, old))
            {
                return Err(ErrorKind::AlreadyExists.into());
            }
            last = last.max(writer.as_deref().copied().flatten().ok_or_else(denied)?);
        } else if state.players.len() >= self.max_players {
            return Err(busy("player capacity exhausted"));
        }
        let session = state.install(self, player, room, Some(grant.identity), last, next)?;
        state.tickets.pending.remove(&key);
        state.tickets.deadlines.remove(&(grant.deadline, key));
        if let Some(old) = writer.as_mut() {
            **old = None;
        }
        drop(state);
        drop(writer);
        if let Some(old) = previous {
            old.revoked.cancel();
        }
        Ok(session)
    }

    /// Raise an account's minimum allowed version and fence older grants,
    /// live writers and disconnected seats. Returns the number of removed
    /// seats. Persist and reload floors in the host before accepting traffic.
    ///
    /// # Errors
    ///
    /// Requires a nonzero account and a ticketed registry. Adding a new
    /// account floor at the configured limit returns [ErrorKind::WouldBlock].
    pub fn revoke_before(&self, account_id: u64, generation: u64) -> io::Result<usize> {
        let policy = self.policy.ok_or_else(denied)?;
        if account_id == 0 {
            return Err(invalid("zero account id"));
        }
        if generation == 0 {
            return Ok(0);
        }
        let stale = |id: Identity| id.account_id == account_id && id.generation < generation;
        let leases: Vec<_> = {
            let mut state = self.lock();
            state.expire();
            let book = &mut state.tickets;
            if let Some(floor) = book.floors.get(&account_id) {
                if generation <= *floor {
                    return Ok(0);
                }
            } else if book.floors.len() >= policy.max_account_versions {
                return Err(busy("account version capacity exhausted"));
            }
            book.floors.insert(account_id, generation);
            book.pending.retain(|key, grant| {
                if stale(grant.identity) {
                    book.deadlines.remove(&(grant.deadline, *key));
                    false
                } else {
                    true
                }
            });
            state
                .players
                .values()
                .filter(|r| r.lease.identity.is_some_and(stale))
                .map(|r| r.lease.clone())
                .collect()
        };
        let mut removed = 0;
        for lease in leases {
            let mut writer = lease
                .sequence
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            *writer = None;
            let mut state = self.lock();
            if state
                .players
                .get(&lease.player)
                .is_some_and(|r| Arc::ptr_eq(&r.lease, &lease))
            {
                if let Some(at) = state.players.remove(&lease.player).and_then(|r| r.expires) {
                    state.expiry.remove(&(at, lease.player));
                }
                removed += 1;
            }
            drop(state);
            drop(writer);
            lease.revoked.cancel();
        }
        Ok(removed)
    }
}

impl PlayerSession {
    /// Absolute lifetime at issuance. Legacy reconnects use disconnect grace only.
    pub fn ticket_ttl(&self) -> Option<Duration> {
        self.registry.policy.map(|p| p.reconnect_ttl)
    }

    /// Consume the current reconnect credential and rotate it in place. The
    /// writer, input watermark and online presence stay unchanged. Returns
    /// whole seconds of validity. An expired ticket never ends a live session.
    /// Deliver the new secret from [Self::ticket] before discarding the reply.
    ///
    /// # Errors
    ///
    /// Rejects expired or mismatched credentials, replaced writers and
    /// registries that have no absolute reconnect lifetime.
    pub fn renew_ticket(&mut self, presented: &[u8]) -> io::Result<u32> {
        let ttl = self.ticket_ttl().ok_or_else(denied)?;
        if presented.len() != 32 {
            return Err(denied());
        }
        let next = issue_ticket()?;
        let mut state = self.registry.lock();
        if !state.tickets.permits(self.identity().ok_or_else(denied)?) {
            return Err(denied());
        }
        let record = state.players.get_mut(&self.player()).ok_or_else(denied)?;
        if !Arc::ptr_eq(&record.lease, &self.lease) || !record.accepts(&blake3::hash(presented)) {
            return Err(denied());
        }
        record.ticket_hash = blake3::hash(next.as_slice());
        record.ticket_expires = Some(Instant::now() + ttl);
        self.ticket = next;
        Ok(ttl.as_secs() as u32)
    }
}
