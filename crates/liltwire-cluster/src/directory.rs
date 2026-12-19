//! Synchronous transitions under the coordinator lock. One monotonic timestamp
//! drives expiry and admission for each request, including a fresh registration.

use super::{Delivery, Failure, Failure::*, Limits, Owner, Reply, Request, Transfer};
use std::collections::{BTreeMap, VecDeque};
use tokio::time::Instant;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) struct Lease {
    node: u64,
    id: u64,
}

struct Node {
    lease: Lease,
    expires: Instant,
    capacity: u32,
    used: u32,
}

struct Room {
    owner: Owner,
    // The public Owner survives expiry. A new registration with the same
    // numeric node ID must still obtain a fresh epoch through recovery.
    holder: Lease,
    inbox: VecDeque<Delivery>,
    // Last accepted sequence for each active source lease.
    seen: BTreeMap<u64, (u64, u64)>,
}

impl Room {
    fn new(owner: Owner, holder: Lease) -> Self {
        Self {
            owner,
            holder,
            inbox: VecDeque::new(),
            seen: BTreeMap::new(),
        }
    }
}

struct Reservation {
    transfer: Transfer,
    target: Lease,
    expires: Instant,
    ready: bool,
}

pub(super) struct Directory {
    limits: Limits,
    epoch: u64,
    serial: u64,
    bytes: usize,
    nodes: BTreeMap<u64, Node>,
    rooms: BTreeMap<u64, Room>,
    pending: BTreeMap<u64, Reservation>,
}

impl Directory {
    pub(super) fn new(limits: Limits) -> Self {
        Self {
            limits,
            epoch: limits.first_epoch - 1,
            serial: 0,
            bytes: 0,
            nodes: BTreeMap::new(),
            rooms: BTreeMap::new(),
            pending: BTreeMap::new(),
        }
    }

    fn epoch(&mut self) -> Result<u64, Failure> {
        if self.epoch == self.limits.last_epoch {
            return Err(Exhausted);
        }
        self.epoch += 1;
        Ok(self.epoch)
    }

    fn serial(&mut self) -> Result<u64, Failure> {
        self.serial = self.serial.checked_add(1).ok_or(Exhausted)?;
        Ok(self.serial)
    }

    // Live room slots remain occupied while the target reserves its slot.
    // Expiry invalidates the exact lease before a node ID can be reused.
    fn expire(&mut self, now: Instant) {
        self.nodes.retain(|_, node| node.expires > now);
        // Keep expired rooms and their mail for inspection. Only the pending
        // destination charge is refundable while the source still owns the room.
        self.pending.retain(|_, p| {
            if !self.nodes.contains_key(&p.transfer.from.node) || now >= p.expires {
                if let Some(node) = self.nodes.get_mut(&p.target.node) {
                    node.used -= 1;
                }
                return false;
            }
            self.nodes.contains_key(&p.target.node)
        });
    }

    fn active(&self, id: u64) -> Result<&Room, Failure> {
        let room = self.rooms.get(&id).ok_or(Missing)?;
        if self.pending.contains_key(&id) {
            return Err(Busy);
        }
        if self.nodes.get(&room.owner.node).map(|n| n.lease) != Some(room.holder) {
            return Err(Expired);
        }
        Ok(room)
    }

    fn verify(&self, owner: Owner, caller: Lease) -> Result<&Room, Failure> {
        let room = self.active(owner.room)?;
        if room.owner != owner || caller != room.holder {
            return Err(Stale);
        }
        Ok(room)
    }

    pub(super) fn apply(
        &mut self,
        expected: Option<u64>,
        session: &mut Option<Lease>,
        deadline: &mut Instant,
        request: Request,
    ) -> Result<Reply, Failure> {
        let now = Instant::now();
        self.expire(now);
        let Some(caller) = *session else {
            let Request::Register(node, capacity) = request else {
                return Err(Invalid);
            };
            if node == 0 || capacity == 0 {
                return Err(Invalid);
            }
            if expected.is_some_and(|id| id != node) {
                return Err(Stale);
            }
            if self.nodes.contains_key(&node) {
                return Err(Duplicate);
            }
            if self.nodes.len() >= self.limits.max_nodes {
                return Err(Busy);
            }
            let lease = Lease {
                node,
                id: self.serial()?,
            };
            *deadline = now + self.limits.lease_duration;
            self.nodes.insert(
                node,
                Node {
                    lease,
                    expires: *deadline,
                    capacity,
                    used: 0,
                },
            );
            *session = Some(lease);
            return Ok(Reply::Done);
        };
        if self.nodes.get(&caller.node).map(|n| n.lease) != Some(caller) {
            return Err(Expired);
        }
        match request {
            Request::Register(..) => return Err(Duplicate),
            Request::Heartbeat => {
                *deadline = now + self.limits.lease_duration;
                self.nodes.get_mut(&caller.node).unwrap().expires = *deadline;
            }
            Request::Assign(room) => {
                if room == 0 {
                    return Err(Invalid);
                }
                if self.rooms.contains_key(&room) {
                    return Err(Duplicate);
                }
                if self.rooms.len() >= self.limits.max_rooms {
                    return Err(Busy);
                }
                // Cross-multiply in u64 to compare u32 fractions exactly.
                // BTreeMap iteration gives the first minimum to the lowest node ID.
                let lease = self
                    .nodes
                    .values()
                    .filter(|node| node.used < node.capacity)
                    .min_by(|a, b| {
                        (u64::from(a.used) * u64::from(b.capacity))
                            .cmp(&(u64::from(b.used) * u64::from(a.capacity)))
                    })
                    .ok_or(Busy)?
                    .lease;
                let owner = Owner {
                    room,
                    node: lease.node,
                    epoch: self.epoch()?,
                };
                self.nodes.get_mut(&lease.node).unwrap().used += 1;
                self.rooms.insert(room, Room::new(owner, lease));
                return Ok(Reply::Owner(owner));
            }
            Request::Lookup(id) => return Ok(Reply::Owner(self.active(id)?.owner)),
            Request::Inspect(id) => {
                return Ok(Reply::Owner(self.rooms.get(&id).ok_or(Missing)?.owner));
            }
            Request::Check(owner) => {
                self.verify(owner, caller)?;
            }
            Request::Release(owner) => {
                if !self.verify(owner, caller)?.inbox.is_empty() {
                    return Err(Busy);
                }
                self.rooms.remove(&owner.room);
                self.nodes.get_mut(&caller.node).unwrap().used -= 1;
            }
            Request::Prepare(from, target) => {
                if !self.verify(from, caller)?.inbox.is_empty() {
                    return Err(Busy);
                }
                if from.node == target {
                    return Err(Invalid);
                }
                let node = self.nodes.get(&target).ok_or(Missing)?;
                if node.used >= node.capacity {
                    return Err(Busy);
                }
                let lease = node.lease;
                let to = Owner {
                    room: from.room,
                    node: target,
                    epoch: self.epoch()?,
                };
                let transfer = Transfer { from, to };
                self.nodes.get_mut(&target).unwrap().used += 1;
                self.pending.insert(
                    from.room,
                    Reservation {
                        transfer,
                        target: lease,
                        expires: now + self.limits.transfer_timeout,
                        ready: false,
                    },
                );
                return Ok(Reply::Transfer(transfer));
            }
            Request::Ready(t) | Request::ValidateTransfer(t) => {
                let pending = self.pending.get_mut(&t.from.room).ok_or(Missing)?;
                if pending.transfer != t || pending.target != caller {
                    return Err(Stale);
                }
                if matches!(request, Request::Ready(_)) {
                    pending.ready = true;
                }
            }
            Request::Commit(t) | Request::Abort(t) => {
                let pending = self.pending.get(&t.from.room).ok_or(Missing)?;
                if pending.transfer != t || caller != self.rooms[&t.from.room].holder {
                    return Err(Stale);
                }
                if matches!(request, Request::Commit(_)) {
                    if !pending.ready {
                        return Err(Busy);
                    }
                    // The destination already paid for its slot in prepare.
                    // Only a commit replaces the generation's deduplication state.
                    self.rooms
                        .insert(t.from.room, Room::new(t.to, pending.target));
                    self.nodes.get_mut(&caller.node).unwrap().used -= 1;
                    self.pending.remove(&t.from.room);
                    return Ok(Reply::Owner(t.to));
                }
                self.nodes.get_mut(&t.to.node).unwrap().used -= 1;
                self.pending.remove(&t.from.room);
            }
            Request::Recover(old) => {
                let room = self.rooms.get(&old.room).ok_or(Missing)?;
                if room.owner != old {
                    return Err(Stale);
                }
                if self
                    .nodes
                    .get(&old.node)
                    .is_some_and(|n| n.lease == room.holder)
                {
                    return Err(Busy);
                }
                let target = &self.nodes[&caller.node];
                if target.used >= target.capacity {
                    return Err(Busy);
                }
                let owner = Owner {
                    room: old.room,
                    node: caller.node,
                    epoch: self.epoch()?,
                };
                let orphan = self
                    .rooms
                    .insert(old.room, Room::new(owner, caller))
                    .unwrap();
                self.bytes -= orphan.inbox.iter().map(|d| d.payload.len()).sum::<usize>();
                self.nodes.get_mut(&caller.node).unwrap().used += 1;
                return Ok(Reply::Owner(owner));
            }
            Request::Send(owner, sequence, payload) => {
                if payload.is_empty() || payload.len() > super::MAX_PAYLOAD || sequence == 0 {
                    return Err(Invalid);
                }
                let room = self.active(owner.room)?;
                if room.owner != owner {
                    return Err(Stale);
                }
                if room
                    .seen
                    .get(&caller.node)
                    .is_some_and(|&(lease, last)| lease == caller.id && sequence <= last)
                {
                    return Ok(Reply::Queued(false));
                }
                if room.inbox.len() >= self.limits.messages_per_room
                    || payload.len() > self.limits.max_queued_bytes - self.bytes
                {
                    return Err(Busy);
                }
                let receipt = self.serial()?;
                let room = self.rooms.get_mut(&owner.room).unwrap();
                // Keep sequence history bounded under node churn without
                // discarding previously accepted deliveries from expired senders.
                if room.seen.len() >= self.limits.max_nodes {
                    room.seen.retain(|node, (lease, _)| {
                        self.nodes.get(node).is_some_and(|n| n.lease.id == *lease)
                    });
                }
                room.seen.insert(caller.node, (caller.id, sequence));
                self.bytes += payload.len();
                room.inbox.push_back(Delivery {
                    sender: caller.node,
                    sender_lease: caller.id,
                    sequence,
                    receipt,
                    payload,
                });
                return Ok(Reply::Queued(true));
            }
            Request::Poll(owner) => {
                return Ok(Reply::Message(
                    self.verify(owner, caller)?.inbox.front().cloned(),
                ));
            }
            Request::Ack(owner, receipt) => {
                let first = self.verify(owner, caller)?.inbox.front().ok_or(Missing)?;
                if first.receipt != receipt {
                    return Err(Stale);
                }
                self.bytes -= first.payload.len();
                self.rooms.get_mut(&owner.room).unwrap().inbox.pop_front();
            }
        }
        Ok(Reply::Done)
    }
}
