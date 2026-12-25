//! Ticket and roster recovery for a single authoritative matching scope.
use super::{
    Client, MatchRequest, MatchResult, Matchmaker, MemoryRatings, Owner, Party, Player,
    RatingPolicy, RatingStore,
};
use liltwire_profile::Store;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind::*},
};
use tokio::time::Instant;

#[derive(Serialize, Deserialize)]
struct Ticket {
    request: MatchRequest,
    joined: u64,
    expires: u64,
    elo: u32,
}
#[derive(Serialize, Deserialize)]
struct Intent {
    mode: u32,
    result: MatchResult,
    placed: bool,
}
#[derive(Default, Serialize, Deserialize)]
struct Queue {
    policy: Option<RatingPolicy>,
    clock: u64,
    last_ticket: u64,
    last_room: u64,
    tickets: BTreeMap<u64, Ticket>,
    rooms: BTreeMap<u64, Intent>,
}
impl Queue {
    fn expire(&mut self, now: u64) -> io::Result<()> {
        if now < self.clock {
            return Err(InvalidInput.into());
        }
        self.clock = now;
        self.tickets.retain(|_, t| t.expires > now);
        Ok(())
    }
}

/// Recoverable queue per region and realm. All replicas share one CAS namespace.
/// Use strictly increasing, globally reserved room numbers, positive increasing
/// ticket IDs and synchronized Unix seconds. Persist before acknowledging.
#[derive(Clone)]
pub struct DurableQueue {
    store: Store,
    key: String,
    scope: (u32, u32),
    policy: RatingPolicy,
    rooms: usize,
    waiting: usize,
}

impl DurableQueue {
    /// Reopen with the same policy. Drain the previous scope before replacing it.
    pub fn new(
        store: Store,
        scope: (u32, u32),
        policy: RatingPolicy,
        rooms: usize,
        waiting: usize,
    ) -> io::Result<Self> {
        Matchmaker::new(
            scope,
            MemoryRatings::default(),
            policy.clone(),
            rooms,
            waiting,
        )?;
        if rooms
            .saturating_mul(policy.positions.len())
            .saturating_add(waiting)
            > 32768
        {
            return Err(InvalidInput.into());
        }
        Ok(Self {
            store,
            key: format!("tickets:v1:{}:{}", scope.0, scope.1),
            scope,
            policy,
            rooms,
            waiting,
        })
    }

    async fn update<T>(&self, change: impl Fn(&mut Queue) -> io::Result<T>) -> io::Result<T> {
        self.store
            .update(&self.key, |q: &mut Queue| {
                if q.policy.as_ref() != Some(&self.policy) {
                    if !q.rooms.is_empty()
                        || !q.tickets.is_empty()
                        || q.policy
                            .as_ref()
                            .is_some_and(|old| old.revision >= self.policy.revision)
                    {
                        return Err(AlreadyExists.into());
                    }
                    q.policy = Some(self.policy.clone());
                }
                change(q)
            })
            .await
    }

    /// Pin the rating at admission. An exact retry does not extend expiry.
    pub async fn enqueue(
        &self,
        ticket: u64,
        request: MatchRequest,
        ratings: &dyn RatingStore,
        now: u64,
    ) -> io::Result<bool> {
        if ticket == 0
            || request.mode == 0
            || request.members.is_empty()
            || request.members.len() > self.policy.positions.len()
        {
            return Err(InvalidInput.into());
        }
        let mut ids = BTreeSet::new();
        let mut sum = 0u64;
        for &(id, _) in &request.members {
            if (id.0, id.1) != self.scope || id.2 == 0 || !ids.insert(id) {
                return Err(InvalidInput.into());
            }
            sum += u64::from(ratings.load(id).await?.elo);
        }
        let elo = (sum / ids.len() as u64) as u32;
        let expires = now
            .checked_add(self.policy.expire_seconds.into())
            .ok_or(InvalidInput)?;
        self.update(|q| {
            q.expire(now)?;
            if let Some(old) = q.tickets.get(&ticket) {
                return if old.request == request {
                    Ok(false)
                } else {
                    Err(AlreadyExists.into())
                };
            }
            if ticket <= q.last_ticket
                || q.rooms
                    .values()
                    .any(|r| r.result.members.iter().any(|p| ids.contains(p)))
                || q.tickets
                    .values()
                    .any(|t| t.request.members.iter().any(|(p, _)| ids.contains(p)))
            {
                return Err(AlreadyExists.into());
            }
            if q.tickets
                .values()
                .map(|t| t.request.members.len())
                .sum::<usize>()
                + ids.len()
                > self.waiting
            {
                return Err(WouldBlock.into());
            }
            q.last_ticket = ticket;
            q.tickets.insert(
                ticket,
                Ticket {
                    request: request.clone(),
                    joined: now,
                    expires,
                    elo,
                },
            );
            Ok(true)
        })
        .await
    }

    /// Cancel only the exact waiting ticket containing the authenticated player.
    pub async fn cancel(&self, ticket: u64, player: Player, now: u64) -> io::Result<bool> {
        self.update(|q| {
            q.expire(now)?;
            let Some(t) = q.tickets.get(&ticket) else {
                return Ok(false);
            };
            if !t.request.members.iter().any(|m| m.0 == player) {
                return Err(PermissionDenied.into());
            }
            q.tickets.remove(&ticket);
            Ok(true)
        })
        .await
    }

    /// Commit ticket removal and the complete room intent in one CAS. The
    /// same room number replays its original seating after a lost response.
    pub async fn poll(&self, mode: u32, room: u64, now: u64) -> io::Result<Option<MatchResult>> {
        if room == 0 || mode == 0 {
            return Err(InvalidInput.into());
        }
        self.update(|q| {
            q.expire(now)?;
            if let Some(existing) = q.rooms.get(&room) {
                return if existing.mode == mode {
                    Ok(Some(existing.result.clone()))
                } else {
                    Err(AlreadyExists.into())
                };
            }
            if room <= q.last_room {
                return Err(AlreadyExists.into());
            }
            let Some(first) = q.tickets.values().find(|t| t.request.mode == mode) else {
                return Ok(None);
            };
            let waited = (now - first.joined) as u32;
            let mut picker = Matchmaker::new(
                self.scope,
                MemoryRatings::default(),
                self.policy.clone(),
                1,
                self.waiting,
            )?;
            let instant = Instant::now();
            for t in q.tickets.values().filter(|t| t.request.mode == mode) {
                for (id, _) in &t.request.members {
                    picker.lobby.enqueue(id.2, mode)?;
                }
                picker.parties.push_back(Party {
                    request: t.request.clone(),
                    joined: instant,
                    expires: instant,
                    elo: t.elo,
                });
            }
            let Some(result) = picker.select(mode, room, Some(waited))? else {
                return Ok(None);
            };
            if q.rooms.len() >= self.rooms {
                return Err(WouldBlock.into());
            }
            let matched: BTreeSet<_> = result.members.iter().copied().collect();
            q.tickets
                .retain(|_, t| !matched.contains(&t.request.members[0].0));
            q.rooms.insert(
                room,
                Intent {
                    mode,
                    result: result.clone(),
                    placed: false,
                },
            );
            q.last_room = room;
            Ok(Some(result))
        })
        .await
    }

    /// Enumerate live and unresolved rooms for reconciliation after restart.
    pub async fn intents(&self) -> io::Result<Vec<MatchResult>> {
        Ok(self
            .store
            .read::<Queue>(&self.key)
            .await?
            .rooms
            .into_values()
            .map(|i| i.result)
            .collect())
    }

    /// Inspect first and allocate only for a previously unconfirmed room.
    /// Serialize placement and release at the host. On lease expiry recover
    /// the original room through the directory instead of opening a new one.
    pub async fn place(&self, client: &mut Client, room: u64) -> io::Result<Owner> {
        let q: Queue = self.store.read(&self.key).await?;
        let intent = q.rooms.get(&room).ok_or(NotFound)?;
        match client.inspect(room).await {
            Ok(_) => {}
            Err(e) if e.kind() == NotFound && !intent.placed => match client.assign(room).await {
                Ok(_) => {}
                Err(e) if e.kind() == AlreadyExists => {}
                Err(e) => return Err(e),
            },
            Err(e) => return Err(e),
        }
        let owner = client.lookup(room).await?;
        self.update(|q| {
            q.rooms.get_mut(&room).ok_or(NotFound)?.placed = true;
            Ok(())
        })
        .await?;
        Ok(owner)
    }

    /// Forget a confirmed room after authoritative release. Its ID stays retired.
    pub async fn close(&self, room: u64) -> io::Result<()> {
        self.update(|q| {
            if !q.rooms.get(&room).ok_or(NotFound)?.placed {
                return Err(WouldBlock.into());
            }
            q.rooms.remove(&room);
            Ok(())
        })
        .await
    }
}
