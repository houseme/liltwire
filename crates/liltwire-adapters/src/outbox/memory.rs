//! Process-local outbox state machine. Queue entries and completion receipts use separate
//! budgets and vanish on restart.

use super::{
    IdempotencyStore, OutboxEvent, OutboxLease, OutboxStats, OutboxStore, delay_ms, millis,
    validate_id, validate_limit, validate_worker,
};
use async_trait::async_trait;
use std::{
    collections::{BTreeSet, HashMap},
    io::{self, ErrorKind},
    sync::Mutex,
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;

#[derive(Default)]
struct Queue {
    entries: HashMap<Uuid, Entry>,
    // Arrival order breaks ties even under a paused clock.
    scheduled: BTreeSet<(Instant, u64, Uuid)>,
    dead: BTreeSet<(u64, Uuid)>,
    next: u64,
}

impl Queue {
    fn schedule(&mut self, id: Uuid, when: Option<Instant>) {
        let entry = self.entries.get_mut(&id).expect("queued event");
        if let Some(old) = entry.ready {
            self.scheduled.remove(&(old, entry.order, id));
        }
        if entry.ready.is_none() {
            self.dead.remove(&(entry.order, id));
        }
        entry.ready = when;
        if let Some(at) = when {
            self.scheduled.insert((at, entry.order, id));
        } else {
            self.dead.insert((entry.order, id));
        }
    }
}

struct Entry {
    order: u64,
    event: OutboxEvent,
    attempt: u32,
    // A missing deadline means dead-lettered. Otherwise this is the
    // next claim time, or lease expiry if a worker holds the event.
    ready: Option<Instant>,
    owner: Option<(String, Uuid)>,
}

impl Entry {
    fn owns(&self, lease: &OutboxLease, now: Instant) -> bool {
        self.event.id == lease.event.id
            && self.ready.is_some_and(|end| end > now)
            && self
                .owner
                .as_ref()
                .is_some_and(|(worker, token)| *worker == lease.worker && *token == lease.token)
    }
}

/// Single-process reference queue. A restart discards events and receipts.
/// Up to 65,536 unexpired completion receipts are retained independently of
/// event capacity. Further inserts return WouldBlock until receipts expire.
pub struct MemoryOutbox {
    capacity: usize,
    queue: Mutex<Queue>,
    receipts: Mutex<HashMap<Uuid, Instant>>,
}

impl Default for MemoryOutbox {
    fn default() -> Self {
        Self {
            capacity: 1024,
            queue: Mutex::default(),
            receipts: Mutex::default(),
        }
    }
}

impl MemoryOutbox {
    /// Default capacity of 1,024 pending and dead events combined.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the event limit. Zero is invalid. Full queues reject appends with WouldBlock.
    pub fn with_capacity(capacity: usize) -> io::Result<Self> {
        if capacity == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            capacity,
            ..Self::default()
        })
    }

    fn reschedule(
        &self,
        lease: &OutboxLease,
        delay: Option<Duration>,
        renew: bool,
    ) -> io::Result<bool> {
        lease.validate_owner()?;
        let mut queue = self.queue.lock().expect("outbox lock poisoned");
        let now = Instant::now();
        let Some(entry) = queue
            .entries
            .get_mut(&lease.event.id)
            .filter(|entry| entry.owns(lease, now))
        else {
            return Ok(false);
        };
        if !renew {
            entry.owner = None;
        }
        queue.schedule(lease.event.id, delay.map(|d| now + d));
        Ok(true)
    }
}

#[async_trait]
impl OutboxStore for MemoryOutbox {
    async fn append(&self, event: OutboxEvent) -> io::Result<()> {
        event.validate()?;
        let mut queue = self.queue.lock().expect("outbox lock poisoned");
        if queue.entries.contains_key(&event.id) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if queue.entries.len() >= self.capacity {
            return Err(ErrorKind::WouldBlock.into());
        }
        let order = queue.next;
        queue.next = order.checked_add(1).ok_or(ErrorKind::StorageFull)?;
        let id = event.id;
        queue.entries.insert(
            id,
            Entry {
                order,
                event,
                attempt: 0,
                ready: None,
                owner: None,
            },
        );
        queue.schedule(id, Some(Instant::now()));
        Ok(())
    }

    async fn claim(&self, worker: &str, ttl: Duration) -> io::Result<Option<OutboxLease>> {
        validate_worker(worker)?;
        let ttl = Duration::from_millis(millis(ttl)?);
        let mut queue = self.queue.lock().expect("outbox lock poisoned");
        let now = Instant::now();
        let Some(&(_, _, id)) = queue.scheduled.first().filter(|(at, _, _)| *at <= now) else {
            return Ok(None);
        };
        queue.schedule(id, Some(now + ttl));
        let entry = queue.entries.get_mut(&id).expect("scheduled event");
        let token = Uuid::new_v4();
        entry.attempt = entry.attempt.saturating_add(1);
        entry.owner = Some((worker.into(), token));

        Ok(Some(OutboxLease {
            worker: worker.into(),
            token,
            attempt: entry.attempt,
            event: entry.event.clone(),
        }))
    }

    async fn renew(&self, lease: &OutboxLease, ttl: Duration) -> io::Result<bool> {
        self.reschedule(lease, Some(Duration::from_millis(millis(ttl)?)), true)
    }

    async fn ack(&self, lease: &OutboxLease) -> io::Result<bool> {
        lease.validate_owner()?;
        let mut queue = self.queue.lock().expect("outbox lock poisoned");
        let now = Instant::now();
        let id = lease.event.id;
        if !queue.entries.get(&id).is_some_and(|e| e.owns(lease, now)) {
            return Ok(false);
        };
        let entry = queue.entries.remove(&id).expect("owned event");
        queue
            .scheduled
            .remove(&(entry.ready.expect("owned lease"), entry.order, id));
        Ok(true)
    }

    async fn retry(&self, lease: &OutboxLease, delay: Duration) -> io::Result<bool> {
        self.reschedule(lease, Some(Duration::from_millis(delay_ms(delay)?)), false)
    }

    async fn dead_letter(&self, lease: &OutboxLease) -> io::Result<bool> {
        self.reschedule(lease, None, false)
    }

    async fn dead_letters(&self, limit: usize) -> io::Result<Vec<OutboxEvent>> {
        validate_limit(limit)?;
        let queue = self.queue.lock().expect("outbox lock poisoned");
        Ok(queue
            .dead
            .iter()
            .take(limit)
            .map(|(_, id)| queue.entries[id].event.clone())
            .collect())
    }

    async fn replay(&self, id: Uuid) -> io::Result<bool> {
        validate_id(id)?;
        let mut queue = self.queue.lock().expect("outbox lock poisoned");
        let Some(entry) = queue.entries.get_mut(&id).filter(|e| e.ready.is_none()) else {
            return Ok(false);
        };
        entry.attempt = 0;
        queue.schedule(id, Some(Instant::now()));
        Ok(true)
    }

    async fn stats(&self) -> io::Result<OutboxStats> {
        let queue = self.queue.lock().expect("outbox lock poisoned");
        let now = Instant::now();
        Ok(OutboxStats {
            pending: queue.scheduled.len() as u64,
            dead: (queue.entries.len() - queue.scheduled.len()) as u64,
            oldest_lag: queue
                .scheduled
                .first()
                .map_or(Duration::ZERO, |(at, _, _)| {
                    now.saturating_duration_since(*at)
                }),
        })
    }
}

#[async_trait]
impl IdempotencyStore for MemoryOutbox {
    async fn contains(&self, id: Uuid) -> io::Result<bool> {
        validate_id(id)?;
        Ok(self
            .receipts
            .lock()
            .expect("receipt lock poisoned")
            .get(&id)
            .is_some_and(|expiry| *expiry > Instant::now()))
    }

    async fn record(&self, id: Uuid, ttl: Duration) -> io::Result<bool> {
        validate_id(id)?;
        let ttl = Duration::from_millis(millis(ttl)?);
        let mut receipts = self.receipts.lock().expect("receipt lock poisoned");
        let now = Instant::now();
        if receipts.get(&id).is_some_and(|expiry| *expiry > now) {
            return Ok(false);
        }
        // Never evict an unexpired receipt to make space for another one.
        const MAX_RECEIPTS: usize = 65536;
        if receipts.len() >= MAX_RECEIPTS {
            receipts.retain(|_, expiry| *expiry > now);
            if receipts.len() >= MAX_RECEIPTS {
                return Err(ErrorKind::WouldBlock.into());
            }
        }
        receipts.insert(id, now + ttl);
        Ok(true)
    }
}
