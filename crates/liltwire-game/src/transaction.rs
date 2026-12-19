//! Local, single-ledger transactions for bounded game data.
//!
//! Keep related keys in the same ledger. A business revision, all key changes,
//! the replay receipt and an optional outbox event share one atomic checkpoint.
//! A separate file lock serializes read/modify/write across handles and processes.
//! Use a trusted filesystem with the guarantees required by [SnapshotStore].
//! The `transactions` subdirectory is reserved for this module.
//!
//! All methods perform blocking I/O. Call them from a blocking worker, never
//! from the simulation loop. A failed write or cancelled worker can leave an
//! ambiguous result. Retry with exactly the same operation ID and arguments.
//! Deliver events at least once, deduplicating by (ledger ID, event ID) at
//! the recipient. No transaction spans external services or multiple ledgers.

use crate::storage::{RoomSnapshot, SnapshotStore};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

const FORMAT: [u8; 4] = *b"LWT1";

#[derive(Clone, Copy, Debug)]
/// Per-ledger resource limits that must agree across all readers and writers.
pub struct Limits {
    /// Maximum bytes for the encoded ledger (including receipts and events)
    /// and for any one transaction request.
    pub max_bytes: usize,
    /// Maximum live business keys after applying a batch.
    pub max_keys: usize,
    /// Number of recent operation receipts available for exact retry verification.
    pub max_receipts: usize,
    /// Maximum number of unacknowledged events retained in this ledger.
    pub max_outbox: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 4 * 1024 * 1024,
            max_keys: 4096,
            max_receipts: 256,
            max_outbox: 1024,
        }
    }
}

/// A consistent business snapshot. Outbox acknowledgements do not invalidate it.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct View {
    /// Business revision to present as the expected version on a conditional commit.
    pub version: u64,
    values: BTreeMap<String, Vec<u8>>,
}

impl View {
    /// Borrow a value from this consistent read without acquiring another file lock.
    pub fn get(&self, key: &str) -> Option<&[u8]> {
        self.values.get(key).map(Vec::as_slice)
    }
}

#[derive(Debug, Serialize)]
/// One mutation within an atomic ledger commit.
pub enum Change {
    /// Insert or replace the named key with its complete byte value.
    Put(String, Vec<u8>),
    /// Fails the entire operation if the key does not exist.
    Delete(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// Result of a committed operation or an exact retry within the receipt window.
pub struct Receipt {
    /// Business revision assigned by the original commit.
    pub version: u64,
    /// Identifier allocated for an optional outbox event.
    pub event_id: Option<u64>,
    /// True when the original receipt was recovered without executing the mutations again.
    pub replayed: bool,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
/// Durable output awaiting an acknowledgement from the consumer.
pub struct Event {
    /// Ledger-local delivery ID. Combine it with the ledger ID for deduplication.
    pub id: u64,
    /// Original operation that atomically enqueued this event.
    pub operation_id: u64,
    /// Application bytes supplied during the commit.
    pub payload: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Record {
    operation_id: u64,
    request: [u8; 32],
    version: u64,
    event_id: Option<u64>,
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    view: View,
    receipts: VecDeque<Record>,
    acknowledged: u64,
    outbox: VecDeque<Event>,
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, reason)
}

fn encode(data: &impl Serialize, bound: usize) -> io::Result<Vec<u8>> {
    let size = postcard::experimental::serialized_size(data).map_err(io::Error::other)?;
    if size > bound {
        return Err(ErrorKind::FileTooLarge.into());
    }
    postcard::to_allocvec(data).map_err(io::Error::other)
}

#[derive(Clone, Debug)]
/// Handle to one local transaction history. Separate ledgers have independent locks and revisions.
pub struct Ledger {
    dir: PathBuf,
    id: u64,
    store: SnapshotStore,
    limits: Limits,
}

impl Ledger {
    /// Use the same limits across workers and restarts. A new ledger starts
    /// at business revision zero. Never reuse the ID of a deleted ledger.
    pub fn open(directory: impl AsRef<Path>, ledger_id: u64, limits: Limits) -> io::Result<Self> {
        if ledger_id == 0
            || limits.max_keys == 0
            || limits.max_receipts == 0
            || limits.max_outbox == 0
        {
            return Err(invalid("ledger ID and capacities must be positive"));
        }
        let dir = directory.as_ref().join("transactions");
        let store = SnapshotStore::open(&dir, limits.max_bytes)?;
        Ok(Self {
            dir: fs::canonicalize(dir)?,
            id: ledger_id,
            store,
            limits,
        })
    }

    fn load(&self, write: bool) -> io::Result<(File, State)> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join(format!("{}.txn-lock", self.id)))?;
        if write {
            lock.lock()?
        } else {
            lock.lock_shared()?
        }
        let Some(recovery) = self.store.restore(self.id)? else {
            return Ok((lock, State::default()));
        };
        // Old data could authorize a second award or resurrect an acknowledged event.
        if recovery.used_previous || recovery.snapshot.epoch != 1 {
            return Err(ErrorKind::InvalidData.into());
        }
        let ((format, state), tail) =
            postcard::take_from_bytes::<([u8; 4], State)>(&recovery.snapshot.payload)
                .map_err(|_| ErrorKind::InvalidData)?;
        if format != FORMAT
            || !tail.is_empty()
            || state.view.version.checked_add(state.acknowledged) != Some(recovery.snapshot.tick)
            || state.receipts.back().map(|r| r.version) != Some(state.view.version)
            || state.view.values.len() > self.limits.max_keys
            || state.outbox.len() > self.limits.max_outbox
            || state.receipts.len() > self.limits.max_receipts
        {
            return Err(ErrorKind::InvalidData.into());
        }
        // A preceding writer may have stopped after rename but before directory
        // sync. Confirm publication before exposing a receipt or dispatching an event.
        File::open(&self.dir)?.sync_all()?;
        Ok((lock, state))
    }

    fn save(&self, state: &State) -> io::Result<()> {
        // Each business commit increments the version. Each FIFO acknowledgement
        // advances the contiguous event watermark by one, so both operations
        // advance the checkpoint tick without invalidating business reads.
        let tick = state
            .view
            .version
            .checked_add(state.acknowledged)
            .ok_or_else(|| io::Error::other("ledger revision exhausted"))?;
        self.store.save(&RoomSnapshot {
            room_id: self.id,
            epoch: 1,
            tick,
            payload: encode(&(FORMAT, state), self.limits.max_bytes)?,
        })
    }

    /// Load the current business revision and values together under the ledger lock.
    pub fn read(&self) -> io::Result<View> {
        Ok(self.load(false)?.1.view)
    }

    /// Operation IDs are strictly increasing across this ledger. Allocate them
    /// at the game owner, never from untrusted clients. Gaps are permanent.
    /// A duplicate inside the receipt window returns its original result only
    /// for an identical request. Older IDs outside the window are rejected.
    /// A version conflict returns WouldBlock without consuming the ID.
    pub fn commit(
        &self,
        operation_id: u64,
        expected_version: u64,
        changes: &[Change],
        event: Option<&[u8]>,
    ) -> io::Result<Receipt> {
        if operation_id == 0
            || (changes.is_empty() && event.is_none())
            || changes.len() > self.limits.max_keys.saturating_mul(2)
        {
            return Err(invalid("invalid operation ID or batch size"));
        }
        let mut keys = BTreeSet::new();
        for change in changes {
            let (Change::Put(key, _) | Change::Delete(key)) = change;
            if key.is_empty() || key.len() > 255 || !keys.insert(key) {
                return Err(invalid("empty, oversized or duplicate key"));
            }
        }
        let request = *blake3::hash(&encode(
            &(operation_id, expected_version, changes, event),
            self.limits.max_bytes,
        )?)
        .as_bytes();
        let (_lock, mut state) = self.load(true)?;
        // Check exact retries first. Their expected version was valid before
        // the original commit and will usually be stale by the time they retry.
        if state
            .receipts
            .back()
            .is_some_and(|r| operation_id <= r.operation_id)
        {
            let record = state
                .receipts
                .iter()
                .find(|r| r.operation_id == operation_id)
                .ok_or_else(|| invalid("operation expired or skipped"))?;
            if record.request != request {
                return Err(ErrorKind::AlreadyExists.into());
            }
            return Ok(Receipt {
                version: record.version,
                event_id: record.event_id,
                replayed: true,
            });
        }
        if expected_version != state.view.version {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "ledger version conflict",
            ));
        }
        let version = expected_version
            .checked_add(1)
            .ok_or_else(|| io::Error::other("business revision exhausted"))?;
        for change in changes {
            match change {
                Change::Put(key, value) => {
                    state.view.values.insert(key.clone(), value.clone());
                }
                Change::Delete(key) => {
                    state.view.values.remove(key).ok_or(ErrorKind::NotFound)?;
                }
            }
        }
        if state.view.values.len() > self.limits.max_keys {
            return Err(ErrorKind::StorageFull.into());
        }
        let event_id = if let Some(payload) = event {
            if state.outbox.len() >= self.limits.max_outbox {
                return Err(ErrorKind::StorageFull.into());
            }
            let id = state
                .outbox
                .back()
                .map_or(state.acknowledged, |e| e.id)
                .checked_add(1)
                .ok_or_else(|| io::Error::other("event IDs exhausted"))?;
            state.outbox.push_back(Event {
                id,
                operation_id,
                payload: payload.to_vec(),
            });
            Some(id)
        } else {
            None
        };
        if state.receipts.len() == self.limits.max_receipts {
            state.receipts.pop_front();
        }
        state.receipts.push_back(Record {
            operation_id,
            request,
            version,
            event_id,
        });
        state.view.version = version;
        self.save(&state)?;
        Ok(Receipt {
            version,
            event_id,
            replayed: false,
        })
    }

    /// Non-destructive delivery. Concurrent pollers may observe the same event.
    pub fn pending(&self) -> io::Result<Option<Event>> {
        Ok(self.load(false)?.1.outbox.pop_front())
    }

    /// Acknowledge the current head only. Already acknowledged IDs return false.
    pub fn ack(&self, event_id: u64) -> io::Result<bool> {
        if event_id == 0 {
            return Err(invalid("zero event ID"));
        }
        let (_lock, mut state) = self.load(true)?;
        if event_id <= state.acknowledged {
            return Ok(false);
        }
        if state.outbox.front().map(|e| e.id) != Some(event_id) {
            return Err(invalid("unexpected acknowledgement"));
        }
        state.outbox.pop_front();
        state.acknowledged = event_id;
        self.save(&state)?;
        Ok(true)
    }
}
