//! Single-authority, copy-on-write directory checkpoints. Pending transfers
//! record their allocated epochs but never grant ownership until commit.
use super::{Directory, Lease, Room};
use crate::{Coordinator, Delivery, Failure, Limits, MAX_PAYLOAD, Owner, Reply, Request};
use liltwire_game::storage::{RoomSnapshot, SnapshotStore};
use serde::Deserialize;
use std::{
    collections::{BTreeSet, VecDeque},
    fs::{File, OpenOptions},
    io::{self, ErrorKind},
    path::Path,
    sync::Arc,
};
use tokio::time::Instant;

pub(super) const FORMAT: [u8; 4] = *b"LWJ1";
const INCREMENTAL: [u8; 4] = *b"LWJ2";
const MAX_DIRTY: usize = 32;

// One full checkpoint plus a bounded replacement of all rooms changed
// since it. A topology change atomically supersedes the older overlay.
pub(super) struct Overlay {
    base: u64,
    digest: blake3::Hash,
    dirty: BTreeSet<u64>,
}

#[derive(Deserialize)]
struct Changes {
    base: u64,
    digest: [u8; 32],
    serial: u64,
    rooms: Vec<SavedRoom>,
}

impl Overlay {
    fn at(snapshot: &RoomSnapshot) -> Self {
        Self {
            base: snapshot.tick,
            digest: blake3::hash(&snapshot.payload),
            dirty: BTreeSet::new(),
        }
    }

    fn restore(&mut self, store: &SnapshotStore, head: &mut Head) -> io::Result<u64> {
        let r = store.restore(2)?.ok_or(ErrorKind::InvalidData)?;
        if r.used_previous || r.snapshot.epoch != 1 || r.snapshot.tick == self.base {
            return Err(ErrorKind::InvalidData.into());
        }
        if r.snapshot.tick < self.base {
            return Ok(self.base);
        }
        let (changes, tail) = postcard::take_from_bytes::<Changes>(&r.snapshot.payload)
            .map_err(|_| ErrorKind::InvalidData)?;
        if !tail.is_empty()
            || changes.base != self.base
            || changes.digest != *self.digest.as_bytes()
            || changes.serial < head.serial
            || changes.rooms.is_empty()
            || changes.rooms.len() > MAX_DIRTY
        {
            return Err(ErrorKind::InvalidData.into());
        }
        for changed in changes.rooms {
            let id = changed.owner.room;
            let i = head
                .rooms
                .binary_search_by_key(&id, |room| room.owner.room)
                .map_err(|_| ErrorKind::InvalidData)?;
            if head.rooms[i].owner != changed.owner
                || changed.value.0 < head.rooms[i].value.0
                || !self.dirty.insert(id)
            {
                return Err(ErrorKind::InvalidData.into());
            }
            head.rooms[i] = changed;
        }
        head.serial = changes.serial;
        Ok(r.snapshot.tick)
    }
}

/// Explicit bootstrap prevents an absent volume from silently creating a new authority.
#[derive(Debug, Clone, Copy)]
pub enum OpenMode {
    /// Initialize a new, empty directory. Reject any existing checkpoint.
    Create,
    /// Open the current head at or above this independent revision floor.
    Resume(u64),
}

/// Aggregate counters without player identifiers or payloads.
#[derive(Debug, Clone, Copy)]
pub struct DirectoryStats {
    /// Last durable revision, zero on memory-only directories.
    pub revision: u64,
    /// Number of retained room records, including expired owners.
    pub rooms: usize,
    /// Number of unacknowledged messages.
    pub queued: usize,
    /// Live payload bytes across all inboxes.
    pub queued_bytes: usize,
    /// Capacity rejections in this process.
    pub rejected: u64,
    /// Shortest remaining registration lifetime.
    pub minimum_lease: Option<std::time::Duration>,
}

pub(crate) struct Journal {
    _exclusive: File,
    store: SnapshotStore,
    realm: u32,
    floor: Option<RevisionFloor>,
}

struct RevisionFloor {
    _exclusive: File,
    store: SnapshotStore,
    scope: Vec<u8>,
}

fn exclusive(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("authority.lock"))?;
    file.try_lock().map_err(io::Error::from)?;
    Ok(file)
}

impl RevisionFloor {
    fn advance(&self, tick: u64) -> io::Result<()> {
        let saved = self.store.restore(1)?.ok_or(ErrorKind::NotFound)?;
        if saved.used_previous
            || saved.snapshot.epoch != 1
            || saved.snapshot.payload != self.scope
            || saved.snapshot.tick.checked_add(1) != Some(tick)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        self.record(tick)
    }

    fn record(&self, tick: u64) -> io::Result<()> {
        self.store.save(&RoomSnapshot {
            room_id: 1,
            epoch: 1,
            tick,
            payload: self.scope.clone(),
        })
    }
}

#[derive(Deserialize)]
pub(super) struct Head {
    format: [u8; 4],
    realm: u32,
    epoch: u64,
    serial: u64,
    rooms: Vec<SavedRoom>,
}

#[derive(Deserialize)]
struct SavedRoom {
    owner: Owner,
    inbox: VecDeque<Delivery>,
    value: (u64, Vec<u8>),
}

impl Coordinator {
    /// Attach a dedicated, independently backed revision floor before cloning
    /// or serving this persistent authority. This performs blocking file I/O.
    /// Use Create only for explicit provisioning and Resume on every restart.
    /// The host must keep this path bound to the same authority and prevent
    /// concurrent rollback of both volumes. This provides no distributed election.
    ///
    /// # Errors
    ///
    /// Requires an unshared persistent coordinator and an exclusive, separate path. Resume
    /// rejects a missing or corrupt marker, a different realm or a directory below either
    /// minimum. Never recover from failure by recreating the marker.
    pub fn with_revision_floor(
        mut self,
        path: impl AsRef<Path>,
        mode: OpenMode,
    ) -> io::Result<Self> {
        let path = path.as_ref();
        let crate::Backend::File(journal) = &mut self.1 else {
            return Err(ErrorKind::InvalidInput.into());
        };
        let journal = Arc::get_mut(journal).ok_or(ErrorKind::InvalidInput)?;
        let directory = self
            .0
            .lock()
            .map_err(|_| io::Error::other("directory poisoned"))?;
        if directory.sealed {
            return Err(ErrorKind::NotConnected.into());
        }
        let revision = directory.revision;
        drop(directory);
        if journal.floor.is_some() {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if matches!(mode, OpenMode::Resume(_)) && !path.is_dir() {
            return Err(ErrorKind::NotFound.into());
        }
        let store = SnapshotStore::open(path, 8)?;
        let floor = RevisionFloor {
            _exclusive: exclusive(path)?,
            store,
            scope: [b"LWF1".as_slice(), &journal.realm.to_le_bytes()].concat(),
        };
        match (mode, floor.store.restore(1)?) {
            (OpenMode::Create, None) => {}
            (OpenMode::Create, Some(_)) => return Err(ErrorKind::AlreadyExists.into()),
            (OpenMode::Resume(_), None) => return Err(ErrorKind::NotFound.into()),
            (OpenMode::Resume(minimum), Some(saved)) => {
                let marker = saved.snapshot;
                if saved.used_previous
                    || marker.epoch != 1
                    || marker.tick == 0
                    || marker.payload != floor.scope
                    || revision < minimum.max(marker.tick)
                {
                    return Err(ErrorKind::InvalidData.into());
                }
            }
        }
        // A crash after the directory sync but before the floor sync can leave
        // the directory ahead. Catch up before allowing any reads or writes.
        floor.record(revision)?;
        journal.floor = Some(floor);
        Ok(self)
    }

    /// Open a dedicated local directory with exclusive writer locking. Run this
    /// blocking startup operation off the async executor. Resume invalidates all
    /// leases and aborts outstanding transfers. Inspect and recover before use.
    ///
    /// # Errors
    ///
    /// Fails on a locked path, incompatible snapshot, missing resume data or violated revision
    /// floor. A failed open grants no authority.
    pub fn persistent(path: impl AsRef<Path>, limits: Limits, mode: OpenMode) -> io::Result<Self> {
        Self::new(limits)?.with_journal(path.as_ref(), 0, mode, false)
    }

    /// Open a dedicated incremental directory. Inbox and value changes replace
    /// one bounded overlay. Ownership transitions write a complete checkpoint.
    /// This format requires both heads and cannot share a path with v1.
    /// Run this blocking startup operation outside the async executor.
    ///
    /// # Errors
    ///
    /// Requires the incremental format and both heads. Missing, conflicting or damaged overlay
    /// data prevents reopening. Propagates lock and persistence errors.
    pub fn incremental(path: impl AsRef<Path>, limits: Limits, mode: OpenMode) -> io::Result<Self> {
        Self::new(limits)?.with_journal(path.as_ref(), 0, mode, true)
    }

    pub(crate) fn with_journal(
        mut self,
        path: &Path,
        realm: u32,
        mode: OpenMode,
        incremental: bool,
    ) -> io::Result<Self> {
        if matches!(mode, OpenMode::Resume(_)) && !path.is_dir() {
            return Err(ErrorKind::NotFound.into());
        }
        let mut d = self.lock()?;
        let limits = d.limits;
        let bound = limits
            .max_rooms
            .checked_mul(MAX_PAYLOAD + 64)
            .and_then(|rooms| {
                limits
                    .max_queued_bytes
                    .checked_mul(51)?
                    .checked_add(rooms)?
                    .checked_add(128)
            })
            .ok_or(ErrorKind::InvalidInput)?;
        let store = SnapshotStore::open(path, bound)?;
        let journal = Journal {
            store,
            _exclusive: exclusive(path)?,
            realm,
            floor: None,
        };
        match (mode, journal.store.restore(1)?) {
            (OpenMode::Create, None) => {
                if journal.store.restore(2)?.is_some() {
                    return Err(ErrorKind::AlreadyExists.into());
                }
                if incremental {
                    // Both heads must exist even if the first delta has not yet arrived.
                    let empty = RoomSnapshot {
                        room_id: 2,
                        epoch: 1,
                        tick: 0,
                        payload: Vec::new(),
                    };
                    journal.store.save(&empty)?;
                    d.overlay = Some(Overlay::at(&empty));
                }
                d.persist(&journal)?;
            }
            (OpenMode::Create, Some(_)) => return Err(ErrorKind::AlreadyExists.into()),
            (OpenMode::Resume(_), None) => return Err(ErrorKind::NotFound.into()),
            (OpenMode::Resume(floor), Some(r)) => {
                if r.used_previous || r.snapshot.epoch != 1 || r.snapshot.tick == 0 {
                    return Err(ErrorKind::InvalidData.into());
                }
                let expected = if incremental { INCREMENTAL } else { FORMAT };
                let mut head = d.decode_head(&r.snapshot.payload, realm, expected)?;
                d.revision = if incremental {
                    let mut overlay = Overlay::at(&r.snapshot);
                    let tick = overlay.restore(&journal.store, &mut head)?;
                    d.overlay = Some(overlay);
                    tick
                } else {
                    r.snapshot.tick
                };
                d.restore_rooms(head, floor)?;
            }
        }
        drop(d);
        self.1 = crate::Backend::File(Arc::new(journal));
        Ok(self)
    }

    /// Inspect the retained assignments for startup reconciliation, never for authorization.
    ///
    /// # Errors
    ///
    /// Fails if the directory is sealed or its lock is poisoned. A returned assignment may
    /// still require takeover.
    pub fn owners(&self) -> io::Result<Vec<Owner>> {
        let d = self.lock()?;
        if d.sealed {
            return Err(ErrorKind::NotConnected.into());
        }
        Ok(d.rooms.values().map(|r| r.owner).collect())
    }

    /// Sample without waiting behind disk I/O. Retry WouldBlock on the next scrape.
    ///
    /// # Errors
    ///
    /// Returns `WouldBlock` when the lock cannot be acquired immediately and `NotConnected`
    /// after sealing.
    pub fn stats(&self) -> io::Result<DirectoryStats> {
        #[cfg(feature = "postgres")]
        self.check_retired()?;
        #[cfg(feature = "postgres")]
        let _guard = self
            .authority()
            .map(|a| a.gate.try_lock())
            .transpose()
            .map_err(|_| ErrorKind::WouldBlock)?;
        let d = self.0.try_lock().map_err(|_| ErrorKind::WouldBlock)?;
        if d.sealed {
            return Err(ErrorKind::NotConnected.into());
        }
        Ok(DirectoryStats {
            revision: d.revision,
            rooms: d.rooms.len(),
            queued: d.rooms.values().map(|r| r.inbox.len()).sum(),
            queued_bytes: d.bytes,
            rejected: d.rejected,
            minimum_lease: d
                .node_deadlines
                .first()
                .map(|(time, _)| time.saturating_duration_since(Instant::now())),
        })
    }
}

pub(super) enum Change {
    Volatile,
    Checkpoint,
    Room(u64),
}

impl Request {
    pub(super) fn change(&self) -> Change {
        match self {
            Request::Register(..)
            | Request::Assign(_)
            | Request::Release(_)
            | Request::Prepare(..)
            | Request::Commit(_)
            | Request::Recover(_) => Change::Checkpoint,
            Request::Send(owner, ..) | Request::Ack(owner, _) | Request::WriteValue(owner, ..) => {
                Change::Room(owner.room)
            }
            Request::Heartbeat
            | Request::Lookup(_)
            | Request::Inspect(_)
            | Request::Check(_)
            | Request::Ready(_)
            | Request::Abort(_)
            | Request::Poll(_)
            | Request::ValidateTransfer(_)
            | Request::ReadValue(_) => Change::Volatile,
        }
    }
}

impl Directory {
    pub(super) fn restore_rooms(&mut self, head: Head, floor: u64) -> io::Result<()> {
        if self.revision < floor || head.serial == u64::MAX {
            return Err(ErrorKind::InvalidData.into());
        }
        self.epoch = self.epoch.max(head.epoch);
        if self.limits.last_epoch - self.epoch < head.rooms.len() as u64 {
            return Err(ErrorKind::StorageFull.into());
        }
        self.serial = head.serial;
        let mut epochs = BTreeSet::new();
        for SavedRoom {
            owner,
            inbox,
            value,
        } in head.rooms
        {
            if owner.room == 0
                || owner.node == 0
                || owner.epoch == 0
                || owner.epoch > head.epoch
                || !epochs.insert(owner.epoch)
                || self.rooms.contains_key(&owner.room)
                || inbox.len() > self.limits.messages_per_room
                || value.1.len() > MAX_PAYLOAD
            {
                return Err(ErrorKind::InvalidData.into());
            }
            let mut last = 0;
            for event in &inbox {
                if event.payload.is_empty()
                    || event.payload.len() > MAX_PAYLOAD
                    || event.payload.len() > self.limits.max_queued_bytes - self.bytes
                    || event.receipt <= last
                    || event.receipt > self.serial
                {
                    return Err(ErrorKind::InvalidData.into());
                }
                self.bytes += event.payload.len();
                last = event.receipt;
            }
            let mut room = Room::new(
                owner,
                Lease {
                    node: owner.node,
                    id: 0,
                },
            );
            room.inbox = inbox;
            room.value = value;
            self.rooms.insert(owner.room, room);
        }
        Ok(())
    }

    pub(super) fn decode_head(
        &self,
        payload: &[u8],
        realm: u32,
        format: [u8; 4],
    ) -> io::Result<Head> {
        let (head, tail) =
            postcard::take_from_bytes::<Head>(payload).map_err(|_| ErrorKind::InvalidData)?;
        if !tail.is_empty()
            || head.format != format
            || head.realm != realm
            || head.rooms.len() > self.limits.max_rooms
            || head.epoch > self.limits.last_epoch
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(head)
    }

    pub(super) fn full_payload(&self, realm: u32) -> io::Result<Vec<u8>> {
        let rooms: Vec<_> = self
            .rooms
            .values()
            .map(|r| (r.owner, &r.inbox, &r.value))
            .collect();
        let format = if self.overlay.is_some() {
            INCREMENTAL
        } else {
            FORMAT
        };
        postcard::to_allocvec(&(format, realm, self.epoch, self.serial, rooms))
            .map_err(io::Error::other)
    }

    fn persist_room(&mut self, journal: &Journal, id: u64) -> io::Result<()> {
        let Some(overlay) = &mut self.overlay else {
            return self.persist(journal);
        };
        overlay.dirty.insert(id);
        if overlay.dirty.len() > MAX_DIRTY {
            return self.persist(journal);
        }
        let tick = self.revision.checked_add(1).ok_or(ErrorKind::StorageFull)?;
        let rooms: Vec<_> = overlay
            .dirty
            .iter()
            .map(|room| {
                let r = &self.rooms[room];
                (r.owner, &r.inbox, &r.value)
            })
            .collect();
        let payload =
            postcard::to_allocvec(&(overlay.base, overlay.digest.as_bytes(), self.serial, rooms))
                .map_err(io::Error::other)?;
        journal.store.save(&RoomSnapshot {
            room_id: 2,
            epoch: 1,
            tick,
            payload,
        })?;
        self.revision = tick;
        Ok(())
    }

    fn persist(&mut self, journal: &Journal) -> io::Result<()> {
        let tick = self.revision.checked_add(1).ok_or(ErrorKind::StorageFull)?;
        let payload = self.full_payload(journal.realm)?;
        let checkpoint = RoomSnapshot {
            room_id: 1,
            epoch: 1,
            tick,
            payload,
        };
        journal.store.save(&checkpoint)?;
        if self.overlay.is_some() {
            self.overlay = Some(Overlay::at(&checkpoint));
        }
        self.revision = tick;
        Ok(())
    }

    pub(crate) fn commit_request(
        &mut self,
        journal: &Journal,
        expected: Option<u64>,
        lease: &mut Option<Lease>,
        deadline: &mut Instant,
        request: Request,
    ) -> io::Result<Result<Reply, Failure>> {
        let changes = request.change();
        let result = self.apply(expected, lease, deadline, request);
        if result.is_err() || matches!(result, Ok(Reply::Queued(false))) {
            return Ok(result);
        }
        let synced = match changes {
            Change::Volatile => return Ok(result),
            Change::Checkpoint => self.persist(journal),
            Change::Room(room) => self.persist_room(journal, room),
        };
        // The head can be ahead of its floor after a crash, never behind it.
        // Do not acknowledge a mutation until both durable writes succeed.
        let synced = synced.and_then(|()| match &journal.floor {
            Some(floor) => floor.advance(self.revision),
            None => Ok(()),
        });
        if let Err(error) = synced {
            // A failed sync can already have published a new head. Refuse all
            // subsequent reads and writes until an exclusive reopen reconciles it.
            self.sealed = true;
            return Err(error);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    impl Coordinator {
        fn journal(&self) -> &Journal {
            let crate::Backend::File(journal) = &self.1 else {
                panic!("expected file journal")
            };
            journal
        }
    }

    #[test]
    fn independent_floor_rejects_rollback_and_seals_on_write_failure() -> io::Result<()> {
        for incremental in [false, true] {
            let data = tempfile::tempdir()?;
            let floor = tempfile::tempdir()?;
            let open = |mode| {
                Coordinator::new(Limits::default())?.with_journal(data.path(), 0, mode, incremental)
            };
            let create = open(OpenMode::Create)?;
            assert!(
                create
                    .clone()
                    .with_revision_floor(floor.path(), OpenMode::Create)
                    .is_err()
            );
            let coordinator = create.with_revision_floor(floor.path(), OpenMode::Create)?;
            let head = data.path().join("1.room");
            let old = std::fs::read(&head)?;
            let write = |c: &Coordinator| {
                c.lock()?
                    .commit_request(
                        c.journal(),
                        None,
                        &mut None,
                        &mut Instant::now(),
                        Request::Register(1, 2),
                    )?
                    .map_err(io::Error::from)
            };
            write(&coordinator)?;
            drop(coordinator);
            let current = std::fs::read(&head)?;
            std::fs::write(&head, old)?;
            let resume = || {
                open(OpenMode::Resume(1))?.with_revision_floor(floor.path(), OpenMode::Resume(1))
            };
            assert_eq!(resume().err().unwrap().kind(), ErrorKind::InvalidData);
            std::fs::write(&head, current)?;
            let coordinator = resume()?;
            assert_eq!(coordinator.stats()?.revision, 2);
            let marker = floor.path().join("1.room");
            let valid = std::fs::read(&marker)?;
            std::fs::write(&marker, b"corrupt")?;
            assert!(write(&coordinator).is_err());
            assert_eq!(
                coordinator.stats().unwrap_err().kind(),
                ErrorKind::NotConnected
            );
            drop(coordinator);
            assert!(resume().is_err());
            std::fs::write(&marker, valid)?;
            assert_eq!(resume()?.stats()?.revision, 3);
        }
        Ok(())
    }

    #[test]
    fn reject_an_intact_overlay_copied_from_a_different_checkpoint() -> io::Result<()> {
        let a = tempfile::tempdir()?;
        let b = tempfile::tempdir()?;
        for (path, room_id) in [(a.path(), 1), (b.path(), 2)] {
            let c = Coordinator::incremental(path, Limits::default(), OpenMode::Create)?;
            let mut d = c.lock()?;
            let journal = c.journal();
            let mut lease = None;
            let mut deadline = Instant::now();
            let mut apply = |request| {
                d.commit_request(journal, None, &mut lease, &mut deadline, request)?
                    .map_err(io::Error::from)
            };
            apply(Request::Register(1, 2))?;
            // The dirty room is identical. Only the unrelated owner changes.
            apply(Request::Assign(room_id))?;
            let Reply::Owner(active) = apply(Request::Assign(3))? else {
                panic!("missing room")
            };
            apply(Request::WriteValue(active, 0, vec![42]))?;
        }
        std::fs::copy(a.path().join("2.room"), b.path().join("2.room"))?;
        assert_eq!(
            Coordinator::incremental(b.path(), Limits::default(), OpenMode::Resume(1))
                .err()
                .unwrap()
                .kind(),
            ErrorKind::InvalidData
        );
        Ok(())
    }

    #[test]
    fn crash_at_transfer_barriers_preserves_one_decision() -> io::Result<()> {
        if let Some(path) = std::env::var_os("LW_JOURNAL_CHILD") {
            let point = std::env::var("LW_JOURNAL_POINT").unwrap();
            let directory = Coordinator::persistent(path, Limits::default(), OpenMode::Create)?;
            let journal = directory.journal();
            let mut d = directory.lock()?;
            let mut a = None;
            let mut b = None;
            let mut at = Instant::now();
            let mut transition = |lease: &mut Option<Lease>, request: Request| {
                d.commit_request(journal, None, lease, &mut at, request)?
                    .map_err(io::Error::from)
            };
            transition(&mut a, Request::Register(1, 1))?;
            transition(&mut b, Request::Register(2, 1))?;
            let Reply::Owner(old) = transition(&mut a, Request::Assign(42))? else {
                panic!("missing owner")
            };
            let Reply::Transfer(t) = transition(&mut a, Request::Prepare(old, 2))? else {
                panic!("missing reservation")
            };
            if point == "prepared" {
                std::process::exit(0);
            }
            transition(&mut b, Request::Ready(t))?;
            if point == "before_sync" {
                // Lose the in-memory commit immediately before the disk barrier.
                d.apply(None, &mut a, &mut at, Request::Commit(t))
                    .map_err(io::Error::from)?;
            } else {
                transition(&mut a, Request::Commit(t))?;
            }
            // No reply has reached the old or the new writer.
            std::process::exit(0);
        }
        for (point, node, epoch) in [
            ("prepared", 1, 1),
            ("before_sync", 1, 1),
            ("before_ack", 2, 2),
        ] {
            let dir = tempfile::tempdir()?;
            let child = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "directory::journal::tests::crash_at_transfer_barriers_preserves_one_decision",
                ])
                .env("LW_JOURNAL_CHILD", dir.path())
                .env("LW_JOURNAL_POINT", point)
                .status()?;
            assert!(child.success());
            let d = Coordinator::persistent(dir.path(), Limits::default(), OpenMode::Resume(1))?;
            assert_eq!(
                d.owners()?,
                [Owner {
                    room: 42,
                    node,
                    epoch
                }]
            );
            assert_eq!(d.lock()?.epoch, 2);
            assert!(d.lock()?.nodes.is_empty());
            assert!(d.lock()?.pending.is_empty());
        }
        Ok(())
    }

    #[test]
    fn failed_publication_seals_and_corrupt_head_never_falls_back() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let c = Coordinator::persistent(dir.path(), Limits::default(), OpenMode::Create)?;
        let journal = c.journal();
        let mut lease = None;
        let mut at = Instant::now();
        c.lock()?
            .commit_request(journal, None, &mut lease, &mut at, Request::Register(1, 2))?
            .map_err(io::Error::from)?;
        std::fs::create_dir(dir.path().join("1.pending"))?;
        assert!(
            c.lock()?
                .commit_request(journal, None, &mut lease, &mut at, Request::Assign(2))
                .is_err()
        );
        assert!(c.owners().is_err());
        drop(c);
        std::fs::write(dir.path().join("1.room"), b"bad head")?;
        assert!(
            Coordinator::persistent(dir.path(), Limits::default(), OpenMode::Resume(1)).is_err()
        );
        Ok(())
    }
}
