//! Synchronous room checkpoints for a trusted, local filesystem supporting file
//! locks, hard links, atomic replacement and directory sync. Run blocking I/O
//! off the simulation thread. Use a dedicated directory with a durable parent.
//!
//! The checksum detects accidental damage. Ownership and authorization belong
//! to the host. A recovered checkpoint does not itself grant a write lease.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Read, Write},
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 4] = b"LWRS";
const VERSION: u32 = 1;
const HEADER: usize = 8 + 4 * size_of::<u64>();
const OVERHEAD: usize = HEADER + blake3::OUT_LEN;

/// Store complete game state, including membership and input watermarks.
/// The host chooses and versions the payload codec.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RoomSnapshot {
    pub room_id: u64,
    pub epoch: u64,
    pub tick: u64,
    pub payload: Vec<u8>,
}

/// When used_previous is set, reconcile with the authoritative owner and replay
/// any missing inputs before re-enabling writes.
#[derive(Debug, Eq, PartialEq)]
pub struct Recovery {
    pub snapshot: RoomSnapshot,
    pub used_previous: bool,
}

#[derive(Clone, Debug)]
pub struct SnapshotStore {
    dir: PathBuf,
    max_payload: usize,
}

impl SnapshotStore {
    /// Largest serialized game state accepted by this store.
    pub fn max_payload(&self) -> usize {
        self.max_payload
    }

    /// Persist the initial view, then the newest available state after at
    /// least `every_ticks` more steps and the last published view at closure.
    /// Use only with complete, immutable recovery snapshots. A public view
    /// that omits private game state is not sufficient for recovery.
    ///
    /// One blocking write at a time. Slow disks skip intermediate ticks.
    /// Supervise this future and the game owner separately: a closed stream
    /// does not distinguish clean shutdown from a panic. Await the recorder
    /// before transfer. Cancellation cannot interrupt an in-flight file sync.
    pub async fn record<S: Send + Sync + 'static>(
        self,
        room_id: u64,
        epoch: u64,
        mut snapshots: crate::Subscriber<S>,
        every_ticks: u64,
        encode: impl Fn(&S) -> io::Result<Vec<u8>> + Send + Sync + 'static,
    ) -> io::Result<u64> {
        if room_id == 0 || epoch == 0 || every_ticks == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let encode = std::sync::Arc::new(encode);
        let mut view = snapshots.latest();
        loop {
            let tick = view.tick;
            let store = self.clone();
            let codec = encode.clone();
            tokio::task::spawn_blocking(move || {
                store.save(&RoomSnapshot {
                    room_id,
                    epoch,
                    tick,
                    payload: codec(&view.state)?,
                })
            })
            .await
            .map_err(io::Error::other)??;
            loop {
                if let Some(next) = snapshots.changed().await {
                    if next.tick - tick >= every_ticks {
                        view = next;
                        break;
                    }
                } else {
                    view = snapshots.latest();
                    if view.tick == tick {
                        return Ok(tick);
                    }
                    break;
                }
            }
        }
    }

    /// The limit applies to each encoded payload, including reads after restart.
    pub fn open(dir: impl AsRef<Path>, max_payload: usize) -> io::Result<Self> {
        if max_payload == 0 || max_payload > isize::MAX as usize - OVERHEAD {
            return Err(ErrorKind::InvalidInput.into());
        }
        fs::create_dir_all(&dir)?;
        let dir = fs::canonicalize(dir)?;
        if let Some(parent) = dir.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(Self { dir, max_payload })
    }

    fn lock(&self, room_id: u64, exclusive: bool) -> io::Result<File> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join(format!("{room_id}.lock")))?;
        if exclusive {
            lock.lock()?;
        } else {
            lock.lock_shared()?;
        }
        Ok(lock)
    }

    /// Serialize writers per room. Epoch and tick are each monotonic. Repeating
    /// an identical save is safe, including after a sync error with unknown outcome.
    /// Refuse to overwrite a damaged head until the host repairs its history.
    pub fn save(&self, snapshot: &RoomSnapshot) -> io::Result<()> {
        let id = snapshot.room_id;
        if id == 0 || snapshot.epoch == 0 || snapshot.payload.len() > self.max_payload {
            return Err(ErrorKind::InvalidInput.into());
        }
        let _lock = self.lock(id, true)?;
        let head = self.dir.join(format!("{id}.room"));
        let previous = self.dir.join(format!("{id}.previous"));
        let dir = File::open(&self.dir)?;
        let current = self.read(&head, id)?;
        if let Some(old) = &current {
            if snapshot == old {
                return dir.sync_all();
            }
            if snapshot.epoch < old.epoch
                || snapshot.tick < old.tick
                || (snapshot.epoch == old.epoch && snapshot.tick == old.tick)
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "stale or conflicting checkpoint",
                ));
            }
        } else if previous.try_exists()? {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "missing current checkpoint",
            ));
        }
        let stage = self.dir.join(format!("{id}.pending"));
        // A previous writer may have stopped before publication. Never truncate
        // a leftover link, even when it names the current checkpoint.
        remove_if_present(&stage)?;
        let mut file = File::create_new(&stage)?;
        let mut header = [0u8; HEADER];
        header[..4].copy_from_slice(MAGIC);
        header[4..8].copy_from_slice(&VERSION.to_le_bytes());
        header[8..16].copy_from_slice(&id.to_le_bytes());
        header[16..24].copy_from_slice(&snapshot.epoch.to_le_bytes());
        header[24..32].copy_from_slice(&snapshot.tick.to_le_bytes());
        header[32..].copy_from_slice(&(snapshot.payload.len() as u64).to_le_bytes());
        file.write_all(&header)?;
        file.write_all(&snapshot.payload)?;
        file.write_all(checksum(&header, &snapshot.payload).as_bytes())?;
        file.sync_all()?;
        drop(file);

        if current.is_some() {
            // Keep the current name readable until the final atomic replacement.
            let link = self.dir.join(format!("{id}.link"));
            remove_if_present(&link)?;
            fs::hard_link(&head, &link)?;
            fs::rename(link, previous)?;
            dir.sync_all()?;
        }
        fs::rename(stage, head)?;
        dir.sync_all()
    }

    /// Return the newest valid state. Use restore() for explicit fallback status.
    pub fn load(&self, room_id: u64) -> io::Result<Option<RoomSnapshot>> {
        Ok(self.restore(room_id)?.map(|r| r.snapshot))
    }

    /// Fall back only on a missing or corrupt head. Propagate I/O errors, size
    /// policy mismatches and unsupported versions instead of silently rolling back.
    pub fn restore(&self, room_id: u64) -> io::Result<Option<Recovery>> {
        if room_id == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let head = self.dir.join(format!("{room_id}.room"));
        let previous = self.dir.join(format!("{room_id}.previous"));
        // Lookups for unknown rooms should not create lock files.
        if !head.try_exists()? && !previous.try_exists()? {
            return Ok(None);
        }
        let _lock = self.lock(room_id, false)?;
        let damaged = match self.read(&head, room_id) {
            Ok(Some(snapshot)) => {
                return Ok(Some(Recovery {
                    snapshot,
                    used_previous: false,
                }));
            }
            Ok(None) => None,
            Err(e) if matches!(e.kind(), ErrorKind::InvalidData | ErrorKind::UnexpectedEof) => {
                Some(e)
            }
            Err(e) => return Err(e),
        };
        match self.read(&previous, room_id)? {
            Some(snapshot) => Ok(Some(Recovery {
                snapshot,
                used_previous: true,
            })),
            None => damaged.map_or(Ok(None), Err),
        }
    }

    fn read(&self, path: &Path, room_id: u64) -> io::Result<Option<RoomSnapshot>> {
        let mut file = match File::open(path) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            result => result?,
        };
        let mut header = [0u8; HEADER];
        file.read_exact(&mut header)?;
        if &header[..4] != MAGIC {
            return Err(ErrorKind::InvalidData.into());
        }
        if header[4..8] != VERSION.to_le_bytes() {
            return Err(ErrorKind::Unsupported.into());
        }
        let field = |start| u64::from_le_bytes(header[start..start + 8].try_into().unwrap());
        let epoch = field(16);
        let len = field(32);
        if field(8) != room_id
            || epoch == 0
            || file.metadata()?.len().checked_sub(OVERHEAD as u64) != Some(len)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        if len > self.max_payload as u64 {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let mut payload = Vec::new();
        payload
            .try_reserve_exact(len as usize)
            .map_err(io::Error::other)?;
        payload.resize(len as usize, 0);
        file.read_exact(&mut payload)?;
        let mut digest = [0; blake3::OUT_LEN];
        file.read_exact(&mut digest)?;
        if checksum(&header, &payload).as_bytes() != &digest {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "room checkpoint checksum mismatch",
            ));
        }
        Ok(Some(RoomSnapshot {
            room_id,
            epoch,
            tick: field(24),
            payload,
        }))
    }
}

fn checksum(header: &[u8; HEADER], payload: &[u8]) -> blake3::Hash {
    blake3::Hasher::new()
        .update(header)
        .update(payload)
        .finalize()
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}
