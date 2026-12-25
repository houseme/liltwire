//! Fenced, immutable room checkpoints and named business records for a persistent coordinator.
//!
//! Reserve the coordinator's per-room value exclusively for this protocol.
//! All replicas must share durable, non-evicting blob storage. Only the
//! directory's current pointer can publish a blob. Never restore by scanning
//! for a newer blob or by guessing the previous owner's epoch.

use crate::{
    cluster::{Client, Owner},
    game::{
        Game, Room, RoomConfig,
        storage::{CheckpointStore, RoomSnapshot},
    },
    storage::Database,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
};
use tokio::task::JoinHandle;

const MAGIC: [u8; 4] = *b"LWA1";

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Head {
    magic: [u8; 4],
    room: u64,
    epoch: u64,
    tick: u64,
    digest: [u8; 32],
}

impl Head {
    fn key(&self) -> String {
        format!("archive:v1:{}", blake3::Hash::from(self.digest))
    }
}

// LWA1 stays readable for checkpoint-only rooms. LWA2 atomically replaces
// the single pointer with a writer-bound index. Each digest addresses immutable
// content, and the directory slot is the sole source of publication order.
const INDEX_MAGIC: [u8; 4] = *b"LWA2";
const MAX_RECORDS: usize = 64;

#[derive(Serialize, Deserialize)]
struct Index {
    magic: [u8; 4],
    writer: Owner,
    checkpoint: Option<Head>,
    records: BTreeMap<String, [u8; 32]>,
}

fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
}

impl Index {
    fn decode(owner: Owner, revision: u64, bytes: &[u8]) -> io::Result<Self> {
        let index = if revision == 0 && bytes.is_empty() {
            Self {
                magic: INDEX_MAGIC,
                writer: owner,
                checkpoint: None,
                records: BTreeMap::new(),
            }
        } else if bytes.starts_with(&MAGIC) {
            let (head, tail) =
                postcard::take_from_bytes::<Head>(bytes).map_err(|_| ErrorKind::InvalidData)?;
            if !tail.is_empty() {
                return Err(ErrorKind::InvalidData.into());
            }
            Self {
                magic: INDEX_MAGIC,
                writer: owner,
                checkpoint: Some(head),
                records: BTreeMap::new(),
            }
        } else if bytes.starts_with(&INDEX_MAGIC) {
            let (index, tail) =
                postcard::take_from_bytes::<Self>(bytes).map_err(|_| ErrorKind::InvalidData)?;
            if !tail.is_empty()
                || index.records.is_empty()
                || index.records.len() > MAX_RECORDS
                || index.records.keys().any(|name| !valid_name(name))
                || index.writer.room != owner.room
                || index.writer.node == 0
                || index.writer.epoch == 0
                || index.writer.epoch > owner.epoch
                || (index.writer.epoch == owner.epoch && index.writer != owner)
            {
                return Err(ErrorKind::InvalidData.into());
            }
            index
        } else {
            return Err(ErrorKind::InvalidData.into());
        };
        if (revision == 0 && !bytes.is_empty())
            || index.checkpoint.as_ref().is_some_and(|h| {
                h.magic != MAGIC
                    || h.room != owner.room
                    || h.epoch == 0
                    || h.epoch > index.writer.epoch
            })
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(index)
    }

    fn encode(&self) -> io::Result<Vec<u8>> {
        // Preserve the original wire format until named records are used.
        if self.records.is_empty() {
            let head = self.checkpoint.as_ref().ok_or(ErrorKind::InvalidData)?;
            return postcard::to_allocvec(head).map_err(io::Error::other);
        }
        postcard::to_allocvec(self).map_err(io::Error::other)
    }
}

fn record_key(digest: [u8; 32]) -> String {
    format!("record:v1:{}", blake3::Hash::from(digest))
}

/// A staged change that becomes visible at the directory commit. The reply
/// from [Self::publish] may be lost after the commit.
/// Keep this value for retry while the original owner still holds the lease.
#[must_use]
pub struct PendingRoomWrite {
    owner: Owner,
    expected: u64,
    bytes: Vec<u8>,
}

impl PendingRoomWrite {
    /// Publish the index under the original room lease and expected revision.
    /// A retry succeeds only while this exact publication is still current.
    ///
    /// # Errors
    ///
    /// Fails if the lease expires, migration freezes the room or the writer loses ownership. A
    /// competing revision returns `AlreadyExists`. After a transport failure inspect the
    /// published version using a live connection.
    pub async fn publish(&self, client: &mut Client) -> io::Result<u64> {
        match client
            .write_value(self.owner, self.expected, &self.bytes)
            .await
        {
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                let (revision, bytes) = client.read_value(self.owner).await?;
                if self.expected.checked_add(1) == Some(revision) && self.bytes == bytes {
                    Ok(revision)
                } else {
                    Err(e)
                }
            }
            result => result,
        }
    }
}

/// Archive large, complete simulation checkpoints without retaining them
/// in the coordinator. The directory revision is the compare-and-swap token.
#[derive(Clone)]
pub struct RoomArchive(Database);

impl RoomArchive {
    /// Use a dedicated namespace and budget for encoded headers and payload.
    pub fn new(database: Database) -> Self {
        Self(database)
    }

    async fn store_blob(&self, key: &str, bytes: &[u8]) -> io::Result<()> {
        if !self.0.compare_exchange(key, None, bytes).await?
            && self.0.get(key).await?.as_deref() != Some(bytes)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    /// Stage 1–64 named values and optionally a newer simulation checkpoint.
    /// Names use ASCII letters, digits, dot, underscore or hyphen (1–64 bytes).
    /// Up to 64 names are retained per room. A batch shares one revision and
    /// the database payload budget. Unmentioned values survive publication.
    /// Keep a dedicated namespace. Never read staged blobs as published data.
    ///
    /// # Errors
    ///
    /// Rejects invalid or duplicate names, excess total bytes, a stale revision and a
    /// non-increasing tick. Exhausting the room name budget returns `StorageFull`. A failed or
    /// cancelled upload can leave unreferenced blobs.
    pub async fn stage(
        &self,
        client: &mut Client,
        owner: Owner,
        expected: u64,
        checkpoint: Option<(u64, Vec<u8>)>,
        records: &[(&str, &[u8])],
    ) -> io::Result<PendingRoomWrite> {
        if !(1..=MAX_RECORDS).contains(&records.len()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut budget = self.0.max_payload();
        let mut changes = BTreeMap::new();
        for &(name, value) in records {
            if !valid_name(name) || changes.insert(name, value).is_some() {
                return Err(ErrorKind::InvalidInput.into());
            }
            budget = budget
                .checked_sub(value.len())
                .ok_or(ErrorKind::FileTooLarge)?;
        }
        let (revision, bytes) = client.read_value(owner).await?;
        if expected != revision {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let mut index = Index::decode(owner, revision, &bytes)?;
        index.writer = owner;
        for (name, value) in &changes {
            index
                .records
                .insert((*name).to_owned(), *blake3::hash(value).as_bytes());
        }
        if index.records.len() > MAX_RECORDS {
            return Err(ErrorKind::StorageFull.into());
        }
        if let Some((tick, payload)) = checkpoint {
            if index
                .checkpoint
                .as_ref()
                .is_some_and(|old| tick <= old.tick)
            {
                return Err(ErrorKind::InvalidInput.into());
            }
            let (head, blob) = Self::snapshot_blob(owner, tick, payload, budget)?;
            self.store_blob(&head.key(), &blob).await?;
            index.checkpoint = Some(head);
        }
        // Only the small index travels in the bounded coordinator RPC.
        for (name, value) in changes {
            self.store_blob(&record_key(index.records[name]), value)
                .await?;
        }
        Ok(PendingRoomWrite {
            owner,
            expected,
            bytes: index.encode()?,
        })
    }

    /// Read one committed value and its shared revision. Missing names differ
    /// from empty values. Compare revisions before combining multiple reads.
    ///
    /// # Errors
    ///
    /// Rejects invalid names, malformed indexes, missing referenced blobs or digest mismatches.
    /// A concurrent publication during the fetch returns `AlreadyExists`.
    pub async fn read_record(
        &self,
        client: &mut Client,
        owner: Owner,
        name: &str,
    ) -> io::Result<(u64, Option<Vec<u8>>)> {
        if !valid_name(name) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let (revision, bytes) = client.read_value(owner).await?;
        let index = Index::decode(owner, revision, &bytes)?;
        let Some(digest) = index.records.get(name) else {
            return Ok((revision, None));
        };
        let value = self
            .0
            .get(&record_key(*digest))
            .await?
            .ok_or(ErrorKind::InvalidData)?;
        if blake3::hash(&value).as_bytes() != digest {
            return Err(ErrorKind::InvalidData.into());
        }
        self.recheck(client, owner, revision, &bytes).await?;
        Ok((revision, Some(value)))
    }

    fn snapshot_blob(
        owner: Owner,
        tick: u64,
        payload: Vec<u8>,
        limit: usize,
    ) -> io::Result<(Head, Vec<u8>)> {
        if payload.len() > limit {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let bytes = RoomSnapshot {
            room_id: owner.room,
            epoch: owner.epoch,
            tick,
            payload,
        }
        .encode()?;
        if bytes.len() > limit {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let head = Head {
            magic: MAGIC,
            room: owner.room,
            epoch: owner.epoch,
            tick,
            digest: *blake3::hash(&bytes).as_bytes(),
        };

        Ok((head, bytes))
    }

    /// Save a newer tick under the exact current lease. Use expected revision
    /// zero for a new room. Retrying the last identical save returns its revision.
    /// A failed publication may leave an unreachable blob. A lost reply may
    /// follow a successful publication. Read the head before retrying.
    ///
    /// # Errors
    ///
    /// Rejects oversized checkpoints, conflicting revisions and tick regression. Storage or RPC
    /// failures may occur after publication. Read the current head before resuming.
    pub async fn save(
        &self,
        client: &mut Client,
        owner: Owner,
        expected: u64,
        tick: u64,
        payload: Vec<u8>,
    ) -> io::Result<u64> {
        if payload.len() > self.0.max_payload() {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let (revision, previous) = client.read_value(owner).await?;
        if revision != expected && Some(revision) != expected.checked_add(1) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let (head, bytes) = Self::snapshot_blob(owner, tick, payload, self.0.max_payload())?;
        let mut index = Index::decode(owner, revision, &previous)?;
        if let Some(old) = &index.checkpoint {
            if old == &head {
                if self.0.get(&head.key()).await?.as_ref() != Some(&bytes) {
                    return Err(ErrorKind::InvalidData.into());
                }
                self.recheck(client, owner, revision, &previous).await?;
                return Ok(revision);
            }
            if expected == revision && tick <= old.tick {
                return Err(ErrorKind::InvalidInput.into());
            }
        }
        if expected != revision {
            return Err(ErrorKind::AlreadyExists.into());
        }
        self.store_blob(&head.key(), &bytes).await?;
        index.writer = owner;
        index.checkpoint = Some(head);
        // Uploading a blob does not grant authority. This second RPC checks
        // both ownership and the version after any slow external storage I/O.
        let encoded = index.encode()?;
        client.write_value(owner, revision, &encoded).await
    }

    /// Read the last published state, including one inherited from a prior
    /// owner after a crash. Its epoch records the original writer only.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` if no checkpoint has been published. Rejects stale ticks, broken
    /// references and digest mismatches. A changed revision invalidates the read.
    pub async fn load(
        &self,
        client: &mut Client,
        owner: Owner,
        minimum_tick: u64,
    ) -> io::Result<(u64, RoomSnapshot)> {
        let (revision, bytes) = client.read_value(owner).await?;
        if revision == 0 {
            return Err(ErrorKind::NotFound.into());
        }
        let head = Index::decode(owner, revision, &bytes)?
            .checkpoint
            .ok_or(ErrorKind::NotFound)?;
        if head.tick < minimum_tick {
            return Err(ErrorKind::InvalidData.into());
        }
        let blob = self
            .0
            .get(&head.key())
            .await?
            .ok_or(ErrorKind::InvalidData)?;
        if blake3::hash(&blob).as_bytes() != &head.digest {
            return Err(ErrorKind::InvalidData.into());
        }
        let snapshot = RoomSnapshot::decode(&blob, owner.room, self.0.max_payload())?;
        if snapshot.tick != head.tick || snapshot.epoch != head.epoch {
            return Err(ErrorKind::InvalidData.into());
        }
        self.recheck(client, owner, revision, &bytes).await?;
        Ok((revision, snapshot))
    }

    async fn recheck(
        &self,
        client: &mut Client,
        owner: Owner,
        revision: u64,
        bytes: &[u8],
    ) -> io::Result<()> {
        let (current, head) = client.read_value(owner).await?;
        if current != revision || bytes != head {
            return Err(ErrorKind::AlreadyExists.into());
        }
        Ok(())
    }

    /// After inspecting and recovering an expired assignment, restore its
    /// committed snapshot and check authority again after application decoding.
    /// The host must serialize activation and supervise lease renewal.
    ///
    /// # Errors
    ///
    /// Propagates load, configuration and decoder failures. If the final lease or revision
    /// check fails, no room task is started.
    pub async fn start<G: Game>(
        &self,
        client: &mut Client,
        owner: Owner,
        minimum_tick: u64,
        config: RoomConfig,
        decode: impl FnOnce(&[u8]) -> io::Result<G>,
    ) -> io::Result<(u64, Room<G>, JoinHandle<G>)> {
        let (revision, snapshot) = self.load(client, owner, minimum_tick).await?;
        config.validate_at(snapshot.tick)?;
        let game = decode(&snapshot.payload)?;
        if client.read_value(owner).await?.0 != revision {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let (room, task) = Room::spawn_at(game, snapshot.tick, config)?;
        Ok((revision, room, task))
    }
}
