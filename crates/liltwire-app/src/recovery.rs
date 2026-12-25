//! Fenced, immutable room checkpoints for a persistent coordinator.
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
use std::io::{self, ErrorKind};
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
    fn decode(bytes: &[u8], owner: Owner) -> io::Result<Self> {
        let (head, rest) =
            postcard::take_from_bytes::<Self>(bytes).map_err(|_| ErrorKind::InvalidData)?;
        if !rest.is_empty()
            || head.magic != MAGIC
            || head.room != owner.room
            || head.epoch == 0
            || head.epoch > owner.epoch
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(head)
    }

    fn key(&self) -> String {
        format!("archive:v1:{}", blake3::Hash::from(self.digest))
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

    /// Save a newer tick under the exact current lease. Use expected revision
    /// zero for a new room. Retrying the last identical save returns its revision.
    /// A failed publication may leave an unreachable blob. A lost reply may
    /// follow a successful publication. Read the head before retrying.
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
        let bytes = RoomSnapshot {
            room_id: owner.room,
            epoch: owner.epoch,
            tick,
            payload,
        }
        .encode()?;
        if bytes.len() > self.0.max_payload() {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let head = Head {
            magic: MAGIC,
            room: owner.room,
            epoch: owner.epoch,
            tick,
            digest: *blake3::hash(&bytes).as_bytes(),
        };
        if revision != 0 {
            let old = Head::decode(&previous, owner)?;
            if old == head {
                if self.0.get(&head.key()).await?.as_ref() != Some(&bytes) {
                    return Err(ErrorKind::InvalidData.into());
                }
                self.recheck(client, owner, revision, &previous).await?;
                return Ok(revision);
            }
            if expected != revision {
                return Err(ErrorKind::AlreadyExists.into());
            }
            if tick <= old.tick {
                return Err(ErrorKind::InvalidInput.into());
            }
        } else if !previous.is_empty() {
            return Err(ErrorKind::InvalidData.into());
        }

        let key = head.key();
        if !self.0.compare_exchange(&key, None, &bytes).await?
            && self.0.get(&key).await?.as_ref() != Some(&bytes)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        // Uploading a blob does not grant authority. This second RPC checks
        // both ownership and the version after any slow external storage I/O.
        let encoded = postcard::to_allocvec(&head).map_err(io::Error::other)?;
        client.write_value(owner, revision, &encoded).await
    }

    /// Read the last published state, including one inherited from a prior
    /// owner after a crash. Its epoch records the original writer only.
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
        let head = Head::decode(&bytes, owner)?;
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
