//! Whole-room transfer over a dedicated authenticated, ordered peer stream.
//!
//! 1. Stop room inputs and freeze the source. Prepare the directory reservation.
//! 2. Run [send] on the source and [receive] on the target, each with its own
//!    local store. The payload must contain *all* members, input watermarks,
//!    RNG and pending game state. The codec belongs to the game.
//! 3. After send succeeds, commit through the directory. Only then call
//!    [Staged::start] on the target. Rebind every member to the new handle.
//! 4. Abort and check the old lease before resuming on pre-commit failure.
//!    On a lost commit reply reconcile ownership first. Never infer authority
//!    from a file, a peer acknowledgement, or a transport error.
//!
//! A host must serialize activation per room on each node, renew leases,
//! stop processing on lease loss and fence external writes by owner epoch.
//! Transport integrity and peer authorization remain host responsibilities.

use crate::{Client, Owner, Transfer};
use liltwire::{FrameReader, FrameWriter};
use liltwire_game::{
    FrozenRoom, Game, Room, RoomConfig,
    storage::{RoomSnapshot, SnapshotStore},
};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    task::{JoinHandle, spawn_blocking},
    time::timeout,
};

const CHUNK: usize = 32 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);
const VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u8,
    transfer: Transfer,
    tick: u64,
    len: u64,
    checksum: [u8; 32],
}

fn digest(t: Transfer, tick: u64, payload: &[u8]) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    for field in [
        t.from.room,
        t.from.node,
        t.from.epoch,
        t.to.room,
        t.to.node,
        t.to.epoch,
        tick,
    ] {
        hash.update(&field.to_le_bytes());
    }
    hash.update(payload).finalize().into()
}

async fn store_state(store: &SnapshotStore, snapshot: RoomSnapshot) -> io::Result<RoomSnapshot> {
    let store = store.clone();
    spawn_blocking(move || {
        store.save(&snapshot)?;
        io::Result::Ok(snapshot)
    })
    .await
    .map_err(io::Error::other)?
}

/// Keep the frozen owner until the commit result has been reconciled. The
/// receipt means the target saved, decoded and marked the reservation ready.
pub async fn send<G: Game>(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    store: &SnapshotStore,
    transfer: Transfer,
    frozen: &FrozenRoom<G>,
    encode: impl FnOnce(&G) -> io::Result<Vec<u8>>,
) -> io::Result<()> {
    let snapshot = store_state(
        store,
        RoomSnapshot {
            room_id: transfer.from.room,
            epoch: transfer.from.epoch,
            tick: frozen.tick(),
            payload: encode(frozen.game())?,
        },
    )
    .await?;
    let manifest = Manifest {
        version: VERSION,
        transfer,
        tick: snapshot.tick,
        len: snapshot.payload.len() as u64,
        checksum: digest(transfer, snapshot.tick, &snapshot.payload),
    };
    let header = postcard::to_allocvec(&manifest).map_err(io::Error::other)?;
    timeout(TIMEOUT, async {
        let mut writer = FrameWriter::new(&mut stream, CHUNK + 4, TIMEOUT)?;
        writer.send(&header).await?;
        for chunk in snapshot.payload.chunks(CHUNK) {
            writer.send(chunk).await?;
        }
        let mut reader = FrameReader::new(&mut stream, 36, TIMEOUT)?;
        let receipt = reader.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
        if receipt.as_ref() != manifest.checksum {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    })
    .await?
}

/// Decoded state with no write authority. Start only once, after commit.
pub struct Staged<G: Game> {
    owner: Owner,
    tick: u64,
    game: G,
    config: RoomConfig,
}

impl<G: Game> Staged<G> {
    pub fn owner(&self) -> Owner {
        self.owner
    }
    pub fn tick(&self) -> u64 {
        self.tick
    }

    /// Consumes the staged state. An error leaves the checkpoint on disk.
    pub async fn start(self, node: &mut Client) -> io::Result<(Room<G>, JoinHandle<G>)> {
        node.check(self.owner).await?;
        Room::spawn_at(self.game, self.tick, self.config)
    }
}

/// A target uses its own node-local store. A cancelled transfer can leave an
/// orphan file. A future reservation uses a strictly higher epoch.
pub async fn receive<G: Game>(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    node: &mut Client,
    store: &SnapshotStore,
    expected: Transfer,
    config: RoomConfig,
    decode: impl FnOnce(&[u8]) -> io::Result<G>,
) -> io::Result<Staged<G>> {
    node.validate_transfer(expected).await?;
    let (header, payload) = timeout(TIMEOUT, async {
        let mut reader = FrameReader::new(&mut stream, CHUNK + 4, TIMEOUT)?;
        let bytes = reader.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
        let (header, rest) =
            postcard::take_from_bytes::<Manifest>(&bytes).map_err(|_| ErrorKind::InvalidData)?;
        if !rest.is_empty() || header.version != VERSION || header.transfer != expected {
            return Err(ErrorKind::InvalidData.into());
        }
        config.validate_at(header.tick)?;
        if header.len > store.max_payload() as u64 {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let len = header.len as usize;
        let mut payload = Vec::new();
        payload.try_reserve_exact(len).map_err(io::Error::other)?;
        while payload.len() < len {
            let chunk = reader.recv().await?.ok_or(ErrorKind::UnexpectedEof)?;
            if chunk.len() != CHUNK.min(len - payload.len()) {
                return Err(ErrorKind::InvalidData.into());
            }
            payload.extend_from_slice(&chunk);
        }
        if digest(expected, header.tick, &payload) != header.checksum {
            return Err(ErrorKind::InvalidData.into());
        }
        io::Result::Ok((header, payload))
    })
    .await??;
    let game = decode(&payload)?;
    let owner = expected.to;
    let tick = header.tick;
    store_state(
        store,
        RoomSnapshot {
            room_id: owner.room,
            epoch: owner.epoch,
            tick,
            payload,
        },
    )
    .await?;
    node.ready(expected).await?;
    FrameWriter::new(stream, 36, TIMEOUT)?
        .send(&header.checksum)
        .await?;
    Ok(Staged {
        owner,
        tick,
        game,
        config,
    })
}

async fn read_head(
    store: &SnapshotStore,
    owner: Owner,
    minimum_tick: u64,
) -> io::Result<RoomSnapshot> {
    let store = store.clone();
    let recovery = spawn_blocking(move || store.restore(owner.room))
        .await
        .map_err(io::Error::other)??
        .ok_or(ErrorKind::NotFound)?;
    let snapshot = recovery.snapshot;
    if recovery.used_previous || snapshot.epoch != owner.epoch || snapshot.tick < minimum_tick {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "checkpoint requires reconciliation",
        ));
    }
    Ok(snapshot)
}

/// Rebuild a stopped owner from a verified head. Supply the minimum acceptable
/// tick from trusted game progress. Never silently roll back to a backup.
pub async fn restore<G: Game>(
    store: &SnapshotStore,
    owner: Owner,
    minimum_tick: u64,
    config: RoomConfig,
    decode: impl FnOnce(&[u8]) -> io::Result<G>,
) -> io::Result<Staged<G>> {
    let snapshot = read_head(store, owner, minimum_tick).await?;
    config.validate_at(snapshot.tick)?;
    Ok(Staged {
        owner,
        tick: snapshot.tick,
        game: decode(&snapshot.payload)?,
        config,
    })
}

/// Recover a lost owner after lease expiry. The host must first fence old
/// side effects and provide the previous node's authoritative checkpoint.
/// A failed RPC or local save after the claim requires manual reconciliation:
/// inspect the directory and disk before attempting another activation.
pub async fn recover_expired<G: Game>(
    node: &mut Client,
    store: &SnapshotStore,
    expired: Owner,
    minimum_tick: u64,
    config: RoomConfig,
    decode: impl FnOnce(&[u8]) -> io::Result<G>,
) -> io::Result<Staged<G>> {
    let mut snapshot = read_head(store, expired, minimum_tick).await?;
    let tick = snapshot.tick;
    config.validate_at(tick)?;
    let game = decode(&snapshot.payload)?;
    let owner = node.recover(expired).await?;
    snapshot.epoch = owner.epoch;
    store_state(store, snapshot).await?;
    Ok(Staged {
        owner,
        tick,
        game,
        config,
    })
}
