//! Real loopback directory and separate, bounded snapshot transport.
use liltwire::{Tcp, TcpConfig};
use liltwire_cluster::{Client, Coordinator, Limits, Owner, transfer};
use liltwire_game::{
    Game, Room, RoomConfig,
    storage::{RoomSnapshot, SnapshotStore},
};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::net::{TcpListener, TcpStream};

const LIMIT: usize = 128 * 1024;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Match {
    // Per-player high watermarks and score are authoritative game state.
    members: [(u64, u64, u64); 2],
    terrain: Vec<u8>,
}

impl Match {
    fn new() -> Self {
        Self {
            members: [(17, 0, 0), (24, 0, 0)],
            terrain: vec![7; 90000],
        }
    }
    fn encode(&self) -> io::Result<Vec<u8>> {
        postcard::to_allocvec(self).map_err(io::Error::other)
    }
    fn decode(payload: &[u8]) -> io::Result<Self> {
        let (game, rest) = postcard::take_from_bytes::<Self>(payload).map_err(io::Error::other)?;
        if !rest.is_empty() || game.terrain.len() != 90000 {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(game)
    }
}

impl Game for Match {
    type Command = (u64, u64);
    type Snapshot = [(u64, u64, u64); 2];
    fn apply(&mut self, (id, seq): Self::Command) {
        for (member, last, score) in &mut self.members {
            if *member == id && *last < seq {
                *last = seq;
                *score += 1;
            }
        }
    }
    fn tick(&mut self, _: u64) {}
    fn snapshot(&self) -> Self::Snapshot {
        self.members
    }
}

async fn node(directory: &Coordinator, id: u64) -> io::Result<Client> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let client = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let server = listener.accept().await?;
    let directory = directory.clone();
    tokio::spawn(async move { directory.serve_as(server, id).await });
    Client::register(client, id, 8).await
}

async fn wire() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let first = TcpStream::connect(listener.local_addr()?).await?;
    Ok((first, listener.accept().await?.0))
}

#[tokio::test]
async fn whole_room_moves_once_and_survives_loss_of_in_memory_stage() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut a = node(&directory, 1).await?;
    let mut b = node(&directory, 2).await?;
    let owner = a.assign(42).await?;
    let base = tempfile::tempdir()?;
    let source = SnapshotStore::open(base.path().join("a"), LIMIT)?;
    let target = SnapshotStore::open(base.path().join("b"), LIMIT)?;
    let config = RoomConfig::default();
    let (room, mut task) = Room::spawn(Match::new(), config)?;
    room.try_send((17, 1)).unwrap();
    room.try_send((24, 7)).unwrap();
    let frozen = room.freeze(&mut task).await?;
    let tick = frozen.tick();
    assert!(room.try_send((17, 2)).is_err());
    let t = a.prepare(owner, 2).await?;
    let (x, y) = wire().await?;
    let (sent, received) = tokio::join!(
        transfer::send(x, &source, t, &frozen, Match::encode),
        transfer::receive(y, &mut b, &target, t, config, Match::decode),
    );
    sent?;
    let staged = received?;
    assert_eq!(staged.tick(), tick);
    assert_eq!(staged.owner(), t.to);
    assert_eq!(
        staged.start(&mut b).await.err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    let next = a.commit(t).await?;
    assert!(a.check(owner).await.is_err());
    assert!(b.check(next).await.is_ok());
    drop(target);
    let reopened = SnapshotStore::open(base.path().join("b"), LIMIT)?;
    assert!(
        transfer::restore(&reopened, owner, tick, config, Match::decode)
            .await
            .is_err()
    );
    assert!(
        transfer::restore(&reopened, next, tick + 1, config, Match::decode)
            .await
            .is_err()
    );
    let recovered = transfer::restore(&reopened, next, tick, config, Match::decode).await?;
    let (target, mut task) = recovered.start(&mut b).await?;
    let state = target.subscribe().latest();
    assert_eq!(state.tick, tick);
    assert_eq!(state.state, [(17, 1, 1), (24, 7, 1)]);
    target.try_send((24, 7)).unwrap();
    target.try_send((17, 2)).unwrap();
    let after = target.freeze(&mut task).await?;
    assert_eq!(after.game().members, [(17, 2, 2), (24, 7, 1)]);
    assert_eq!(after.game().terrain, frozen.game().terrain);
    assert!(after.tick() > tick);
    Ok(())
}

#[tokio::test]
async fn receiver_failure_never_grants_a_lease_and_source_can_resume() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut a = node(&directory, 1).await?;
    let mut b = node(&directory, 2).await?;
    let owner = a.assign(8).await?;
    let dir = tempfile::tempdir()?;
    let source = SnapshotStore::open(dir.path().join("src"), LIMIT)?;
    let target = SnapshotStore::open(dir.path().join("dst"), 300)?;
    let (room, mut task) = Room::spawn(Match::new(), RoomConfig::default())?;
    room.try_send((17, 1)).unwrap();
    let stopped = room.freeze(&mut task).await?;
    let t = a.prepare(owner, 2).await?;
    let (x, y) = wire().await?;
    let (sent, received) = tokio::join!(
        transfer::send(x, &source, t, &stopped, Match::encode),
        transfer::receive(y, &mut b, &target, t, RoomConfig::default(), Match::decode),
    );
    assert!(sent.is_err());
    assert_eq!(received.err().unwrap().kind(), ErrorKind::FileTooLarge);
    assert!(target.load(8)?.is_none());
    assert_eq!(a.commit(t).await.unwrap_err().kind(), ErrorKind::WouldBlock);
    a.abort(t).await?;
    a.check(owner).await?;
    let (resumed, mut task) = stopped.resume()?;
    resumed.try_send((24, 1)).unwrap();
    assert_eq!(
        resumed.freeze(&mut task).await?.game().members,
        [(17, 1, 1), (24, 1, 1)]
    );
    Ok(())
}

fn snapshot(owner: Owner, tick: u64) -> RoomSnapshot {
    RoomSnapshot {
        room_id: owner.room,
        epoch: owner.epoch,
        tick,
        payload: Match::new().encode().unwrap(),
    }
}

#[tokio::test]
async fn target_checkpoint_conflict_blocks_ready_and_preserves_both_heads() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut source = node(&directory, 1).await?;
    let mut target = node(&directory, 2).await?;
    let owner = source.assign(31).await?;
    let dir = tempfile::tempdir()?;
    let src = SnapshotStore::open(dir.path().join("src"), LIMIT)?;
    let dst = SnapshotStore::open(dir.path().join("dst"), LIMIT)?;
    let config = RoomConfig::default();
    let (room, mut task) = Room::spawn(Match::new(), config)?;
    let frozen = room.freeze(&mut task).await?;
    let pending = source.prepare(owner, 2).await?;

    // The incoming bytes fit and decode, but the store must reject rollback.
    let newer = snapshot(pending.to, frozen.tick() + 1);
    dst.save(&newer)?;
    let (x, y) = wire().await?;
    let (sent, received) = tokio::join!(
        transfer::send(x, &src, pending, &frozen, Match::encode),
        transfer::receive(y, &mut target, &dst, pending, config, Match::decode),
    );
    assert_eq!(received.err().unwrap().kind(), ErrorKind::InvalidInput);
    assert!(sent.is_err());
    assert_eq!(src.load(31)?, Some(snapshot(owner, frozen.tick())));
    assert_eq!(dst.load(31)?, Some(newer));
    assert_eq!(
        source.commit(pending).await.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    source.abort(pending).await?;
    source.check(owner).await
}

#[tokio::test]
async fn loss_of_node_requires_a_new_epoch_and_an_authoritative_head() -> io::Result<()> {
    let directory = Coordinator::new(Limits::default())?;
    let mut a = node(&directory, 1).await?;
    let owner = a.assign(7).await?;
    let dir = tempfile::tempdir()?;
    let store = SnapshotStore::open(dir.path(), LIMIT)?;
    store.save(&snapshot(owner, 11))?;
    drop(a);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let mut b = node(&directory, 2).await?;
    let config = RoomConfig::default();
    assert!(
        transfer::recover_expired(&mut b, &store, owner, 12, config, Match::decode)
            .await
            .is_err()
    );
    assert_eq!(b.inspect(7).await?, owner);
    let staged =
        transfer::recover_expired(&mut b, &store, owner, 11, config, Match::decode).await?;
    let next = staged.owner();
    assert!(next.epoch > owner.epoch);
    assert_eq!(store.load(7)?.unwrap().epoch, next.epoch);
    let (game, mut task) = staged.start(&mut b).await?;
    game.freeze(&mut task).await?;
    store.save(&snapshot(next, 12))?;
    std::fs::write(dir.path().join("7.room"), b"partial")?;
    assert!(store.restore(7)?.unwrap().used_previous);
    assert!(
        transfer::restore(&store, next, 11, config, Match::decode)
            .await
            .is_err()
    );
    Ok(())
}
