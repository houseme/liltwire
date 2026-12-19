//! Three loopback processes: a coordinator, a source and a target.
//! All sockets and checkpoint directories are ephemeral. No external services.
use liltwire::{Tcp, TcpConfig};
use liltwire_cluster::{Client, Coordinator, Limits, Owner, Transfer, transfer};
use liltwire_game::{Game, Room, RoomConfig, storage::SnapshotStore};
use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Command,
    task::JoinSet,
    time::{sleep, timeout},
};

const ROOM: u64 = 42;
const LOOPBACK: &str = "127.0.0.1:0";

struct Round([u8; 2]);

impl Game for Round {
    type Command = usize;
    type Snapshot = [u8; 2];
    fn apply(&mut self, member: usize) {
        self.0[member] += 1;
    }
    fn tick(&mut self, _: u64) {}
    fn snapshot(&self) -> Self::Snapshot {
        self.0
    }
}

fn local(value: &str) -> io::Result<SocketAddr> {
    value
        .parse::<SocketAddr>()
        .ok()
        .filter(|addr| addr.ip().is_loopback())
        .ok_or(ErrorKind::InvalidInput.into())
}

async fn source(mut client: Client, peer: SocketAddr, store: SnapshotStore) -> io::Result<()> {
    let owner = client.assign(ROOM).await?;
    client.check(owner).await?;
    let (room, mut task) = Room::spawn(Round([0, 0]), RoomConfig::default())?;
    room.try_send(0).unwrap();
    room.try_send(1).unwrap();
    let frozen = room.freeze(&mut task).await?;
    let reservation = client.prepare(owner, 2).await?;
    let mut stream = TcpStream::connect(peer).await?;
    // Only the epochs are dynamic in this two-node example. The destination
    // independently validates the reservation with the coordinator.
    stream.write_u64_le(owner.epoch).await?;
    stream.write_u64_le(reservation.to.epoch).await?;
    transfer::send(stream, &store, reservation, &frozen, |game| {
        Ok(game.0.to_vec())
    })
    .await?;
    let next = client.commit(reservation).await?;
    assert!(client.check(owner).await.is_err());
    assert!(client.send(next, 1, b"hit:1").await?);
    eprintln!(
        "source committed room={} tick={} epoch={} -> {}",
        ROOM,
        frozen.tick(),
        owner.epoch,
        next.epoch
    );
    Ok(())
}

async fn target(mut client: Client, store: SnapshotStore) -> io::Result<()> {
    let listener = TcpListener::bind(LOOPBACK).await?;
    println!("{}", listener.local_addr()?);
    let (mut stream, _) = listener.accept().await?;
    let transfer = Transfer {
        from: Owner {
            room: ROOM,
            node: 1,
            epoch: stream.read_u64_le().await?,
        },
        to: Owner {
            room: ROOM,
            node: 2,
            epoch: stream.read_u64_le().await?,
        },
    };
    let staged = transfer::receive(
        stream,
        &mut client,
        &store,
        transfer,
        RoomConfig::default(),
        |data| Ok(Round(data.try_into().map_err(|_| ErrorKind::InvalidData)?)),
    )
    .await?;
    loop {
        match client.lookup(ROOM).await {
            Ok(owner) if owner == transfer.to => break,
            Err(e) if e.kind() == ErrorKind::WouldBlock => sleep(Duration::from_millis(5)).await,
            _ => return Err(io::Error::other("room was not committed to this node")),
        }
    }
    let (room, mut task) = staged.start(&mut client).await?;
    assert_eq!(room.subscribe().latest().state, [1, 1]);
    let message = loop {
        if let Some(item) = client.poll(transfer.to).await? {
            break item;
        }
        sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(
        (message.sender, message.payload.as_slice()),
        (1, b"hit:1".as_slice())
    );
    room.try_send(1).unwrap();
    let finished = room.freeze(&mut task).await?;
    assert_eq!(finished.game().0, [1, 2]);
    client.ack(transfer.to, message.receipt).await?;
    client.release(transfer.to).await?;
    eprintln!(
        "target verified tick={} scores={:?} mailbox=acknowledged",
        finished.tick(),
        finished.game().0
    );
    Ok(())
}

async fn coordinate() -> io::Result<()> {
    let listener = Tcp::bind(local(LOOPBACK)?, TcpConfig::plain()).await?;
    let addr = listener.local_addr()?.to_string();
    let directory = Coordinator::new(Limits::default())?;
    let mut servers = JoinSet::new();
    servers.spawn(async move {
        // Destination registers before publishing its address to the parent.
        let mut connections = JoinSet::new();
        for id in [2, 1] {
            let stream = listener.accept().await?;
            let directory = directory.clone();
            connections.spawn(async move { directory.serve_as(stream, id).await });
        }
        while let Some(result) = connections.join_next().await {
            result.map_err(io::Error::other)??;
        }
        io::Result::Ok(())
    });
    let exe = std::env::current_exe()?;
    let mut receiver = Command::new(&exe)
        .args(["target", &addr])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut endpoint = String::new();
    BufReader::new(receiver.stdout.take().unwrap())
        .read_line(&mut endpoint)
        .await?;
    let peer = local(endpoint.trim())?.to_string();
    let mut sender = Command::new(exe)
        .args(["source", &addr, &peer])
        .kill_on_drop(true)
        .spawn()?;
    if !sender.wait().await?.success() || !receiver.wait().await?.success() {
        return Err(io::Error::other("node exited unsuccessfully"));
    }
    servers
        .join_next()
        .await
        .unwrap()
        .map_err(io::Error::other)??;
    Ok(())
}

async fn run() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.is_empty() {
        return coordinate().await;
    }
    let (id, address, peer) = match args.as_slice() {
        [name, address] if name == "target" => (2, address, None),
        [name, address, peer] if name == "source" => (1, address, Some(local(peer)?)),
        _ => return Err(ErrorKind::InvalidInput.into()),
    };
    let link = Tcp::connect(local(address)?, TcpConfig::plain()).await?;
    let client = Client::register(link, id, 1).await?;
    let dir = tempfile::tempdir()?;
    let store = SnapshotStore::open(dir.path(), 1024)?;
    match peer {
        Some(addr) => source(client, addr, store).await,
        None => target(client, store).await,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    timeout(Duration::from_secs(15), run()).await?
}
