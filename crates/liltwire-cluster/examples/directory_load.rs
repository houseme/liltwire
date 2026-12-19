//! Measure the same owner checks with and without unrelated room transfers.
//! The single-threaded workload includes framing, RPC and scheduling over duplex I/O.
use liltwire::{Role, TcpConfig, TcpSession};
use liltwire_cluster::{Client, Coordinator, Limits};
use std::{
    io,
    time::{Duration, Instant},
};

async fn register(directory: &Coordinator, node: u64) -> io::Result<Client> {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let server = TcpSession::from_io(server, TcpConfig::plain(), Role::Server)?;
    let client = TcpSession::from_io(client, TcpConfig::plain(), Role::Client)?;
    let directory = directory.clone();
    tokio::spawn(async move { directory.serve_as(server, node).await });
    Client::register(client, node, 4096).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let directory = Coordinator::new(Limits {
        lease_duration: Duration::from_secs(300),
        transfer_timeout: Duration::from_secs(120),
        ..Limits::default()
    })?;
    let mut source = register(&directory, 1).await?;
    let active = source.assign(1).await?;
    let mut rooms = Vec::new();
    for id in 2..=2049 {
        rooms.push(source.assign(id).await?);
    }
    let mut peers = Vec::new();
    for id in 2..=64 {
        peers.push(register(&directory, id).await?);
    }
    for pending in [0, rooms.len()] {
        for room in &rooms[..pending] {
            source.prepare(*room, 2).await?;
        }
        let start = Instant::now();
        for _ in 0..20_000 {
            source.check(active).await?;
        }
        let elapsed = start.elapsed();
        if pending > 0 {
            assert_eq!(
                source.lookup(2).await.unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
        }
        println!(
            "nodes={} pending={pending} checks=20000 elapsed={elapsed:?}",
            peers.len() + 1
        );
    }
    Ok(())
}
