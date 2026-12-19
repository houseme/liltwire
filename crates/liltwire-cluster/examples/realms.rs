//! Two independent realms and three registered World connections over TCP.
//! The demo trusts loopback. In deployment verify both IDs on a protected link.
use liltwire::{Tcp, TcpConfig};
use liltwire_cluster::{
    Limits,
    realm::{Realm, WorldClient, WorldNode},
};
use std::io;

async fn register(realm: &Realm, scope: u32, world: u32) -> io::Result<WorldClient> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let client = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let stream = listener.accept().await?;
    let directory = realm.clone();
    tokio::spawn(async move { directory.serve_as(stream, world).await });
    WorldClient::register(client, scope, world).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let east = Realm::new(
        1,
        Limits::default(),
        [
            WorldNode {
                id: 1,
                capacity: 1,
                backend: "east-a".into(),
            },
            WorldNode {
                id: 2,
                capacity: 2,
                backend: "east-b".into(),
            },
        ],
    )?;
    let west = Realm::new(
        2,
        Limits::default(),
        [WorldNode {
            id: 1,
            capacity: 1,
            backend: "west-a".into(),
        }],
    )?;
    let mut a = register(&east, 1, 1).await?;
    let mut b = register(&east, 1, 2).await?;
    let mut c = register(&west, 2, 1).await?;

    let original = b.assign(42).await?;
    let independent = c.assign(42).await?;
    assert_ne!(original.owner().room, independent.owner().room);
    assert_eq!(a.assign(43).await?.backend, "east-b");
    println!(
        "room 42 in east -> {}, west -> {}",
        original.backend, independent.backend
    );

    // Resolve names from the trusted roster. The remote owner must check its lease.
    let destination = b.lookup(42).await?;
    a.check(&destination).await?;
    assert!(b.send(&destination, 1, b"party ready").await?);
    let message = a.poll(&original).await?.expect("cross-World delivery");
    assert_eq!(message.payload, b"party ready");
    a.ack(&original, message.receipt).await?;
    assert_eq!(
        c.send(&original, 1, b"wrong realm")
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(c.poll(&independent).await?.is_none());

    // End this match and reuse the local number. The old route cannot send.
    a.release(&original).await?;
    let new = b.assign(42).await?;
    assert!(new.epoch > original.epoch);
    assert_eq!(
        b.send(&original, 2, b"stale").await.unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    println!(
        "delivery acknowledged; foreign and stale routes rejected; epoch {} -> {}",
        original.epoch, new.epoch
    );
    Ok(())
}
