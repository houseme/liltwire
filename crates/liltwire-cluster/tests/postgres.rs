//! Contending authorities use independent pools and the normal RPC path.
#![cfg(feature = "postgres")]

use liltwire::{Tcp, TcpConfig};
use liltwire_cluster::{Client, Coordinator, Limits, OpenMode};
use sqlx::PgPool;
use std::{io, time::Duration};

const TTL: Duration = Duration::from_secs(30);

async fn node(c: &Coordinator, id: u64) -> io::Result<Client> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let link = listener.accept().await?;
    let c = c.clone();
    tokio::spawn(async move { c.serve_as(link, id).await });
    Client::register(stream, id, 8).await
}

#[tokio::test]
#[ignore = "requires a fresh isolated LILTWIRE_TEST_POSTGRES database"]
async fn single_winner_fences_old_rpcs_and_recovers_only_committed_ownership()
-> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
    let first = PgPool::connect(&url).await?;
    let second = PgPool::connect(&url).await?;
    let third = PgPool::connect(&url).await?;
    Coordinator::ensure_postgres_schema(&first).await?;
    let open = |pool, mode| Coordinator::postgres(pool, "arena", Limits::default(), mode, TTL);
    assert!(open(first.clone(), OpenMode::Resume(1)).await.is_err());
    let old = open(first.clone(), OpenMode::Create).await?;
    assert!(open(second.clone(), OpenMode::Create).await.is_err());
    assert!(
        matches!(open(second.clone(),OpenMode::Resume(1)).await, Err(e) if e.kind()==io::ErrorKind::WouldBlock)
    );
    let mut a = node(&old, 1).await?;
    let mut b = node(&old, 2).await?;
    let owner = a.assign(12).await?;
    let moved = a.prepare(owner, 2).await?;
    b.ready(moved).await?;
    let owner = a.commit(moved).await?;
    b.write_value(owner, 0, b"before").await?;
    a.send(owner, 1, b"queued").await?;
    let other = a.assign(13).await?;
    let unfinished = a.prepare(other, 2).await?;
    b.ready(unfinished).await?;
    old.renew_leadership().await?;
    let floor = old.stats()?.revision;
    // Expire using database time without sleeping or terminating the old process.
    sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='arena'")
        .execute(&first)
        .await?;
    assert!(
        open(second.clone(), OpenMode::Resume(floor + 1))
            .await
            .is_err()
    );
    let (left, right) = tokio::join!(
        open(second, OpenMode::Resume(floor)),
        open(third, OpenMode::Resume(floor))
    );
    assert_ne!(left.is_ok(), right.is_ok());
    let live = left.or(right)?;
    assert!(b.write_value(owner, 1, b"late").await.is_err());
    assert!(a.commit(unfinished).await.is_err());
    assert!(old.renew_leadership().await.is_err());
    assert!(node(&old, 3).await.is_err());
    let mut new = node(&live, 2).await?;
    assert_eq!(new.inspect(12).await?, owner);
    assert_eq!(new.inspect(13).await?, other);
    assert!(new.check(owner).await.is_err());
    let fresh = new.recover(owner).await?;
    assert!(fresh.epoch > unfinished.to.epoch);
    assert_eq!(new.read_value(fresh).await?, (1, b"before".to_vec()));
    let message = new.poll(fresh).await?.unwrap();
    assert_eq!(message.payload, b"queued");
    new.ack(fresh, message.receipt).await?;
    assert_eq!(new.write_value(fresh, 1, b"after").await?, 2);
    assert!(new.poll(fresh).await?.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh isolated LILTWIRE_TEST_POSTGRES database"]
async fn standby_waits_for_expiry_and_rejects_corruption_and_storage_loss()
-> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
    let primary = PgPool::connect(&url).await?;
    Coordinator::ensure_postgres_schema(&primary).await?;
    let ttl = Duration::from_secs(1);
    let old = Coordinator::postgres(
        primary.clone(),
        "expiry",
        Limits::default(),
        OpenMode::Create,
        ttl,
    )
    .await?;
    let mut client = node(&old, 7).await?;
    let owner = client.assign(44).await?;
    let floor = old.stats()?.revision;
    let backup = PgPool::connect(&url).await?;
    // A live supervisor keeps the same term across the initial expiry.
    tokio::select! {
        result = old.maintain_leadership() => panic!("unexpected renewal result {result:?}"),
        () = tokio::time::sleep(Duration::from_millis(1450)) => {}
    }
    assert!(matches!(
        Coordinator::postgres(backup.clone(),"expiry",Limits::default(),OpenMode::Resume(floor),TTL).await,
        Err(e) if e.kind()==io::ErrorKind::WouldBlock
    ));
    let live = tokio::time::timeout(
        Duration::from_secs(5),
        Coordinator::standby_postgres(
            backup.clone(),
            "expiry",
            Limits::default(),
            floor,
            TTL,
            Duration::from_millis(30),
        ),
    )
    .await??;
    assert_eq!(live.leadership_term(), Some(2));
    assert!(client.inspect(44).await.is_err());
    assert!(old.renew_leadership().await.is_err());
    assert_eq!(live.owners()?, vec![owner]);
    let mut next = node(&live, 7).await?;
    backup.close().await;
    assert!(next.recover(owner).await.is_err());
    assert!(live.stats().is_err());
    assert!(live.renew_leadership().await.is_err());
    sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp(), head='broken' WHERE name='expiry'").execute(&primary).await?;
    assert!(
        matches!(Coordinator::postgres(primary.clone(),"expiry",Limits::default(),OpenMode::Resume(floor),TTL).await,Err(e) if e.kind()==io::ErrorKind::InvalidData)
    );
    let term: i64 = sqlx::query_scalar("SELECT term FROM liltwire_authority WHERE name='expiry'")
        .fetch_one(&primary)
        .await?;
    assert_eq!(term, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh isolated LILTWIRE_TEST_POSTGRES database"]
async fn cancelled_publication_seals_every_clone_and_does_not_expose_a_phantom()
-> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await?;
    Coordinator::ensure_postgres_schema(&pool).await?;
    let open = |mode| Coordinator::postgres(pool.clone(), "cancel", Limits::default(), mode, TTL);
    let old = open(OpenMode::Create).await?;
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let link = listener.accept().await?;
    let c = old.clone();
    let handler = tokio::spawn(async move { c.serve_as(link, 1).await });
    let mut client = Client::register(stream, 1, 8).await?;
    let floor = old.stats()?.revision;
    // Block SQL acquisition after the RPC has updated the candidate in RAM.
    let held = pool.acquire().await?;
    let request = tokio::spawn(async move { client.assign(1).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while old.owners().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(old.stats().unwrap_err().kind(), io::ErrorKind::WouldBlock);
    handler.abort();
    assert!(handler.await.unwrap_err().is_cancelled());
    drop(held);
    assert!(request.await?.is_err());
    assert!(old.renew_leadership().await.is_err());
    assert!(old.owners().is_err());
    sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='cancel'")
        .execute(&pool)
        .await?;
    let live = open(OpenMode::Resume(floor)).await?;
    assert!(live.owners()?.is_empty());
    assert_eq!(live.stats()?.revision, floor);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh isolated LILTWIRE_TEST_POSTGRES database"]
async fn realm_checks_roster_inside_the_election_transaction()
-> Result<(), Box<dyn std::error::Error>> {
    use liltwire_cluster::realm::{Realm, WorldClient, WorldNode};
    let pool = PgPool::connect(&std::env::var("LILTWIRE_TEST_POSTGRES")?).await?;
    Coordinator::ensure_postgres_schema(&pool).await?;
    let open = |realm, id, mode| {
        Realm::postgres(
            realm,
            Limits::default(),
            [WorldNode {
                id,
                capacity: 4,
                backend: format!("w{id}"),
            }],
            pool.clone(),
            "realm",
            mode,
            TTL,
        )
    };
    let old = open(4, 1, OpenMode::Create).await?;
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let link = listener.accept().await?;
    tokio::spawn(async move { old.serve_as(link, 1).await });
    let mut world = WorldClient::register(stream, 4, 1).await?;
    let owner = world.assign(3).await?.owner();
    sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='realm'")
        .execute(&pool)
        .await?;
    for (realm, id) in [(3, 1), (4, 2)] {
        assert!(
            matches!(open(realm,id,OpenMode::Resume(1)).await,Err(e) if e.kind()==io::ErrorKind::InvalidData)
        );
    }
    let new = open(4, 1, OpenMode::Resume(1)).await?;
    assert_eq!(new.owners()?, vec![owner]);
    Ok(())
}
