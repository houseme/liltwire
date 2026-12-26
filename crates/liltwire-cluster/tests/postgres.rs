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

#[tokio::test]
#[ignore = "requires a fresh isolated LILTWIRE_TEST_POSTGRES database"]
async fn controller_recovers_before_admission_reacquires_and_retires_all_handles()
-> Result<(), Box<dyn std::error::Error>> {
    use liltwire_cluster::{CancellationToken, TakeoverController, TakeoverPolicy, TakeoverState};
    let pool = PgPool::connect(&std::env::var("LILTWIRE_TEST_POSTGRES")?).await?;
    Coordinator::ensure_postgres_schema(&pool).await?;
    let old = Coordinator::postgres(
        pool.clone(),
        "auto",
        Limits::default(),
        OpenMode::Create,
        TTL,
    )
    .await?;
    let mut a = node(&old, 1).await?;
    let owner = a.assign(42).await?;
    a.write_value(owner, 0, b"saved").await?;
    let policy = TakeoverPolicy {
        ttl: Duration::from_secs(2),
        poll: Duration::from_millis(30),
        recovery_timeout: Duration::from_secs(5),
    };
    let controller = TakeoverController::new(
        pool.clone(),
        "auto",
        Limits::default(),
        old.stats()?.revision,
        policy,
    )?;
    let mut state = controller.subscribe();
    let stop = CancellationToken::new();
    let (publish, mut received) = tokio::sync::mpsc::channel(4);
    let barrier = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let gate = barrier.clone();
    let runner = tokio::spawn(controller.run(stop.clone(), move |leader, owners| {
        let gate = gate.clone();
        let publish = publish.clone();
        async move {
            let mut peer = node(&leader, 2).await?;
            assert_eq!(owners.len(), 1);
            let current = peer.recover(owners[0]).await?;
            assert_eq!(
                peer.assign(8).await.unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            assert_eq!(
                peer.write_value(current, 1, b"premature")
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::WouldBlock
            );
            assert_eq!(
                peer.check(current).await.unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            assert_eq!(peer.read_value(current).await?, (1, b"saved".to_vec()));
            gate.acquire().await.unwrap().forget();
            Ok(async move {
                publish.send((leader, peer, current)).await.unwrap();
                std::future::pending::<io::Result<()>>().await
            })
        }
    }));
    let expire = async || {
        sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='auto'")
            .execute(&pool)
            .await
    };
    tokio::time::timeout(Duration::from_secs(12), async {
        state
            .wait_for(|s| {
                matches!(
                    s,
                    TakeoverState::Standby {
                        last_error: Some(io::ErrorKind::WouldBlock)
                    }
                )
            })
            .await
            .unwrap();
        expire().await.unwrap();
        state
            .wait_for(|s| matches!(s, TakeoverState::Recovering { term: 2, .. }))
            .await
            .unwrap();
        assert!(received.try_recv().is_err());
        assert!(a.write_value(owner, 1, b"late").await.is_err());
        barrier.add_permits(1);
        let (first, mut stale, earlier) = received.recv().await.unwrap();
        assert!(matches!(
            *state.borrow(),
            TakeoverState::Serving { term: 2, .. }
        ));
        expire().await.unwrap();
        // Lease loss must withdraw readiness even if no client is sending.
        state
            .wait_for(|s| matches!(s, TakeoverState::Recovering { term: 3, .. }))
            .await
            .unwrap();
        assert!(first.owners().is_err());
        assert!(stale.write_value(earlier, 1, b"stale").await.is_err());
        barrier.add_permits(1);
        let (live, mut peer, current) = received.recv().await.unwrap();
        assert!(current.epoch > earlier.epoch);
        assert_eq!(peer.read_value(current).await.unwrap().1, b"saved");
        stop.cancel();
        runner.await.unwrap().unwrap();
        assert_eq!(*state.borrow(), TakeoverState::Stopped);
        assert!(live.renew_leadership().await.is_err());
        assert!(live.stats().is_err());
        assert!(peer.write_value(current, 1, b"after stop").await.is_err());
    })
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh isolated LILTWIRE_TEST_POSTGRES database"]
async fn controller_never_serves_an_unrecovered_room_or_bootstraps_a_missing_head()
-> Result<(), Box<dyn std::error::Error>> {
    use liltwire_cluster::{CancellationToken, TakeoverController, TakeoverPolicy, TakeoverState};
    let pool = PgPool::connect(&std::env::var("LILTWIRE_TEST_POSTGRES")?).await?;
    Coordinator::ensure_postgres_schema(&pool).await?;
    let run = async |expected| {
        let controller = TakeoverController::new(
            pool.clone(),
            "unready",
            Limits::default(),
            1,
            TakeoverPolicy::default(),
        )
        .unwrap();
        let state = controller.subscribe();
        let result = controller
            .run(CancellationToken::new(), |_, _| async {
                Ok(async { panic!("incomplete recovery cannot serve") })
            })
            .await;
        assert_eq!(result.unwrap_err().kind(), expected);
        assert_eq!(*state.borrow(), TakeoverState::Stopped);
    };
    run(io::ErrorKind::NotFound).await;
    let old = Coordinator::postgres(
        pool.clone(),
        "unready",
        Limits::default(),
        OpenMode::Create,
        TTL,
    )
    .await?;
    node(&old, 1).await?.assign(42).await?;
    sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='unready'")
        .execute(&pool)
        .await?;
    run(io::ErrorKind::InvalidData).await;
    Ok(())
}

#[tokio::test]
async fn cancelled_realm_controller_does_not_open_a_connection() -> io::Result<()> {
    use liltwire_cluster::{
        CancellationToken, TakeoverController, TakeoverPolicy, TakeoverState, realm::WorldNode,
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://localhost/unused")
        .map_err(io::Error::other)?;
    let new = |minimum, policy| {
        TakeoverController::new(pool.clone(), "scoped", Limits::default(), minimum, policy)
    };
    assert!(new(0, TakeoverPolicy::default()).is_err());
    assert!(
        new(
            1,
            TakeoverPolicy {
                poll: Duration::ZERO,
                ..Default::default()
            }
        )
        .is_err()
    );
    let ctrl = new(1, TakeoverPolicy::default())?;
    let view = ctrl.subscribe();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let run = ctrl.run_realm(
        1,
        vec![WorldNode {
            id: 1,
            capacity: 8,
            backend: "east".into(),
        }],
        cancel,
        |_, _| async { Ok(async { panic!("stopped") }) },
    );
    tokio::spawn(run).await??;
    assert_eq!(*view.borrow(), TakeoverState::Stopped);
    assert_eq!(pool.size(), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh isolated LILTWIRE_TEST_POSTGRES database"]
async fn recovery_timeout_and_task_abort_fence_even_escaped_clones()
-> Result<(), Box<dyn std::error::Error>> {
    use liltwire_cluster::{CancellationToken, TakeoverController, TakeoverPolicy, TakeoverState};
    let pool = PgPool::connect(&std::env::var("LILTWIRE_TEST_POSTGRES")?).await?;
    Coordinator::ensure_postgres_schema(&pool).await?;
    let _initial = Coordinator::postgres(
        pool.clone(),
        "paused",
        Limits::default(),
        OpenMode::Create,
        TTL,
    )
    .await?;
    let expire = async || {
        sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='paused'")
            .execute(&pool)
            .await
    };
    expire().await?;
    let ctrl = TakeoverController::new(
        pool.clone(),
        "paused",
        Limits::default(),
        1,
        TakeoverPolicy {
            recovery_timeout: Duration::from_millis(300),
            poll: Duration::from_millis(30),
            ..Default::default()
        },
    )?;
    let mut state = ctrl.subscribe();
    let (send, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let runner = tokio::spawn(ctrl.run(CancellationToken::new(), move |c, _| {
        send.send(c).unwrap();
        async {
            std::future::pending::<()>().await;
            Ok(async { panic!("unfinished recovery cannot activate") })
        }
    }));
    tokio::time::timeout(Duration::from_secs(5), async {
        let timed_out = rx.recv().await.unwrap();
        state
            .wait_for(|s| matches!(s, TakeoverState::Standby { .. }))
            .await
            .unwrap();
        assert!(timed_out.renew_leadership().await.is_err());
        expire().await.unwrap();
        let interrupted = rx.recv().await.unwrap();
        runner.abort();
        assert!(runner.await.unwrap_err().is_cancelled());
        assert_eq!(*state.borrow(), TakeoverState::Stopped);
        assert!(interrupted.owners().is_err());
        assert!(interrupted.renew_leadership().await.is_err());
    })
    .await?;
    Ok(())
}
