use liltwire_adapters::{
    Identity, SessionId,
    messaging::{
        Invalidation, InvalidationBus, MemoryBus, OnlineDirectoryTargetResolver, PushRequest,
        PushTarget, PushTargetResolver, PushTransport, SessionControl, SessionControlTransport,
    },
    online::{
        DuplicateLoginMode, MemoryOnlineDirectory, OnlineAdmission, OnlineAdmissionPolicy,
        OnlineDirectory,
    },
};
use std::{io, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

fn push() -> PushRequest {
    PushRequest {
        session_id: SessionId::new_v4(),
        event_id: 12,
        payload: vec![8, 2, 6],
    }
}

#[tokio::test]
async fn gateway_queues_are_bounded_independent_and_reusable() -> io::Result<()> {
    let bus = MemoryBus::new(1)?;
    let shutdown = CancellationToken::new();
    let event = push();
    let kick = SessionControl::Kick {
        session_id: event.session_id,
    };
    let send = async {
        assert_eq!(
            bus.send_push("gw2", event.clone())
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotConnected
        );
        bus.send_push("gw1", event.clone()).await?;
        assert_eq!(
            bus.send_push("gw1", event.clone())
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        bus.send_control("gw1", kick).await?;
        Ok(())
    };
    let pushed = shutdown.child_token();
    let controlled = shutdown.child_token();
    let on_push = |msg| {
        assert_eq!(event, msg);
        pushed.cancel();
        Ok(())
    };
    let on_kick = |msg| {
        assert_eq!(kick, msg);
        controlled.cancel();
        Ok(())
    };
    tokio::try_join!(
        biased;
        bus.subscribe_push("gw1", pushed.clone(), &on_push),
        bus.subscribe_control("gw1", controlled.clone(), &on_kick),
        send,
    )?;
    assert_eq!(
        bus.send_control("gw1", kick).await.unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    let replacement = |msg| {
        assert_eq!(kick, msg);
        shutdown.cancel();
        Ok(())
    };
    tokio::try_join!(
        biased;
        bus.subscribe_control("gw1", shutdown.clone(), &replacement),
        bus.send_control("gw1", kick),
    )?;
    Ok(())
}

#[tokio::test]
async fn invalidation_fans_out_and_is_never_replayed() -> io::Result<()> {
    let bus = MemoryBus::new(1)?;
    let hint = Invalidation {
        namespace: "players".into(),
        source: "world1".into(),
        user_id: 9,
    };
    bus.invalidate(Invalidation {
        user_id: 1,
        ..hint.clone()
    })
    .await?;
    let a = CancellationToken::new();
    let b = CancellationToken::new();
    let first = |m| {
        assert_eq!(hint, m);
        a.cancel();
        Ok(())
    };
    let second = |m| {
        assert_eq!(hint, m);
        b.cancel();
        Ok(())
    };
    tokio::try_join!(
        biased;
        bus.subscribe_invalidations(a.clone(), &first),
        bus.subscribe_invalidations(b.clone(), &second),
        bus.invalidate(hint.clone()),
    )?;
    Ok(())
}

#[tokio::test]
async fn invalid_messages_fail_before_routing() -> io::Result<()> {
    assert!(MemoryBus::new(0).is_err());
    let bus = MemoryBus::new(2)?;
    let mut event = push();
    event.payload = vec![0; 32769];
    assert_eq!(
        bus.send_push("gw", event).await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(bus.send_push("", push()).await.is_err());
    assert!(
        bus.send_control(
            "gw",
            SessionControl::Kick {
                session_id: SessionId::nil()
            }
        )
        .await
        .is_err()
    );
    assert!(
        bus.invalidate(Invalidation {
            namespace: String::new(),
            source: "world1".into(),
            user_id: 1
        })
        .await
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn resolver_preserves_sessions_but_deduplicates_users() -> io::Result<()> {
    let directory = Arc::new(MemoryOnlineDirectory::new());
    let resolver: Arc<dyn PushTargetResolver> =
        Arc::new(OnlineDirectoryTargetResolver::new(directory.clone()));
    let policy = OnlineAdmissionPolicy {
        duplicate: DuplicateLoginMode::AllowMultiple,
        realm_capacity: None,
    };
    let identity = Identity {
        region_id: 1,
        realm_id: 2,
        user_id: 3,
        account_id: 4,
        generation: 1,
    };
    let mut ids = vec![];
    for gw in ["gw1", "gw2"] {
        let session = SessionId::new_v4();
        let OnlineAdmission::Accepted { lease, .. } = directory
            .acquire(session, gw, identity, Duration::from_secs(10), policy)
            .await?
        else {
            panic!("unexpected rejection")
        };
        directory.track_group(&lease, "room1").await?;
        ids.push(session);
    }
    let leases = resolver
        .resolve(&PushTarget::Users {
            region_id: 1,
            realm_id: 2,
            user_ids: vec![3, 3, 4],
        })
        .await?;
    assert_eq!(leases.len(), 2);
    assert_eq!(
        resolver
            .resolve(&PushTarget::Group {
                region_id: 1,
                realm_id: 2,
                group: "room1".into()
            })
            .await?
            .len(),
        2
    );
    assert_eq!(
        resolver.resolve(&PushTarget::Session(ids[0])).await?[0].gateway_id,
        "gw1"
    );
    assert!(
        resolver
            .resolve(&PushTarget::User {
                region_id: 1,
                realm_id: 3,
                user_id: 3
            })
            .await?
            .is_empty()
    );
    let bus = MemoryBus::new(1)?;
    let a = CancellationToken::new();
    let b = CancellationToken::new();
    let first = |msg: PushRequest| {
        assert_eq!(
            (msg.session_id, msg.event_id, msg.payload),
            (ids[0], 7, vec![1])
        );
        a.cancel();
        Ok(())
    };
    let second = |msg: PushRequest| {
        assert_eq!(msg.session_id, ids[1]);
        b.cancel();
        Ok(())
    };
    let audience = PushTarget::Group {
        region_id: 1,
        realm_id: 2,
        group: "room1".into(),
    };
    let (_, _, count) = tokio::try_join!(
        biased;
        bus.subscribe_push("gw1",a.clone(), &first),
        bus.subscribe_push("gw2",b.clone(), &second),
        bus.push(resolver.as_ref(),&audience,7,&[1]),
    )?;
    assert_eq!(count, 2);
    Ok(())
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires disposable LILTWIRE_TEST_REDIS, Redis 6.2+"]
async fn streams_reclaim_only_unacknowledged_and_route_by_gateway() -> io::Result<()> {
    use liltwire_adapters::{
        messaging::{RedisBus, StreamConfig},
        redis::RedisBackend,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    let url = std::env::var("LILTWIRE_TEST_REDIS").expect("set LILTWIRE_TEST_REDIS");
    let prefix = format!("msg-{}", SessionId::new_v4());
    let backend = RedisBackend::connect(&url, &prefix).await?;
    let bus = RedisBus::new(
        backend,
        StreamConfig {
            claim_idle: Duration::from_millis(10),
            ..Default::default()
        },
    )?;
    let event = push();
    let kick = SessionControl::Kick {
        session_id: event.session_id,
    };
    bus.send_push("gw2", push()).await?;
    bus.send_push("gw1", event.clone()).await?;
    bus.send_control("gw1", kick).await?;
    let tries = AtomicUsize::new(0);
    let stop = CancellationToken::new();
    let done = CancellationToken::new();
    let handler = |message| {
        assert_eq!(event, message);
        if tries.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        stop.cancel();
        Ok(())
    };
    let control = |message| {
        assert_eq!(kick, message);
        done.cancel();
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(
            bus.subscribe_push("gw1", stop.clone(), &handler),
            bus.subscribe_control("gw1", done.clone(), &control)
        )
    })
    .await??;
    assert_eq!(tries.load(Ordering::Relaxed), 2);
    let stats = bus.stats();
    assert_eq!((stats.failed, stats.reclaimed, stats.delivered), (1, 1, 2));
    // Resume an existing group. The first delivery must be the new event.
    let next = push();
    bus.send_push("gw1", next.clone()).await?;
    let cancel = CancellationToken::new();
    let check = |message| {
        assert_eq!(message, next);
        cancel.cancel();
        Ok(())
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        bus.subscribe_push("gw1", cancel.clone(), &check),
    )
    .await??;
    Ok(())
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires disposable standalone LILTWIRE_TEST_REDIS"]
async fn pubsub_delivers_cache_hints() -> io::Result<()> {
    use liltwire_adapters::{
        messaging::{RedisBus, StreamConfig},
        redis::RedisBackend,
    };
    let url = std::env::var("LILTWIRE_TEST_REDIS").expect("set LILTWIRE_TEST_REDIS");
    let backend = RedisBackend::connect(&url, &format!("msg-{}", SessionId::new_v4())).await?;
    let bus = RedisBus::new(backend, StreamConfig::default())?;
    let cancel = CancellationToken::new();
    let hint = Invalidation {
        namespace: "players".into(),
        source: "world1".into(),
        user_id: 1,
    };
    let receive = |message| {
        assert_eq!(hint, message);
        cancel.cancel();
        Ok(())
    };
    // Redis Pub/Sub has no replay for publications before SUBSCRIBE.
    let publish = async {
        let mut retry = tokio::time::interval(Duration::from_millis(50));
        while cancel.run_until_cancelled(retry.tick()).await.is_some() {
            bus.invalidate(hint.clone()).await?;
        }
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(
            bus.subscribe_invalidations(cancel.clone(), &receive),
            publish
        )
    })
    .await??;
    assert_eq!(bus.stats().delivered, 1);
    Ok(())
}
