use liltwire_adapters::{
    Identity, SessionId,
    online::{
        DuplicateLoginMode, MemoryOnlineDirectory, OnlineAdmission, OnlineAdmissionPolicy,
        OnlineBackend, OnlineDirectory, OnlineStats, OnlineStatsReader, SessionLease,
    },
};
use std::{io, sync::Arc, time::Duration};

const TTL: Duration = Duration::from_secs(60);
const ALLOW: OnlineAdmissionPolicy = OnlineAdmissionPolicy {
    duplicate: DuplicateLoginMode::AllowMultiple,
    realm_capacity: Some(2),
};
const REJECT: OnlineAdmissionPolicy = OnlineAdmissionPolicy {
    duplicate: DuplicateLoginMode::RejectNew,
    ..ALLOW
};
const KICK: OnlineAdmissionPolicy = OnlineAdmissionPolicy {
    duplicate: DuplicateLoginMode::KickExisting,
    ..ALLOW
};

fn player(user_id: u64) -> Identity {
    Identity {
        region_id: 1,
        realm_id: 2,
        user_id,
        account_id: u64::MAX,
        generation: 3,
    }
}

async fn login(backend: &dyn OnlineDirectory, identity: Identity) -> io::Result<SessionLease> {
    let result = backend
        .acquire(SessionId::new_v4(), "gw1", identity, TTL, ALLOW)
        .await?;
    let OnlineAdmission::Accepted { lease, displaced } = result else {
        panic!("expected admission, got {result:?}")
    };
    assert!(displaced.is_empty());
    Ok(lease)
}

async fn exercise(backend: Arc<dyn OnlineBackend>) -> io::Result<()> {
    let stats: &dyn OnlineStatsReader = backend.as_ref();
    let directory: &dyn OnlineDirectory = backend.as_ref();
    let user = player(u64::MAX);
    let a = login(directory, user).await?;
    let b = login(directory, user).await?;
    assert_eq!(
        stats.stats(1, 2).await?,
        OnlineStats {
            session_count: 2,
            user_count: 1
        }
    );
    assert_eq!(directory.session(a.session_id).await?, Some(a.clone()));
    assert!(directory.track_group(&a, "room:1").await?);
    assert!(directory.track_group(&a, "room:1").await?);
    assert_eq!(
        directory.group_sessions(1, 2, "room:1").await?,
        vec![a.clone()]
    );
    assert_eq!(directory.user_sessions(1, 2, u64::MAX).await?.len(), 2);
    for stale in [
        Identity {
            account_id: user.account_id - 1,
            ..user
        },
        Identity {
            generation: user.generation - 1,
            ..user
        },
    ] {
        assert_eq!(
            directory
                .acquire(SessionId::new_v4(), "gw2", stale, TTL, KICK)
                .await?,
            OnlineAdmission::Duplicate
        );
    }
    assert_eq!(
        directory
            .acquire(SessionId::new_v4(), "gw2", user, TTL, REJECT)
            .await?,
        OnlineAdmission::Duplicate
    );
    let full = directory
        .acquire(SessionId::new_v4(), "gw2", player(u64::MAX - 1), TTL, KICK)
        .await?;
    assert!(matches!(full, OnlineAdmission::RealmFull {retry_after} if !retry_after.is_zero()));

    let other = login(
        directory,
        Identity {
            realm_id: 3,
            ..user
        },
    )
    .await?;
    assert!(directory.group_sessions(1, 3, "room:1").await?.is_empty());
    assert_eq!(
        directory.user_sessions(1, 3, u64::MAX).await?,
        vec![other.clone()]
    );
    assert!(directory.unregister(&other).await?);
    assert_eq!(stats.stats(1, 3).await?, OnlineStats::default());

    let impostor = SessionLease {
        gateway_id: "gw2".into(),
        ..a.clone()
    };
    assert!(!directory.unregister(&impostor).await?);
    assert_eq!(directory.renew(&impostor, TTL).await?, None);
    assert!(!directory.track_group(&impostor, "room:2").await?);
    assert!(
        directory
            .acquire(a.session_id, "gw1", user, TTL, KICK)
            .await
            .is_err()
    );
    let OnlineAdmission::Accepted { lease, displaced } = directory
        .acquire(SessionId::new_v4(), "gw2", user, TTL, KICK)
        .await?
    else {
        panic!("kick should free capacity before checking the limit");
    };
    assert_eq!(displaced.len(), 2);
    assert!(displaced.contains(&a) && displaced.contains(&b));
    assert_eq!(directory.renew(&a, TTL).await?, None);
    assert!(!directory.unregister(&b).await?);
    assert_eq!(directory.session(a.session_id).await?, None);
    assert!(directory.group_sessions(1, 2, "room:1").await?.is_empty());
    assert!(directory.track_group(&lease, "room:2").await?);
    let renewed = directory.renew(&lease, TTL * 2).await?.expect("live lease");
    assert!(renewed.expires_at > lease.expires_at);
    assert!(!directory.unregister(&lease).await?);
    assert!(!directory.untrack_group(&lease, "room:2").await?);
    assert_eq!(
        directory.group_sessions(1, 2, "room:2").await?,
        vec![renewed.clone()]
    );
    assert!(directory.untrack_group(&renewed, "room:2").await?);
    assert!(directory.group_sessions(1, 2, "room:2").await?.is_empty());
    assert!(directory.unregister(&renewed).await?);
    assert!(!directory.unregister(&renewed).await?);
    assert_eq!(stats.stats(1, 2).await?, OnlineStats::default());
    Ok(())
}

async fn race(backend: Arc<dyn OnlineBackend>) -> io::Result<()> {
    let mut tasks = tokio::task::JoinSet::new();
    for user in 1..=16 {
        let directory = backend.clone();
        tasks.spawn(async move {
            directory
                .acquire(SessionId::new_v4(), "gw", player(user), TTL, REJECT)
                .await
        });
    }
    let mut admitted = Vec::new();
    while let Some(result) = tasks.join_next().await {
        match result?? {
            OnlineAdmission::Accepted { lease, .. } => admitted.push(lease),
            OnlineAdmission::RealmFull { .. } => (),
            OnlineAdmission::Duplicate => panic!("distinct players"),
        }
    }
    assert_eq!(admitted.len(), 2);
    assert_eq!(
        backend.stats(1, 2).await?,
        OnlineStats {
            session_count: 2,
            user_count: 2
        }
    );
    for lease in admitted {
        assert!(backend.unregister(&lease).await?);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_contract() -> io::Result<()> {
    let directory = Arc::new(MemoryOnlineDirectory::new());
    exercise(directory.clone()).await?;
    race(directory).await
}

#[tokio::test(start_paused = true)]
async fn expiry_fences_a_lost_gateway_and_releases_slots() -> io::Result<()> {
    let directory = MemoryOnlineDirectory::new();
    let lease = login(&directory, player(1)).await?;
    assert!(directory.track_group(&lease, "room").await?);
    let _ = login(&directory, player(2)).await?;
    tokio::time::advance(TTL).await;
    assert_eq!(directory.session(lease.session_id).await?, None);
    assert!(directory.user_sessions(1, 2, 1).await?.is_empty());
    assert!(directory.group_sessions(1, 2, "room").await?.is_empty());
    assert_eq!(directory.stats(1, 2).await?, OnlineStats::default());
    assert_eq!(directory.renew(&lease, TTL).await?, None);
    assert!(!directory.unregister(&lease).await?);
    assert!(matches!(
        directory
            .acquire(SessionId::new_v4(), "gw", player(1), TTL, REJECT)
            .await?,
        OnlineAdmission::Accepted { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn invalid_input_has_no_side_effects() -> io::Result<()> {
    let directory = MemoryOnlineDirectory::new();
    for (id, gateway, ttl) in [
        (SessionId::nil(), "gw", TTL),
        (SessionId::new_v4(), "bad\nid", TTL),
        (SessionId::new_v4(), "gw", Duration::ZERO),
        (SessionId::new_v4(), "gw", Duration::MAX),
    ] {
        assert_eq!(
            directory
                .acquire(id, gateway, player(1), ttl, ALLOW)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    assert_eq!(directory.stats(1, 2).await?, OnlineStats::default());
    Ok(())
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "set LILTWIRE_TEST_REDIS to a disposable Redis instance"]
async fn redis_contract() -> io::Result<()> {
    use liltwire_adapters::{online::RedisOnlineDirectory, redis::RedisBackend};
    let url = std::env::var("LILTWIRE_TEST_REDIS").expect("LILTWIRE_TEST_REDIS");
    let prefix = format!("online:{}", SessionId::new_v4());
    let backend = RedisBackend::connect(&url, &prefix).await?;
    let directory = Arc::new(RedisOnlineDirectory::new(backend));
    exercise(directory.clone()).await?;
    // Keep one lease alive while the other expires, so global key expiration
    // cannot conceal incorrect per-session filtering.
    let live = login(directory.as_ref(), player(1)).await?;
    let OnlineAdmission::Accepted { lease, .. } = directory
        .acquire(
            SessionId::new_v4(),
            "gw2",
            player(2),
            Duration::from_millis(50),
            REJECT,
        )
        .await?
    else {
        panic!("one slot should remain")
    };
    let mut check = tokio::time::interval(Duration::from_millis(10));
    tokio::time::timeout(Duration::from_secs(5), async {
        while directory.session(lease.session_id).await?.is_some() {
            check.tick().await;
        }
        io::Result::Ok(())
    })
    .await??;
    assert!(directory.renew(&lease, TTL).await?.is_none());
    assert!(directory.user_sessions(1, 2, 2).await?.is_empty());
    assert_eq!(directory.stats(1, 2).await?.session_count, 1);
    assert!(directory.unregister(&live).await?);
    race(directory).await
}

#[tokio::test(start_paused = true)]
async fn renewal_moves_indexes_and_expiry_reclaims_only_the_old_realm() -> io::Result<()> {
    let dir = MemoryOnlineDirectory::new();
    let first = login(&dir, player(1)).await?;
    let second = login(
        &dir,
        Identity {
            realm_id: 3,
            ..player(1)
        },
    )
    .await?;
    tokio::time::advance(TTL / 2).await;
    let renewed = dir.renew(&first, TTL).await?.unwrap();
    tokio::time::advance(TTL / 2).await;
    assert_eq!(dir.stats(1, 3).await?, OnlineStats::default());
    assert_eq!(
        dir.user_sessions(1, 2, 1).await?,
        std::slice::from_ref(&renewed)
    );
    assert!(!dir.unregister(&second).await?);
    assert!(dir.unregister(&renewed).await?);
    assert_eq!(dir.stats(1, 2).await?, OnlineStats::default());
    Ok(())
}
