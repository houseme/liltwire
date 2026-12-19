#![cfg(feature = "redis")]

use liltwire_adapters::{
    redis::{RedisBackend, RedisHealth},
    state::{RedisReplayStore, ReplayStore},
};
use std::{
    io,
    time::{Duration, SystemTime},
};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn invalid_names_and_topologies_are_rejected_before_connecting() {
    for prefix in ["", "game {}", "bad{tag", "bad{}", "a{one}{two}", "{a{b}}"] {
        assert!(matches!(
            RedisBackend::connect("redis://127.0.0.1:1", prefix).await,
            Err(e) if e.kind() == io::ErrorKind::InvalidInput
        ));
    }
    assert!(
        RedisBackend::connect_cluster([] as [&str; 0], "game")
            .await
            .is_err()
    );
}

async fn exercise(backend: RedisBackend) -> io::Result<()> {
    let health = RedisHealth::new(backend.clone());
    assert!(!health.ready());
    let cancel = CancellationToken::new();
    let shutdown = async {
        tokio::time::timeout(Duration::from_secs(3), async {
            while !health.ready() {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let store = RedisReplayStore::new(backend);
        let expiry = SystemTime::now() + Duration::from_secs(10);
        assert!(store.reserve("login", expiry).await?);
        assert!(!store.reserve("login", expiry).await?);
        cancel.cancel();
        Ok(())
    };
    tokio::try_join!(
        health.run(
            cancel.clone(),
            Duration::from_secs(5),
            Duration::from_secs(2)
        ),
        shutdown
    )?;
    assert!(!health.ready());
    let stats = health.stats();
    assert!(stats.checks >= 1);
    assert_eq!(stats.failures, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable LILTWIRE_TEST_REDIS"]
async fn standalone_readiness_and_shutdown() -> io::Result<()> {
    let prefix = format!("test:{}", uuid::Uuid::new_v4());
    exercise(RedisBackend::connect(&std::env::var("LILTWIRE_TEST_REDIS").unwrap(), &prefix).await?)
        .await
}

#[tokio::test]
#[ignore = "requires a disposable comma-separated LILTWIRE_TEST_REDIS_CLUSTER"]
async fn cluster_readiness_and_reservations() -> io::Result<()> {
    let nodes = std::env::var("LILTWIRE_TEST_REDIS_CLUSTER").unwrap();
    let prefix = format!("test:{{{}}}:scope", uuid::Uuid::new_v4());
    exercise(RedisBackend::connect_cluster(nodes.split(','), &prefix).await?).await
}
