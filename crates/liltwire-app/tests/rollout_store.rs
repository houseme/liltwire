#![cfg(all(
    feature = "adapters",
    any(
        feature = "fjall",
        feature = "postgres",
        feature = "mysql",
        feature = "redis"
    )
))]

use liltwire_app::{
    gateway::{
        Config, Gateway, GatewayLimits,
        discovery::Discovery,
        rollout::{Rollout, SplitBy},
    },
    rollout::RolloutStore,
    storage::Database,
};
use std::{io, time::Duration};

fn config() -> Config {
    Config::parse(
        r#"
service = "party"
revision = 10
target = "blue"
window_ms = 5000
max_pause_ms = 1000
parallelism = 2
[backends.blue]
addr = "127.0.0.1:13000"
capacity = 10
[backends.green]
addr = "127.0.0.1:14000"
capacity = 10
"#,
    )
    .unwrap()
}

fn policy(bps: u16) -> Rollout {
    Rollout {
        experiment: "party-v2".into(),
        by: SplitBy::Account,
        candidate_bps: bps,
        stable: ["blue".into()].into(),
        candidate: ["green".into()].into(),
        include_accounts: [u64::MAX].into(),
        exclude_accounts: Default::default(),
    }
}

fn gateway() -> io::Result<Gateway> {
    Gateway::with_discovery(
        config(),
        GatewayLimits::default(),
        Discovery {
            healthy: ["blue".into(), "green".into()].into(),
            failure_threshold: 2,
            cooldown_ms: 5000,
        },
    )?
    .with_rollout(policy(0))
}

async fn contract(db: Database) -> io::Result<()> {
    let store = RolloutStore::new(db.clone(), "party", config())?;
    assert!(matches!(store.load().await, Err(e) if e.kind() == io::ErrorKind::NotFound));
    assert_eq!(store.publish(None, policy(0)).await?, 10);
    assert_eq!(store.publish(None, policy(0)).await?, 10);
    assert!(store.publish(None, policy(100)).await.is_err());
    let a = gateway()?;
    let b = gateway()?;
    assert!(!store.refresh(&a).await?);
    let (x, y) = tokio::join!(
        store.publish(Some(10), policy(500)),
        store.publish(Some(10), policy(1000))
    );
    assert_ne!(x.is_ok(), y.is_ok());
    let (rev, chosen) = store.load().await?;
    assert_eq!(rev, 11);
    assert_eq!(store.publish(Some(10), chosen.clone()).await?, 11);
    assert!(store.publish(Some(11), policy(10001)).await.is_err());
    assert!(store.refresh(&a).await?);
    assert_eq!(a.revision(), 11);
    assert_eq!(store.publish(Some(11), policy(10000)).await?, 12);
    assert!(store.refresh(&b).await?);
    assert!(store.refresh(&a).await?);
    assert_eq!(a.revision(), 12);
    assert!(!store.refresh_and_ack(&a, "a.boot1").await?);
    assert_eq!(
        store.missing_replicas(12, &["a.boot1", "b.boot1"]).await?,
        ["b.boot1"]
    );
    assert!(!store.refresh_and_ack(&b, "b.boot1").await?);
    assert!(
        store
            .missing_replicas(12, &["a.boot1", "b.boot1"])
            .await?
            .is_empty()
    );
    assert_eq!(b.resolve_account(None, 9, None)?.backend, "green");
    assert!(store.publish(Some(10), policy(0)).await.is_err());
    assert_eq!(store.publish(Some(12), policy(0)).await?, 13);
    assert!(store.refresh(&b).await?);
    assert_eq!(b.resolve_account(None, 9, None)?.backend, "blue");
    assert_eq!(b.resolve_account(None, u64::MAX, None)?.backend, "green");
    let mut wrong = config();
    wrong.backends.get_mut("green").unwrap().capacity += 1;
    assert!(
        RolloutStore::new(db.clone(), "party", wrong)?
            .load()
            .await
            .is_err()
    );
    let mut raw = db.get("party").await?.unwrap();
    let old = raw.clone();
    raw.push(0);
    assert!(db.compare_exchange("party", Some(&old), &raw).await?);
    assert_eq!(
        store.refresh(&a).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(a.revision(), 12);
    let result = store
        .watch(&a, Duration::from_millis(5), Duration::from_millis(75))
        .await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert!(a.stats().admissions_closed);
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn durable_rollout_handles_publish_races_and_corruption() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    contract(Database::fjall(dir.path(), "rollouts", Default::default()).await?).await
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn restart_loads_the_last_policy_and_rejects_same_version_conflicts() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let open = async || {
        let db = Database::fjall(dir.path(), "restart", Default::default()).await?;
        RolloutStore::new(db, "party", config())
    };
    {
        let store = open().await?;
        store.publish(None, policy(0)).await?;
        store.publish(Some(10), policy(10000)).await?;
    }
    let reopened = open().await?;
    let new_replica = gateway()?;
    assert!(reopened.refresh(&new_replica).await?);
    assert_eq!(new_replica.resolve_account(None, 5, None)?.backend, "green");
    let conflicting = gateway()?;
    conflicting.set_share(10, 5)?;
    assert!(reopened.refresh(&conflicting).await.is_err());
    assert_eq!(conflicting.rollout().unwrap().1.candidate_bps, 5);
    Ok(())
}

macro_rules! live {
    ($feature:literal, $driver:ident, $variable:literal) => {
        #[cfg(feature = $feature)]
        #[tokio::test]
        #[ignore = "requires an isolated disposable rollout database"]
        async fn $driver() -> io::Result<()> {
            let url = std::env::var($variable).map_err(io::Error::other)?;
            let ns = format!(
                "rollout_{}",
                liltwire_app::adapters::SessionId::new_v4().simple()
            );
            contract(Database::$driver(&url, &ns, Default::default()).await?).await
        }
    };
}
live!("postgres", postgres, "LILTWIRE_TEST_POSTGRES");
live!("mysql", mysql, "LILTWIRE_TEST_MYSQL");
live!("redis", redis, "LILTWIRE_TEST_REDIS");

#[cfg(feature = "fjall")]
#[tokio::test]
async fn bootstrap_uses_the_durable_version_before_admission_and_follows_updates() -> io::Result<()>
{
    use liltwire_app::{
        gateway::routing::RouteKey,
        infrastructure::GatewayAdapters,
        prelude::{AppConfig, Server},
        providers::DiscoverySnapshot,
    };
    let dir = tempfile::tempdir()?;
    let store = RolloutStore::new(
        Database::fjall(dir.path(), "boot", Default::default()).await?,
        "party",
        config(),
    )?;
    store.publish(None, policy(0)).await?;
    store.publish(Some(10), policy(10000)).await?;
    let bind = "127.0.0.1:0".parse().unwrap();
    let settings = AppConfig {
        listen: bind,
        world: bind,
        gateway_admin: bind,
        world_admin: bind,
        capacity: 8,
    };
    let route = RouteKey {
        region_id: 1,
        realm_id: 1,
        route: 10,
    };
    let names: std::collections::BTreeSet<String> = ["blue".into(), "green".into()].into();
    let backend = DiscoverySnapshot {
        routes: config(),
        discovery: Discovery {
            healthy: names.clone(),
            failure_threshold: 3,
            cooldown_ms: 5000,
        },
    };
    let adapters = GatewayAdapters::new("replica", |_| async {
        Err(io::ErrorKind::PermissionDenied.into())
    });
    let server = Server::gateway_with_routes(
        &settings,
        backend,
        [(route, names)].into(),
        route.route,
        adapters,
    )
    .await?;
    let (_server, gateway) = store.bind(server).await?;
    assert_eq!(gateway.revision(), 11);
    assert_eq!(
        gateway.resolve_account(Some(route), 9, None)?.backend,
        "green"
    );
    let watch = store.watch(&gateway, Duration::from_millis(10), Duration::from_secs(2));
    let publish = async {
        store.publish(Some(11), policy(0)).await?;
        while gateway.revision() != 12 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        io::Result::Ok(())
    };
    tokio::select! {
        result = watch => panic!("follower stopped: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(2), publish) => result??,
    }
    assert_eq!(
        gateway.resolve_account(Some(route), 9, None)?.backend,
        "blue"
    );
    Ok(())
}

#[cfg(all(feature = "fjall", feature = "ops"))]
#[tokio::test]
async fn approved_history_and_revision_bound_rollback() -> io::Result<()> {
    use liltwire_app::{
        ops::{OperatorIdentity, Permission},
        rollout::{Approval, FailureWindow},
    };
    let dir = tempfile::tempdir()?;
    let store = RolloutStore::new(
        Database::fjall(dir.path(), "approved", Default::default()).await?,
        "party",
        config(),
    )?;
    let actor = |id| OperatorIdentity {
        id,
        permission: Permission::Admin,
    };
    assert!(Approval::new(actor(1), actor(1), 1, 10).is_err());
    let approval = Approval::new(actor(1), actor(2), 1, 10)?;
    store.publish(None, policy(0)).await?;
    store
        .publish_approved(Some(10), policy(5000), approval)
        .await?;
    assert_eq!(
        store
            .publish_approved(Some(10), policy(5000), approval)
            .await?,
        11
    );
    assert!(store.publish(Some(11), policy(10000)).await.is_err());
    let window = FailureWindow {
        revision: 11,
        requests: 100,
        failures: 9,
        minimum: 100,
        threshold_bps: 1000,
    };
    let revert = Approval::new(actor(1), actor(3), 2, 12)?;
    assert_eq!(store.rollback_if_unhealthy(window, revert).await?, None);
    let bad = FailureWindow {
        failures: 10,
        ..window
    };
    assert_eq!(store.rollback_if_unhealthy(bad, revert).await?, Some(12));
    assert!(store.rollback_if_unhealthy(bad, revert).await.is_err());
    let history = store.history(8).await?;
    assert_eq!(
        history.iter().map(|c| c.revision).collect::<Vec<_>>(),
        [12, 11, 10]
    );
    assert_eq!(history[1].approval.unwrap().reviewer(), 2);
    assert_eq!(store.load().await?.1.candidate_bps, 0);
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn replica_progress_tracks_the_exact_policy_and_cannot_reuse_a_prior_boot() -> io::Result<()>
{
    let dir = tempfile::tempdir()?;
    let db = Database::fjall(dir.path(), "receipts", Default::default()).await?;
    let store = RolloutStore::new(db.clone(), "party", config())?;
    let other = RolloutStore::new(db, "other", config())?;
    let first = store.publish(None, policy(0)).await?;
    other.publish(None, policy(0)).await?;
    let a = gateway()?;
    let b = gateway()?;
    let names = ["a.boot1", "b.boot1"];
    assert_eq!(store.missing_replicas(first, &names).await?, names);
    assert!(!store.refresh_and_ack(&a, names[0]).await?);
    assert_eq!(store.missing_replicas(first, &names).await?, [names[1]]);
    assert_eq!(other.missing_replicas(first, &names).await?, names);
    assert!(store.missing_replicas(first, &[]).await.is_err());
    assert!(
        store
            .missing_replicas(first, &[names[0], names[0]])
            .await
            .is_err()
    );
    assert!(store.refresh_and_ack(&b, "bad replica").await.is_err());
    store.refresh_and_ack(&b, names[1]).await?;
    assert!(store.missing_replicas(first, &names).await?.is_empty());
    assert_eq!(
        store
            .missing_replicas(first, &[names[0], "b.boot2"])
            .await?,
        ["b.boot2"]
    );
    let second = store.publish(Some(first), policy(500)).await?;
    assert!(store.missing_replicas(first, &names).await.is_err());
    assert_eq!(store.missing_replicas(second, &names).await?, names);
    let (a_result, b_result) = tokio::try_join!(
        store.refresh_and_ack(&a, names[0]),
        store.refresh_and_ack(&b, names[1])
    )?;
    assert!(a_result && b_result);
    assert!(store.missing_replicas(second, &names).await?.is_empty());
    let third = store.publish(Some(second), policy(0)).await?;
    b.close_admissions();
    assert!(store.refresh_and_ack(&b, names[1]).await.is_err());
    store.refresh_and_ack(&a, names[0]).await?;
    assert_eq!(store.missing_replicas(third, &names).await?, [names[1]]);
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn watcher_records_installation_and_rejects_a_conflicting_policy() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let store = RolloutStore::new(
        Database::fjall(tmp.path(), "install", Default::default()).await?,
        "party",
        config(),
    )?;
    let g = gateway()?;
    store.publish(None, policy(0)).await?;
    let fork = gateway()?;
    fork.set_share(10, 10000)?;
    let revision = store.publish(Some(10), policy(100)).await?;
    assert!(store.refresh_and_ack(&fork, "g2").await.is_err());
    let watch = store.watch_replica(&g, "g1", Duration::from_millis(10), Duration::from_secs(2));
    let check = async {
        loop {
            if store.missing_replicas(revision, &["g1", "g2"]).await? == ["g2"] {
                return io::Result::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        result=watch=>panic!("unexpected stop {result:?}"),
        result=tokio::time::timeout(Duration::from_secs(2),check)=>result??,
    }
    assert_eq!(g.revision(), 11);
    Ok(())
}
