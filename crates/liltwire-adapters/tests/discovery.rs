use async_trait::async_trait;
use liltwire_adapters::discovery::{
    DnsWorldDiscovery, MemoryWorldRegistry, WorldDiscovery, WorldLease, WorldRegistrar,
    WorldSource, WorldTarget, run_registration, run_registration_with_ready,
};
use liltwire_gateway::GatewayLimits;
use std::{
    io::{self, ErrorKind},
    sync::Arc,
    time::Duration,
};
use tokio::time::advance;
use tokio_util::sync::CancellationToken;

const TTL: Duration = Duration::from_secs(10);

fn target(port: u16) -> WorldTarget {
    WorldTarget {
        world_id: format!("world-{port}"),
        addr: ([127, 0, 0, 1], port).into(),
        capacity: 10,
    }
}

async fn registration_contract(
    registry: &(impl WorldRegistrar + WorldDiscovery),
) -> io::Result<()> {
    let registrar: &dyn WorldRegistrar = registry;
    let discovery: &dyn WorldDiscovery = registry;
    let first = target(7001);
    assert!(discovery.discover().await?.is_empty());
    let (a, b) = tokio::join!(
        registrar.register(first.clone(), TTL),
        registrar.register(first.clone(), TTL),
    );
    let (lease, err) = match (a, b) {
        (Ok(lease), Err(err)) | (Err(err), Ok(lease)) => (lease, err),
        _ => panic!("expected exactly one owner"),
    };
    assert_eq!(err.kind(), ErrorKind::AlreadyExists);
    let mut alias = first.clone();
    alias.world_id = "alias".into();
    assert!(registrar.register(alias, TTL).await.is_err());
    assert_eq!(discovery.discover().await?, std::slice::from_ref(&first));
    registrar.renew(&lease).await?;
    registrar.unregister(&lease).await?;
    let next = registrar.register(first.clone(), TTL).await?;
    assert_eq!(
        registrar.renew(&lease).await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert!(registrar.unregister(&lease).await.is_err());
    assert_eq!(discovery.discover().await?, [first]);
    registrar.unregister(&next).await?;
    assert!(discovery.discover().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn local_ownership_is_unique_and_fenced() -> io::Result<()> {
    registration_contract(&MemoryWorldRegistry::default()).await
}

#[tokio::test(start_paused = true)]
async fn renew_moves_expiry_but_never_resurrects() -> io::Result<()> {
    let registry = MemoryWorldRegistry::default();
    let world = target(7001);
    let lease = registry.register(world.clone(), TTL).await?;
    advance(TTL / 2).await;
    registry.renew(&lease).await?;
    advance(TTL / 2).await;
    assert_eq!(registry.discover().await?, std::slice::from_ref(&world));
    advance(TTL / 2).await;
    assert!(registry.renew(&lease).await.is_err());
    assert!(registry.discover().await?.is_empty());
    registry.register(world.clone(), TTL).await?;
    assert!(registry.unregister(&lease).await.is_err());
    assert_eq!(registry.discover().await?, [world]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn supervisor_renews_and_unregisters_on_cancellation() -> io::Result<()> {
    let registry = MemoryWorldRegistry::default();
    let stop = CancellationToken::new();
    let world = target(7001);
    assert!(
        run_registration(&registry, world.clone(), TTL, TTL, stop.clone())
            .await
            .is_err()
    );
    assert!(registry.discover().await?.is_empty());
    let running = run_registration(&registry, world.clone(), TTL, TTL / 2, stop.clone());
    let check = async {
        tokio::time::sleep(TTL * 2).await;
        assert_eq!(registry.discover().await.unwrap(), [world]);
        stop.cancel();
    };
    tokio::join!(running, check).0?;
    assert!(registry.discover().await?.is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_late_initial_grant_never_reports_ready() {
    struct Delayed;
    #[async_trait]
    impl WorldRegistrar for Delayed {
        async fn register(&self, world: WorldTarget, ttl: Duration) -> io::Result<WorldLease> {
            // Both the timeout and the inner result become ready on this poll.
            let lease = MemoryWorldRegistry::default().register(world, ttl).await?;
            advance(ttl).await;
            Ok(lease)
        }
        async fn renew(&self, _: &WorldLease) -> io::Result<()> {
            panic!("late registration cannot be renewed");
        }
        async fn unregister(&self, _: &WorldLease) -> io::Result<()> {
            Ok(())
        }
    }
    let mut notified = false;
    let error = run_registration_with_ready(
        &Delayed,
        target(7001),
        TTL,
        TTL / 2,
        CancellationToken::new(),
        || notified = true,
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert!(!notified);
}

#[tokio::test(start_paused = true)]
async fn cancellation_interrupts_a_stalled_renewal_and_releases_ownership() -> io::Result<()> {
    struct Stalled(MemoryWorldRegistry, CancellationToken);
    #[async_trait]
    impl WorldRegistrar for Stalled {
        async fn register(&self, world: WorldTarget, ttl: Duration) -> io::Result<WorldLease> {
            self.0.register(world, ttl).await
        }
        async fn renew(&self, _: &WorldLease) -> io::Result<()> {
            self.1.cancel();
            std::future::pending().await
        }
        async fn unregister(&self, lease: &WorldLease) -> io::Result<()> {
            self.0.unregister(lease).await
        }
    }
    let stop = CancellationToken::new();
    let registry = Stalled(MemoryWorldRegistry::default(), stop.clone());
    run_registration(&registry, target(7001), TTL, TTL / 2, stop).await?;
    assert!(registry.0.discover().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn gateway_retires_and_keeps_immutable_definitions() -> io::Result<()> {
    let registry = Arc::new(MemoryWorldRegistry::default());
    let source = WorldSource::new("game", registry.clone())?;
    assert_eq!(
        source.load(TTL).await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    let lease = registry.register(target(7001), TTL).await?;
    let first = source.load(TTL).await?;
    assert_eq!(first.routes.revision, 1);
    let gateway = first.gateway(GatewayLimits::default())?;
    registry.unregister(&lease).await?;
    let retired = source.load(TTL).await?;
    assert_eq!(retired.routes.revision, 2);
    gateway.reload_discovery(retired.routes, retired.discovery)?;
    assert!(!gateway.backend_stats(None)[0].eligible);
    let mut conflict = target(7001);
    conflict.capacity += 1;
    let invalid = registry.register(conflict, TTL).await?;
    assert!(source.load(TTL).await.is_err());
    registry.unregister(&invalid).await?;
    let denied = registry.register(target(7002), TTL).await?;
    assert!(
        source
            .load_checked(TTL, |_| Err(ErrorKind::PermissionDenied.into()))
            .await
            .is_err()
    );
    registry.unregister(&denied).await?;
    assert_eq!(source.load(TTL).await?.routes.revision, 2);
    registry.register(target(7003), TTL).await?;
    let next = source.load(TTL).await?;
    assert_eq!(next.routes.revision, 3);
    assert_eq!(next.routes.backends.len(), 2);
    gateway.reload_discovery(next.routes, next.discovery)?;
    assert!(gateway.backend_stats(Some("world-7003"))[0].eligible);
    Ok(())
}

#[tokio::test]
async fn dns_uses_stable_names_across_refresh() -> io::Result<()> {
    let dns = DnsWorldDiscovery::new("127.0.0.1", 7001, 10)?;
    let source = WorldSource::new("game", Arc::new(dns))?;
    let snapshot = source.load(TTL).await?;
    assert_eq!(snapshot.routes.backends["dns-1"].addr, target(7001).addr);
    assert_eq!(source.clone().load(TTL).await?.routes.revision, 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn custom_discovery_is_deadline_bounded_and_validated() -> io::Result<()> {
    struct Pending;
    #[async_trait]
    impl WorldDiscovery for Pending {
        async fn discover(&self) -> io::Result<Vec<WorldTarget>> {
            std::future::pending().await
        }
    }
    struct Oversized;
    #[async_trait]
    impl WorldDiscovery for Oversized {
        async fn discover(&self) -> io::Result<Vec<WorldTarget>> {
            Ok((1..=65).map(target).collect())
        }
    }
    let slow = WorldSource::new("game", Arc::new(Pending))?;
    assert_eq!(
        slow.load(TTL).await.unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    let huge = WorldSource::new("game", Arc::new(Oversized))?;
    assert_eq!(
        huge.load(TTL).await.unwrap_err().kind(),
        ErrorKind::FileTooLarge
    );
    Ok(())
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable LILTWIRE_TEST_REDIS"]
async fn redis_ownership_is_unique_and_fenced() -> io::Result<()> {
    use liltwire_adapters::{discovery::RedisWorldRegistry, redis::RedisBackend};
    let url = std::env::var("LILTWIRE_TEST_REDIS").expect("LILTWIRE_TEST_REDIS required");
    let backend = RedisBackend::connect(&url, &format!("worlds-{}", uuid::Uuid::new_v4())).await?;
    let registry = RedisWorldRegistry::new(backend);
    registration_contract(&registry).await?;
    // A short registration must not shorten the lifetime of the whole hash.
    let long = registry.register(target(7002), TTL).await?;
    let short = registry
        .register(target(7001), Duration::from_millis(25))
        .await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let live = registry.discover().await?;
            if live.len() == 1 {
                assert_eq!(live, [target(7002)]);
                return Ok::<_, io::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    assert_eq!(
        registry.renew(&short).await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    registry.unregister(&long).await
}
