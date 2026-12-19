#![cfg(feature = "adapters")]

use liltwire_app::{
    SessionPhase,
    adapters::{
        Identity,
        admission::{AdmissionAdmin, AdmissionConfig, MemoryAdmissionController, RealmAdmission},
        discovery::{MemoryWorldRegistry, WorldDiscovery, WorldRegistrar},
        messaging::{
            MemoryBus, OnlineDirectoryTargetResolver, PushTarget, PushTransport, SessionControl,
            SessionControlTransport,
        },
        online::{
            DuplicateLoginMode, MemoryOnlineDirectory, OnlineBackend, OnlineDirectory,
            OnlineStatsReader,
        },
        state::{
            MemoryAccountVersionStore, MemoryReplayStore, MutableAccountVersionStore, ReplayStore,
        },
    },
    infrastructure::{GatewayAdapters, VerifiedLogin},
    network::{Tcp, TcpConfig},
    prelude::*,
};
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;

const LIMIT: Duration = Duration::from_secs(4);

fn config() -> AppConfig {
    let addr = "127.0.0.1:0".parse().unwrap();
    AppConfig {
        listen: addr,
        world: addr,
        gateway_admin: addr,
        world_admin: addr,
        capacity: 8,
    }
}

struct Profile;
struct Announce;
impl Route for Announce {
    const ID: u16 = 10;
    const NAME: &'static str = "notify";
    type Request = u64;
    type Response = usize;
}
impl Route for Profile {
    const ID: u16 = 9;
    const NAME: &'static str = "who";
    type Request = ();
    type Response = u64;
}
impl Module for Profile {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Announce, _, _>(|ctx, user_id| async move {
            let target = PushTarget::User {
                region_id: 1,
                realm_id: 3,
                user_id,
            };
            ctx.push_to(&target, &Notice(73)).await
        })?;
        routes.register::<Self, _, _>(|ctx, ()| async move { Ok(ctx.player) })
    }
}
#[derive(Serialize, Deserialize)]
struct Notice(u32);
impl Event for Notice {
    const ID: u16 = 33;
}

fn builder() -> io::Result<liltwire_app::WorldBuilder> {
    World::builder(77, |credential| {
        let player = match credential {
            b"one" | b"again" => 1,
            b"two" | b"wrong" => 2,
            _ => return Err(io::ErrorKind::PermissionDenied.into()),
        };
        Ok(VerifiedPlayer {
            player,
            last_sequence: 0,
        })
    })
    .mount(Profile)
}

fn world() -> io::Result<World> {
    builder()?.build(8, Duration::from_secs(5))
}

fn adapters(name: &str) -> GatewayAdapters {
    let expiry = SystemTime::now() + Duration::from_secs(60);
    GatewayAdapters::new(name, move |frame| async move {
        let (user_id, ticket) = match frame.as_ref() {
            b"\x01one" => (1, "a"),
            b"\x01two" => (2, "b"),
            b"\x01again" => (1, "c"),
            b"\x01wrong" => (1, "d"),
            _ => return Err(io::ErrorKind::PermissionDenied.into()),
        };
        Ok(VerifiedLogin {
            identity: Identity {
                region_id: 1,
                realm_id: 3,
                user_id,
                account_id: 10 + user_id,
                generation: 4,
            },
            ticket: Some((ticket.to_owned(), expiry)),
        })
    })
}

fn run(server: Server, stop: &CancellationToken) -> JoinHandle<io::Result<()>> {
    let stop = stop.clone();
    tokio::spawn(server.run_until(async move {
        stop.cancelled().await;
        Ok(())
    }))
}

async fn login(addr: SocketAddr, token: &[u8]) -> io::Result<Client> {
    Client::login(Tcp::connect(addr, TcpConfig::plain()).await?, token).await
}

#[tokio::test]
async fn registry_drives_split_routing_admission_push_and_cleanup() -> io::Result<()> {
    registry_flow(
        Arc::new(MemoryWorldRegistry::default()),
        Arc::new(MemoryOnlineDirectory::new()),
        Arc::new(MemoryBus::new(8)?),
        Arc::new(MemoryReplayStore::new()),
    )
    .await
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_REDIS pointing at a disposable Redis instance"]
async fn redis_registration_admission_push_and_cleanup() -> io::Result<()> {
    use liltwire_app::adapters::{
        SessionId,
        discovery::RedisWorldRegistry,
        messaging::{RedisBus, StreamConfig},
        online::RedisOnlineDirectory,
        redis::RedisBackend,
        state::RedisReplayStore,
    };
    let backend = RedisBackend::connect(
        &std::env::var("LILTWIRE_TEST_REDIS").unwrap(),
        &format!("world:{}", SessionId::new_v4()),
    )
    .await?;
    registry_flow(
        Arc::new(RedisWorldRegistry::new(backend.clone())),
        Arc::new(RedisOnlineDirectory::new(backend.clone())),
        Arc::new(RedisBus::new(backend.clone(), StreamConfig::default())?),
        Arc::new(RedisReplayStore::new(backend)),
    )
    .await
}

async fn registry_flow(
    registry: Arc<impl WorldRegistrar + WorldDiscovery + 'static>,
    directory: Arc<dyn OnlineBackend>,
    bus: Arc<impl PushTransport + SessionControlTransport + 'static>,
    replay: Arc<dyn ReplayStore>,
) -> io::Result<()> {
    let stop = CancellationToken::new();
    let resolver = Arc::new(OnlineDirectoryTargetResolver::new(directory.clone()));
    let service = builder()?
        .push_transport(bus.clone(), resolver)
        .build(8, Duration::from_secs(5))?;
    let world = Server::world(&config(), service).await?.with_registrar(
        registry.clone(),
        "world-1",
        Duration::from_secs(4),
        Duration::from_secs(1),
    )?;
    let world = run(world, &stop);
    timeout(LIMIT, async {
        while registry.discover().await?.is_empty() {
            tokio::task::yield_now().await;
        }
        io::Result::Ok(())
    })
    .await??;
    let admission = Arc::new(MemoryAdmissionController::new(AdmissionConfig::default())?);
    let versions = Arc::new(MemoryAccountVersionStore::new());
    let mut options = adapters("gateway-a");
    options.directory = Some(directory.clone());
    options.replay = Some(replay);
    options.versions = Some(versions.clone());
    options.admission = vec![Arc::new(RealmAdmission::new([(1, 3)])?), admission.clone()];
    options.realm_capacity.insert((1, 3), 1);
    options.push = Some(bus.clone());
    options.control = Some(bus.clone());
    options.lease_ttl = Duration::from_secs(2);
    options.renew_interval = Duration::from_millis(100);
    let mut changes = options.subscribe_sessions();
    let server = Server::gateway_with_discovery(&config(), registry.clone())
        .await?
        .with_gateway_adapters(options)?;
    let addr = server.local_addr()?;
    let gateway = run(server, &stop);
    admission.ban_ip(addr.ip(), LIMIT, "maintenance").await?;
    assert!(login(addr, b"one").await.is_err());
    admission.unban_ip(addr.ip()).await?;
    let mut a = login(addr, b"one").await?;
    assert_eq!(a.call::<Profile>(()).await?, 1);
    assert!(login(addr, b"one").await.is_err());
    assert!(matches!(login(addr,b"two").await,Err(e) if e.kind()==io::ErrorKind::WouldBlock));
    let lease = directory.user_sessions(1, 3, 1).await?.pop().unwrap();
    assert_eq!(lease.gateway_id, "gateway-a");
    assert_eq!(a.call::<Announce>(1).await?, 1);
    assert_eq!(
        timeout(LIMIT, a.next_event())
            .await??
            .decode::<Notice>()
            .unwrap()
            .0,
        73
    );
    timeout(LIMIT, async {
        while directory.session(lease.session_id).await?.unwrap() == lease {
            tokio::task::yield_now().await;
        }
        io::Result::Ok(())
    })
    .await??;
    bus.send_control(
        "gateway-a",
        SessionControl::Kick {
            session_id: lease.session_id,
        },
    )
    .await?;
    assert!(timeout(LIMIT, a.next_event()).await?.is_err());
    wait_empty(directory.as_ref()).await?;
    let events = timeout(LIMIT, async {
        let mut events = Vec::new();
        loop {
            let event = changes.recv().await.unwrap();
            if event.session_id == lease.session_id {
                events.push((event.phase, event.identity));
                if event.phase == SessionPhase::Closed {
                    return events;
                }
            }
        }
    })
    .await?;
    assert_eq!(
        events,
        [
            (SessionPhase::Connected, None),
            (SessionPhase::Authenticated, Some(lease.identity)),
            (SessionPhase::Closed, Some(lease.identity)),
        ]
    );
    let mut b = login(addr, b"two").await?;
    assert_eq!(b.call::<Profile>(()).await?, 2);
    versions.raise(12, 5).await?;
    assert!(timeout(LIMIT, b.next_event()).await?.is_err());
    wait_empty(directory.as_ref()).await?;
    stop.cancel();
    timeout(LIMIT, gateway).await???;
    timeout(LIMIT, world).await???;
    assert!(registry.discover().await?.is_empty());
    Ok(())
}

async fn wait_empty(directory: &dyn OnlineStatsReader) -> io::Result<()> {
    timeout(LIMIT, async {
        while directory.stats(1, 3).await?.session_count != 0 {
            tokio::task::yield_now().await;
        }
        io::Result::Ok(())
    })
    .await?
}

#[tokio::test]
async fn full_discovery_pool_preserves_the_existing_player_and_retry_ticket() -> io::Result<()> {
    let stop = CancellationToken::new();
    let backend = Server::world(&config(), world()?).await?;
    let source =
        liltwire_app::providers::Source::dns("game", "127.0.0.1", backend.local_addr()?.port(), 1)?;
    let directory = Arc::new(MemoryOnlineDirectory::new());
    let mut opts = adapters("only-gateway");
    opts.directory = Some(directory.clone());
    opts.duplicate = DuplicateLoginMode::KickExisting;
    opts.control = Some(Arc::new(MemoryBus::new(8)?));
    opts.replay = Some(Arc::new(MemoryReplayStore::new()));
    let mut events = opts.subscribe_sessions();
    let server = Server::gateway_with_source(&config(), source)
        .await?
        .with_gateway_adapters(opts)?;
    let addr = server.local_addr()?;
    let backend = run(backend, &stop);
    let gateway = run(server, &stop);
    let mut original = login(addr, b"one").await?;
    let lease = directory.user_sessions(1, 3, 1).await?.pop().unwrap();
    assert!(login(addr, b"again").await.is_err());
    assert_eq!(
        directory.session(lease.session_id).await?,
        Some(lease.clone())
    );
    original.heartbeat().await?;
    original.logout().await?;
    timeout(LIMIT, async {
        loop {
            let event = events.recv().await.unwrap();
            if event.session_id == lease.session_id && event.phase == SessionPhase::Closed {
                break;
            }
        }
    })
    .await?;
    login(addr, b"again").await?.logout().await?;
    stop.cancel();
    timeout(LIMIT, gateway).await???;
    timeout(LIMIT, backend).await???;
    Ok(())
}

#[tokio::test]
async fn rejected_attach_releases_only_the_unforwarded_login() -> io::Result<()> {
    use liltwire_app::{gateway::wire::Message, network::Policy};
    let mut cfg = config();
    let listener = Tcp::bind(cfg.world, TcpConfig::plain()).await?;
    cfg.world = listener.local_addr()?;
    let replay = Arc::new(MemoryReplayStore::new());
    let mut opts = adapters("retry");
    opts.replay = Some(replay.clone());
    let server = Server::gateway(&cfg).await?.with_gateway_adapters(opts)?;
    let addr = server.local_addr()?;
    let stop = CancellationToken::new();
    let gateway = run(server, &stop);
    let reject = async {
        loop {
            let mut link = listener.accept().await?;
            let packet = link.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
            if packet.as_ref() == b"LWA1/ready" {
                continue;
            }
            assert!(matches!(Message::decode(packet)?, Message::Attach { .. }));
            link.try_send(Message::Rejected.encode()?, Policy::Required)?;
            return link.drain_until(tokio::time::Instant::now() + LIMIT).await;
        }
    };
    let (attempt, rejection) =
        timeout(LIMIT, async { tokio::join!(login(addr, b"one"), reject) }).await?;
    rejection?;
    assert!(attempt.is_err());
    assert!(replay.reserve("a", SystemTime::now() + LIMIT).await?);
    stop.cancel();
    timeout(LIMIT, gateway).await??
}

#[tokio::test]
async fn replacement_controls_the_exact_old_connection_across_gateways() -> io::Result<()> {
    replacement(
        Arc::new(MemoryOnlineDirectory::new()),
        Arc::new(MemoryBus::new(8)?),
        Arc::new(MemoryReplayStore::new()),
    )
    .await
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_REDIS_CLUSTER pointing at a disposable Redis Cluster"]
async fn redis_cluster_kicks_and_pushes_across_gateways() -> io::Result<()> {
    use liltwire_app::adapters::{
        SessionId,
        messaging::{RedisBus, StreamConfig},
        online::RedisOnlineDirectory,
        redis::RedisBackend,
        state::RedisReplayStore,
    };
    let nodes = std::env::var("LILTWIRE_TEST_REDIS_CLUSTER").unwrap();
    let backend = RedisBackend::connect_cluster(
        nodes.split(','),
        &format!("session:{}", SessionId::new_v4()),
    )
    .await?;
    replacement(
        Arc::new(RedisOnlineDirectory::new(backend.clone())),
        Arc::new(RedisBus::new(backend.clone(), StreamConfig::default())?),
        Arc::new(RedisReplayStore::new(backend)),
    )
    .await
}

async fn replacement(
    directory: Arc<dyn OnlineBackend>,
    bus: Arc<impl PushTransport + SessionControlTransport + 'static>,
    replay: Arc<dyn ReplayStore>,
) -> io::Result<()> {
    let stop = CancellationToken::new();
    let mut tasks = Vec::new();
    let mut gateways = Vec::new();
    for name in ["a", "b"] {
        let mut config = config();
        let resolver = Arc::new(OnlineDirectoryTargetResolver::new(directory.clone()));
        let service = builder()?
            .push_transport(bus.clone(), resolver)
            .build(8, Duration::from_secs(5))?;
        let world = Server::world(&config, service).await?;
        config.world = world.local_addr()?;
        tasks.push(run(world, &stop));
        let mut options = adapters(name);
        options.directory = Some(directory.clone());
        options.duplicate = DuplicateLoginMode::KickExisting;
        options.control = Some(bus.clone());
        options.push = Some(bus.clone());
        options.replay = Some(replay.clone());
        let gateway = Server::gateway(&config)
            .await?
            .with_gateway_adapters(options)?;
        gateways.push(gateway.local_addr()?);
        tasks.push(run(gateway, &stop));
    }
    let mut a = login(gateways[0], b"one").await?;
    let old = directory.user_sessions(1, 3, 1).await?.pop().unwrap();
    assert!(login(gateways[1], b"one").await.is_err());
    a.heartbeat().await?;
    let mut recipient = login(gateways[1], b"two").await?;
    assert_eq!(a.call::<Announce>(2).await?, 1);
    assert_eq!(
        timeout(LIMIT, recipient.next_event())
            .await??
            .decode::<Notice>()
            .unwrap()
            .0,
        73
    );
    recipient.logout().await?;
    let mut b = login(gateways[1], b"again").await?;
    assert!(timeout(LIMIT, a.next_event()).await?.is_err());
    bus.send_control(
        "b",
        SessionControl::Kick {
            session_id: old.session_id,
        },
    )
    .await?;
    assert_eq!(b.call::<Profile>(()).await?, 1);
    b.logout().await?;
    wait_empty(directory.as_ref()).await?;
    assert!(login(gateways[1], b"wrong").await.is_err());
    wait_empty(directory.as_ref()).await?;
    stop.cancel();
    for task in tasks {
        timeout(LIMIT, task).await???;
    }
    Ok(())
}

#[tokio::test]
async fn rejects_unsafe_gateway_compositions() -> io::Result<()> {
    let mut config = config();
    let backend = Server::world(&config, world()?).await?;
    config.world = backend.local_addr()?;
    let mut opts = adapters("gateway");
    opts.duplicate = DuplicateLoginMode::KickExisting;
    opts.directory = Some(Arc::new(MemoryOnlineDirectory::new()));
    assert!(
        Server::gateway(&config)
            .await?
            .with_gateway_adapters(opts)
            .is_err()
    );
    let mut opts = adapters("gateway");
    opts.renew_interval = opts.lease_ttl;
    assert!(
        Server::gateway(&config)
            .await?
            .with_gateway_adapters(opts)
            .is_err()
    );
    assert!(backend.with_gateway_adapters(adapters("a")).is_err());
    Ok(())
}

#[tokio::test]
async fn gateway_shutdown_unregisters_an_open_session_and_stops_pending_logins() -> io::Result<()> {
    let mut cfg = config();
    let backend = Server::world(&cfg, world()?).await?;
    cfg.world = backend.local_addr()?;
    let world_stop = CancellationToken::new();
    let backend = run(backend, &world_stop);
    let directory = Arc::new(MemoryOnlineDirectory::new());
    let mut options = adapters("gateway");
    options.directory = Some(directory.clone());
    let mut notifications = options.subscribe_sessions();
    let server = Server::gateway(&cfg)
        .await?
        .with_gateway_adapters(options)?;
    let addr = server.local_addr()?;
    let gateway_stop = CancellationToken::new();
    let gateway = run(server, &gateway_stop);
    let mut client = login(addr, b"one").await?;
    let mut pending = Tcp::connect(addr, TcpConfig::plain()).await?;
    timeout(LIMIT, async {
        for expected in [
            SessionPhase::Connected,
            SessionPhase::Authenticated,
            SessionPhase::Connected,
        ] {
            assert_eq!(notifications.recv().await.unwrap().phase, expected);
        }
    })
    .await?;
    gateway_stop.cancel();
    timeout(LIMIT, gateway).await???;
    assert_eq!(directory.stats(1, 3).await?.session_count, 0);
    assert!(client.heartbeat().await.is_err());
    assert!(!matches!(
        timeout(LIMIT, pending.recv()).await?,
        Ok(Some(_))
    ));
    world_stop.cancel();
    timeout(LIMIT, backend).await???;
    Ok(())
}
