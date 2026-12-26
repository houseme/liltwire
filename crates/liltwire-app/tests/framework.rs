use liltwire_app::{
    network::{Tcp, TcpConfig},
    prelude::*,
};
use serde::{Deserialize, Serialize};
use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    task::JoinHandle,
    time::{sleep, timeout},
};

struct Greet;
impl Route for Greet {
    const ID: u16 = 7;
    const NAME: &'static str = "friend.greet";
    type Request = u64;
    type Response = (u64, u64);
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
struct Greeting(u64);
impl Event for Greeting {
    const ID: u16 = 4;
}

struct Unknown;
impl Route for Unknown {
    const ID: u16 = 9;
    const NAME: &'static str = "not.registered";
    type Request = ();
    type Response = ();
}

struct Mismatched;
impl Route for Mismatched {
    const ID: u16 = 7;
    const NAME: &'static str = "wrong.codec";
    type Request = (u64, u64);
    type Response = ();
}

struct Friends;
impl Module for Friends {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Greet, _, _>(|ctx, recipient| async move {
            ctx.push(recipient, &Greeting(ctx.player))?;
            Ok((ctx.room, ctx.sequence))
        })
    }
}

fn verify(data: &[u8]) -> io::Result<VerifiedPlayer> {
    let id = match data {
        b"one" => 1,
        b"two" => 2,
        _ => return Err(io::ErrorKind::PermissionDenied.into()),
    };
    Ok(VerifiedPlayer {
        player: id,
        last_sequence: 0,
    })
}

fn world() -> World {
    World::builder(12, verify)
        .mount(Friends)
        .unwrap()
        .guard(|ctx| {
            if ctx.player == 2 {
                Err(Failure::Denied)
            } else {
                Ok(())
            }
        })
        .build(8, Duration::from_secs(5))
        .unwrap()
}

fn failure(err: io::Error) -> Failure {
    *err.get_ref().unwrap().downcast_ref::<Failure>().unwrap()
}

#[test]
fn invalid_world_and_listener_settings_are_rejected() {
    assert!(
        World::builder(12, verify)
            .build(1, Duration::from_secs(5))
            .is_err()
    );
    assert!(
        World::builder(12, verify)
            .mount(Friends)
            .unwrap()
            .mount(Friends)
            .is_err()
    );
    let mut config = config();
    config.listen = "0.0.0.0:1000".parse().unwrap();
    assert!(config.validate().is_err());
    config.listen = "127.0.0.1:1000".parse().unwrap();
    config.world = config.listen;
    assert!(config.validate().is_err());
}

#[tokio::test]
async fn local_client_runs_the_full_protocol_and_fences_old_generations() -> io::Result<()> {
    let world = world();
    assert_eq!(world.routes().collect::<Vec<_>>(), [(7, "friend.greet")]);
    assert!(world.local_client(b"bad").await.is_err());
    let mut a = world.local_client(b"one").await?;
    let mut b = world.local_client(b"two").await?;
    assert_eq!(world.stats().online, 2);
    assert_eq!(a.call::<Greet>(2).await?, (12, 1));
    assert_eq!(
        timeout(Duration::from_secs(1), b.next_event())
            .await??
            .decode::<Greeting>()
            .unwrap(),
        Greeting(1)
    );
    assert_eq!(
        failure(b.call::<Greet>(1).await.unwrap_err()),
        Failure::Denied
    );
    assert_eq!(
        failure(a.call::<Unknown>(()).await.unwrap_err()),
        Failure::UnknownRoute
    );
    assert_eq!(
        failure(a.call::<Mismatched>((2, 42)).await.unwrap_err()),
        Failure::Invalid
    );
    let old = a.generation();
    let mut resumed = Client::resume(world.local_stream()?, a.disconnect()).await?;
    assert!(resumed.generation() > old);
    assert_eq!(resumed.sequence(), 3);
    assert_eq!(resumed.call::<Greet>(1).await?, (12, 4));
    assert_eq!(
        resumed.next_event().await?.decode::<Greeting>().unwrap(),
        Greeting(1)
    );
    resumed.logout().await?;
    b.logout().await?;
    assert_eq!(world.stats().calls, 5);
    assert_eq!(world.stats().failures, 3);
    assert_eq!(world.stats().online, 0);
    world.local_client(b"one").await?.logout().await
}

#[tokio::test]
async fn local_encoding_limit_preserves_the_connection_and_input_watermark() -> io::Result<()> {
    struct EchoBytes;
    impl Route for EchoBytes {
        const ID: u16 = 42;
        const NAME: &'static str = "echo.bytes";
        type Request = Vec<u8>;
        type Response = Vec<u8>;
    }
    impl Module for EchoBytes {
        fn register(self, routes: &mut Routes) -> io::Result<()> {
            routes.register::<EchoBytes, _, _>(|_, bytes| async { Ok(bytes) })
        }
    }
    let world = World::builder(12, verify)
        .mount(EchoBytes)?
        .build(1, Duration::from_secs(5))?;
    let mut client = world.local_client(b"one").await?;
    // The Postcard vector length occupies three bytes at this payload size.
    let exact = vec![42; 32 * 1024 - 3];
    let oversized = vec![42; exact.len() + 1];
    assert_eq!(
        failure(client.call::<EchoBytes>(oversized).await.unwrap_err()),
        Failure::Invalid
    );
    assert_eq!(client.sequence(), 0);
    assert_eq!(world.stats().calls, 0);
    assert_eq!(client.call::<EchoBytes>(exact.clone()).await?, exact);
    assert_eq!(client.sequence(), 1);
    assert_eq!(world.stats().calls, 1);
    client.logout().await
}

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

fn run(server: Server) -> (oneshot::Sender<()>, JoinHandle<io::Result<()>>) {
    let (stop, rx) = oneshot::channel();
    let task = tokio::spawn(server.run_until(async move { rx.await.map_err(io::Error::other) }));
    (stop, task)
}

async fn http(addr: SocketAddr, path: &str) -> io::Result<String> {
    let mut stream = TcpStream::connect(addr).await?;
    stream
        .write_all(format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
        .await?;
    let mut result = String::new();
    stream.read_to_string(&mut result).await?;
    Ok(result)
}

async fn expect_ready(addr: SocketAddr, status: u16) -> io::Result<()> {
    timeout(Duration::from_secs(4), async {
        loop {
            if http(addr, "readyz")
                .await?
                .starts_with(&format!("HTTP/1.1 {status} "))
            {
                return Ok(());
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await?
}

async fn play(addr: SocketAddr) -> io::Result<()> {
    let link = Tcp::connect(addr, TcpConfig::plain()).await?;
    let mut a = Client::login(link, b"one").await?;
    assert_eq!(a.call::<Greet>(1).await?, (12, 1));
    assert_eq!(
        timeout(Duration::from_secs(2), a.next_event())
            .await??
            .decode::<Greeting>()
            .unwrap(),
        Greeting(1)
    );
    a.logout().await
}

#[tokio::test]
async fn dependency_outage_only_changes_readiness() -> io::Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    };
    let dependency = Arc::new(AtomicBool::new(false));
    let probe = dependency.clone();
    let server = Server::monolith(&config(), world())
        .await?
        .readiness_probe(move || probe.load(Relaxed));
    let admin = server.admin_addr()?;
    let (stop, task) = run(server);
    expect_ready(admin, 503).await?;
    assert!(http(admin, "healthz").await?.starts_with("HTTP/1.1 204"));
    dependency.store(true, Relaxed);
    expect_ready(admin, 204).await?;
    dependency.store(false, Relaxed);
    expect_ready(admin, 503).await?;
    stop.send(()).unwrap();
    task.await?
}

#[tokio::test]
async fn monolith_uses_no_world_socket() -> io::Result<()> {
    let mut settings = config();
    let occupied = tokio::net::TcpListener::bind(settings.world).await?;
    settings.world = occupied.local_addr()?;
    let mono = Server::monolith(&settings, world()).await?;
    let addr = mono.local_addr()?;
    let admin = mono.admin_addr()?;
    let (stop, task) = run(mono);
    expect_ready(admin, 204).await?;
    play(addr).await?;
    assert!(
        http(admin, "metrics")
            .await?
            .contains("liltwire_world_commands_total 1")
    );
    stop.send(()).unwrap();
    task.await.unwrap()
}

#[cfg(feature = "adapters")]
#[tokio::test]
async fn world_is_live_but_not_routable_until_registration_succeeds() -> io::Result<()> {
    use liltwire_app::{
        adapters::discovery::{
            MemoryWorldRegistry, WorldDiscovery, WorldLease, WorldRegistrar, WorldTarget,
        },
        network::Policy,
    };
    use std::sync::Arc;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct Delayed {
        registry: MemoryWorldRegistry,
        release: Notify,
    }

    #[async_trait::async_trait]
    impl WorldRegistrar for Delayed {
        async fn register(&self, target: WorldTarget, ttl: Duration) -> io::Result<WorldLease> {
            self.release.notified().await;
            self.registry.register(target, ttl).await
        }
        async fn renew(&self, lease: &WorldLease) -> io::Result<()> {
            self.registry.renew(lease).await
        }
        async fn unregister(&self, lease: &WorldLease) -> io::Result<()> {
            self.registry.unregister(lease).await
        }
    }

    let registrar = Arc::new(Delayed::default());
    let backend = Server::world(&config(), world()).await?.with_registrar(
        registrar.clone(),
        "world-a",
        Duration::from_secs(30),
        Duration::from_secs(10),
    )?;
    let admin = backend.admin_addr()?;
    let addr = backend.local_addr()?;
    let (stop, task) = run(backend);
    let mut probe = Tcp::connect(addr, TcpConfig::plain()).await?;
    probe.try_send(b"LWA1/ready".as_slice().into(), Policy::Required)?;
    assert!(http(admin, "healthz").await?.starts_with("HTTP/1.1 204"));
    assert!(http(admin, "readyz").await?.starts_with("HTTP/1.1 503"));
    assert!(
        timeout(Duration::from_millis(50), probe.recv())
            .await
            .is_err()
    );
    registrar.release.notify_one();
    expect_ready(admin, 204).await?;
    assert_eq!(
        timeout(Duration::from_secs(2), probe.recv())
            .await??
            .as_deref(),
        Some(b"LWA1/available".as_slice())
    );
    stop.send(()).unwrap();
    task.await??;
    assert!(registrar.registry.discover().await?.is_empty());
    Ok(())
}

#[cfg(feature = "adapters")]
#[tokio::test]
async fn rejects_invalid_registration_timing_before_starting_modules() -> io::Result<()> {
    use liltwire_app::adapters::discovery::MemoryWorldRegistry;
    let registrar = std::sync::Arc::new(MemoryWorldRegistry::default());
    for (ttl, interval) in [
        (Duration::from_secs(1), Duration::ZERO),
        (Duration::from_secs(3), Duration::from_secs(2)),
        (Duration::from_micros(2500), Duration::from_millis(1)),
        (Duration::from_secs(86401), Duration::from_secs(1)),
    ] {
        assert!(matches!(
            Server::world(&config(), world()).await?.with_registrar(
                registrar.clone(), "world-a", ttl, interval
            ),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
    Ok(())
}

#[tokio::test]
async fn gateway_probes_the_world_protocol_and_tracks_shutdown() -> io::Result<()> {
    let mut settings = config();
    let backend = Server::world(&settings, world()).await?;
    settings.world = backend.local_addr()?;
    let gateway = Server::gateway(&settings).await?;
    let addr = gateway.local_addr()?;
    let admin = gateway.admin_addr()?;
    let (stop, task) = run(gateway);
    // The World socket is bound, but no handler is serving yet.
    expect_ready(admin, 503).await?;
    assert!(http(admin, "healthz").await?.starts_with("HTTP/1.1 204"));
    let (world_stop, world_task) = run(backend);
    expect_ready(admin, 204).await?;
    play(addr).await?;
    assert!(
        http(admin, "metrics")
            .await?
            .contains("liltwire_gateway_admitted_sessions_total 1")
    );
    world_stop.send(()).unwrap();
    world_task.await.unwrap()?;
    expect_ready(admin, 503).await?;
    stop.send(()).unwrap();
    task.await.unwrap()
}

struct Slow;
impl Module for Slow {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Greet, _, _>(|_, _| std::future::pending())
    }
}

#[tokio::test(start_paused = true)]
async fn timed_out_call_consumes_its_sequence_and_cancellation_fences_the_socket() -> io::Result<()>
{
    let w = World::builder(12, verify)
        .mount(Slow)?
        .build(1, Duration::from_secs(30))?;
    let mut a = w.local_client(b"one").await?;
    assert_eq!(
        failure(a.call::<Greet>(1).await.unwrap_err()),
        Failure::Timeout
    );
    assert_eq!(a.sequence(), 1);
    assert!(
        timeout(Duration::from_millis(100), a.call::<Greet>(1))
            .await
            .is_err()
    );
    assert_eq!(
        a.call::<Greet>(1).await.unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    Ok(())
}

#[tokio::test]
async fn server_owns_module_lifetime_on_stop_error() -> io::Result<()> {
    use std::sync::{Arc, Mutex};
    struct Audit(Arc<Mutex<Vec<&'static str>>>);
    impl Lifecycle for Audit {
        async fn start(&self) -> io::Result<()> {
            self.0.lock().unwrap().push("start");
            Ok(())
        }
        async fn stop(&self) -> io::Result<()> {
            self.0.lock().unwrap().push("stop");
            Ok(())
        }
        fn connected(&self, _: PlayerInfo) {
            self.0.lock().unwrap().push("in")
        }
        fn disconnected(&self, _: PlayerInfo) {
            self.0.lock().unwrap().push("out")
        }
    }
    let events = Arc::new(Mutex::new(Vec::new()));
    let world = World::builder(1, verify)
        .lifecycle(Audit(events.clone()))
        .mount(Friends)?
        .build(3, Duration::from_secs(30))?;
    assert!(!world.is_running());
    let service = Server::monolith(&config(), world.clone()).await?;
    let addr = service.local_addr()?;
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(service.run_until(async { rx.await.unwrap() }));
    let link = Tcp::connect(addr, TcpConfig::plain()).await?;
    let _client = Client::login(link, b"one").await?;
    tx.send(Err(io::Error::other("simulated owner exit")))
        .unwrap();
    assert_eq!(
        task.await.unwrap().unwrap_err().to_string(),
        "simulated owner exit"
    );
    assert!(!world.is_running());
    assert_eq!(*events.lock().unwrap(), ["start", "in", "out", "stop"]);
    Ok(())
}

#[tokio::test]
async fn discovery_refresh_changes_readiness_without_rebinding_clients() -> io::Result<()> {
    use liltwire_app::providers::Source;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("routes.toml");
    let mut settings = config();
    let backend = Server::world(&settings, world()).await?;
    settings.world = backend.local_addr()?;
    let (end_world, world_task) = run(backend);
    let publish = |revision, addr, healthy: &str| {
        let doc = format!(
            r#"[routes]
service = "match"
revision = {revision}
target = "one"
window_ms = 5000
max_pause_ms = 1000
parallelism = 1
[routes.backends.one]
addr = "{addr}"
capacity = 8
[discovery]
healthy = [{healthy}]
"#
        );
        std::fs::write(&file, doc)
    };
    publish(1, "192.0.2.1:9090".parse().unwrap(), "")?;
    assert!(
        Server::gateway_with_source(&settings, Source::file(&file))
            .await
            .is_err()
    );
    publish(1, settings.world, "\"one\"")?;
    let gateway = Server::gateway_with_source(&settings, Source::file(&file)).await?;
    let addr = gateway.local_addr()?;
    let admin = gateway.admin_addr()?;
    let (end_gateway, gateway_task) = run(gateway);
    expect_ready(admin, 204).await?;
    let mut active = Client::login(Tcp::connect(addr, TcpConfig::plain()).await?, b"one").await?;
    publish(2, settings.world, "")?;
    expect_ready(admin, 503).await?;
    assert_eq!(active.call::<Greet>(1).await?, (12, 1));
    publish(3, settings.world, "\"one\"")?;
    expect_ready(admin, 204).await?;
    active.logout().await?;
    end_gateway.send(()).unwrap();
    gateway_task.await.unwrap()?;
    end_world.send(()).unwrap();
    world_task.await.unwrap()
}

struct Visits(u64);

impl liltwire_app::actor::Actor for Visits {
    type Message = (Context, u64);
    type Reply = Result<(u64, u64), Failure>;

    async fn handle(&mut self, (ctx, value): Self::Message) -> io::Result<Self::Reply> {
        if !ctx.is_current() {
            return Ok(Err(Failure::Stale));
        }
        if value == 0 {
            return Err(io::Error::other("injected loss of state"));
        }
        self.0 += 1;
        Ok(Ok((ctx.player, self.0)))
    }
}

struct VisitModule(liltwire_app::actor::ActorConfig);

impl Module for VisitModule {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        let visits = routes.actor("visits", self.0, || Ok(Visits(0)))?;
        routes.register::<Greet, _, _>(move |ctx, id| {
            let visits = visits.clone();
            async move { visits.ask((ctx, id), Duration::from_secs(1)).await? }
        })
    }
}

#[tokio::test]
async fn supervised_actor_affects_world_and_gateway_readiness_and_fails_closed() -> io::Result<()> {
    use liltwire_app::actor::{ActorConfig, Fault, RestartPolicy, Status};
    let mut settings = config();
    let w = World::builder(12, verify)
        .mount(VisitModule(ActorConfig {
            restart: Some(RestartPolicy {
                max_restarts: 1,
                backoff: Duration::from_secs(2),
            }),
            ..Default::default()
        }))?
        .build(8, Duration::from_secs(5))?;
    let actor = w.actor("visits").unwrap().clone();
    assert_eq!(actor.status(), Status::Pending);
    assert!(!w.is_ready());
    let backend = Server::world(&settings, w.clone()).await?;
    settings.world = backend.local_addr()?;
    let admin = backend.admin_addr()?;
    let gateway = Server::gateway(&settings).await?;
    let addr = gateway.local_addr()?;
    let gateway_admin = gateway.admin_addr()?;
    let (_keep, world_task) = run(backend);
    let (stop, gateway_task) = run(gateway);
    expect_ready(gateway_admin, 204).await?;
    let mut a = Client::login(Tcp::connect(addr, TcpConfig::plain()).await?, b"one").await?;
    assert_eq!(a.call::<Greet>(10).await?, (1, 1));
    assert_eq!(
        failure(a.call::<Greet>(0).await.unwrap_err()),
        Failure::Internal
    );
    assert_eq!(
        failure(a.call::<Greet>(10).await.unwrap_err()),
        Failure::Busy
    );
    assert!(w.local_client(b"two").await.is_err());
    expect_ready(admin, 503).await?;
    expect_ready(gateway_admin, 503).await?;
    assert!(http(admin, "healthz").await?.starts_with("HTTP/1.1 204"));
    expect_ready(gateway_admin, 204).await?;
    expect_ready(admin, 204).await?;
    assert_eq!(a.call::<Greet>(10).await?, (1, 1));
    let metrics = http(admin, "metrics").await?;
    assert!(metrics.contains("liltwire_actor_restarts_total{actor=\"visits\"} 1"));
    assert!(metrics.contains("liltwire_actor_completed_total{actor=\"visits\"} 2"));
    // A fatal actor exit can close the transport before the failure is flushed.
    assert!(a.call::<Greet>(0).await.is_err());
    let err = timeout(Duration::from_secs(3), world_task)
        .await??
        .unwrap_err();
    assert!(err.to_string().contains("visits"));
    assert_eq!(actor.status(), Status::Failed(Fault::Handler));
    assert!(!w.is_running());
    stop.send(()).unwrap();
    gateway_task.await?
}

#[tokio::test]
async fn drain_closes_pending_login_but_an_authenticated_session_can_finish() -> io::Result<()> {
    let w = world();
    let server = Server::monolith(&config(), w.clone()).await?;
    let addr = server.local_addr()?;
    let admin = server.admin_addr()?;
    let (stop, task) = run(server);
    let mut existing = Client::login(Tcp::connect(addr, TcpConfig::plain()).await?, b"one").await?;
    let mut events = w.subscribe_sessions();
    let mut pending = Tcp::connect(addr, TcpConfig::plain()).await?;
    let connected = timeout(Duration::from_secs(1), events.recv())
        .await?
        .unwrap();
    assert_eq!(connected.phase, liltwire_app::SessionPhase::Connected);

    stop.send(()).unwrap();
    expect_ready(admin, 503).await?;
    assert!(!w.is_ready());
    assert!(w.start().await.is_err());
    assert!(w.local_client(b"two").await.is_err());
    assert!(!matches!(
        timeout(Duration::from_secs(1), pending.recv()).await?,
        Ok(Some(_))
    ));
    assert_eq!(existing.call::<Greet>(1).await?, (12, 1));
    existing.logout().await?;
    timeout(Duration::from_secs(2), task).await???;
    Ok(())
}

#[cfg(feature = "adapters")]
#[tokio::test]
async fn a_healthy_control_cannot_mask_an_unreachable_canary() -> io::Result<()> {
    use liltwire_app::{
        gateway::{
            Backend, Config,
            discovery::Discovery,
            rollout::{Rollout, Variant},
            routing::RouteKey,
        },
        infrastructure::GatewayAdapters,
        providers::DiscoverySnapshot,
    };
    let settings = config();
    let blue = Server::world(&settings, world()).await?;
    // Bind the candidate without serving its readiness protocol yet.
    let green = Server::world(&settings, world()).await?;
    let names: std::collections::BTreeSet<String> = ["blue".into(), "green".into()].into();
    let snapshot = DiscoverySnapshot {
        routes: Config {
            service: "profiles".into(),
            revision: 1,
            target: "blue".into(),
            backends: [
                (
                    "blue".into(),
                    Backend {
                        addr: blue.local_addr()?,
                        capacity: 3,
                    },
                ),
                (
                    "green".into(),
                    Backend {
                        addr: green.local_addr()?,
                        capacity: 3,
                    },
                ),
            ]
            .into(),
            window_ms: 5000,
            max_pause_ms: 500,
            parallelism: 1,
        },
        discovery: Discovery {
            healthy: names.clone(),
            failure_threshold: 3,
            cooldown_ms: 5000,
        },
    };
    let key = RouteKey {
        region_id: 1,
        realm_id: 1,
        route: 1,
    };
    let adapters = GatewayAdapters::new("probes", |_| async {
        Err(io::ErrorKind::PermissionDenied.into())
    });
    let policy: Rollout = toml::from_str(
        "experiment='profiles'\nstable=['blue']\ncandidate=['green']\ncandidate_bps=0",
    )
    .unwrap();
    let (gateway, control) = Server::gateway_with_routes(
        &settings,
        snapshot,
        [(key, names)].into(),
        key.route,
        adapters,
    )
    .await?
    .with_account_rollout(policy)?;
    let admin = gateway.admin_addr()?;
    let (blue_stop, blue_task) = run(blue);
    let (gateway_stop, gateway_task) = run(gateway);
    expect_ready(admin, 204).await?;
    let (_, mut policy) = control.rollout().unwrap();
    policy.include_accounts.insert(42);
    control.replace_rollout(1, policy)?;
    assert!(http(admin, "readyz").await?.starts_with("HTTP/1.1 503"));
    assert!(http(admin, "healthz").await?.starts_with("HTTP/1.1 204"));
    let (green_stop, green_task) = run(green);
    expect_ready(admin, 204).await?;
    green_stop.send(()).unwrap();
    green_task.await??;
    expect_ready(admin, 503).await?;
    control.cutover(2, Variant::Stable)?;
    expect_ready(admin, 204).await?;
    gateway_stop.send(()).unwrap();
    gateway_task.await??;
    blue_stop.send(()).unwrap();
    blue_task.await??;
    Ok(())
}

#[tokio::test]
async fn closing_admissions_is_permanent_and_stops_ticket_issue_and_resume() -> io::Result<()> {
    let w = World::ticketed(7, TicketPolicy::default())
        .mount(Friends)?
        .build(3, Duration::from_secs(10))?;
    let id = Identity {
        account_id: 1,
        user_id: 1,
        region_id: 1,
        realm_id: 1,
        generation: 1,
    };
    let grant = w.issue_login(id, 0)?;
    let client = w.local_client(grant.as_bytes()).await?;
    let ticket = client.disconnect();
    let next = w.issue_login(
        Identity {
            account_id: 2,
            user_id: 2,
            ..id
        },
        0,
    )?;
    w.clone().close_admissions();
    w.close_admissions();
    assert!(w.admissions_closed());
    assert!(!w.is_ready());
    assert!(w.issue_login(id, 0).is_err());
    assert!(w.local_client(next.as_bytes()).await.is_err());
    assert!(Client::resume(w.local_stream()?, ticket).await.is_err());
    assert!(w.start().await.is_err());
    w.stop().await
}

#[cfg(feature = "adapters")]
#[tokio::test]
async fn capacity_metrics_are_served_without_player_labels() -> io::Result<()> {
    use liltwire_app::{
        adapters::outbox::OutboxStats, capacity::CapacityMetrics, cluster::DirectoryStats,
        game::netcode::ViewStats,
    };
    let metrics = CapacityMetrics::default();
    metrics.record(
        DirectoryStats {
            revision: 4,
            rooms: 2,
            queued: 7,
            queued_bytes: 80,
            rejected: 3,
            minimum_lease: Some(Duration::from_secs(4)),
        },
        OutboxStats {
            pending: 6,
            dead: 1,
            oldest_lag: Duration::from_millis(125),
        },
        ViewStats {
            applied: 100,
            full: 3,
            resyncs: 5,
            overflows: 1,
        },
        8,
    );
    let server = Server::monolith(&config(), world())
        .await?
        .with_capacity_metrics(metrics.with_alerts(liltwire_app::capacity::CapacityLimits {
            stale_after: Duration::from_secs(60),
            minimum_lease: Duration::from_secs(1),
            outbox_lag: Duration::from_millis(125),
            tolerated_dead: 0,
        }));
    let addr = server.admin_addr()?;
    let (stop, runner) = run(server);
    let body = http(addr, "metrics").await?;
    for line in [
        "liltwire_directory_minimum_lease_ms 4000",
        "liltwire_directory_rejected_total 3",
        "liltwire_outbox_oldest_ms 125",
        "liltwire_dead_letter_replays_total 8",
        "liltwire_view_full_ratio 0.03",
        "liltwire_capacity_alert{reason=\"outbox_lag\"} 1",
        "liltwire_capacity_alert{reason=\"dead_letters\"} 1",
        "liltwire_capacity_alert{reason=\"missing\"} 0",
    ] {
        assert!(body.lines().any(|s| s == line), "{line}");
    }
    stop.send(()).unwrap();
    runner.await?
}

#[cfg(feature = "adapters")]
#[tokio::test(start_paused = true)]
async fn capacity_alerts_age_leases_suppress_stale_data_and_recover() {
    use liltwire_app::{
        adapters::outbox::OutboxStats,
        capacity::{CapacityAlert::*, CapacityLimits, CapacityMetrics},
        cluster::DirectoryStats,
    };
    let metrics = CapacityMetrics::default();
    let reader = metrics.clone();
    let limits = CapacityLimits {
        stale_after: Duration::from_secs(5),
        minimum_lease: Duration::from_secs(1),
        outbox_lag: Duration::from_secs(2),
        tolerated_dead: 1,
    };
    let mut directory = DirectoryStats {
        revision: 10,
        rooms: 1,
        queued: 0,
        queued_bytes: 0,
        rejected: 0,
        minimum_lease: Some(Duration::from_secs(3)),
    };
    assert_eq!(reader.alerts(limits), [Missing]);
    let scrape = |reader: &CapacityMetrics| {
        let mut text = String::new();
        reader.clone().with_alerts(limits).append_metrics(&mut text);
        assert_eq!(text.matches("liltwire_capacity_alert{").count(), 5);
        text
    };
    assert!(scrape(&reader).contains("reason=\"missing\"} 1"));
    metrics.record(
        directory,
        OutboxStats {
            pending: 1,
            dead: 2,
            oldest_lag: Duration::from_secs(2),
        },
        Default::default(),
        0,
    );
    assert_eq!(reader.alerts(limits), [OutboxLag, DeadLetters]);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        reader.alerts(limits),
        [LeaseExpiring, OutboxLag, DeadLetters]
    );
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(reader.alerts(limits), [Stale]);
    let stale = scrape(&reader);
    assert!(stale.contains("reason=\"stale\"} 1"));
    assert!(stale.contains("reason=\"dead_letters\"} 0"));
    directory.minimum_lease = None;
    metrics.record(
        directory,
        OutboxStats {
            dead: 1,
            ..Default::default()
        },
        Default::default(),
        1,
    );
    assert!(reader.alerts(limits).is_empty());
    assert!(!scrape(&reader).contains("} 1"));
}

#[cfg(feature = "eventbus")]
#[tokio::test(start_paused = true)]
async fn capacity_events_publish_changes_and_recover_after_backpressure() -> io::Result<()> {
    use liltwire_app::{
        adapters::outbox::{MemoryOutbox, OutboxStats, OutboxStore},
        capacity::{CapacityAlert::*, CapacityLimits, CapacityMetrics, CapacityNotice},
        cluster::DirectoryStats,
        eventbus::{EventEnvelope, OutboxBus},
        profile::Store,
    };
    let metrics = CapacityMetrics::default();
    let store = Store::memory();
    let queue = std::sync::Arc::new(MemoryOutbox::with_capacity(1)?);
    let bus = OutboxBus(queue.clone());
    assert!(
        metrics
            .publish_alerts(&store, &bus, "gateway", 1)
            .await
            .is_err()
    );
    let metrics = metrics.with_alerts(CapacityLimits {
        stale_after: Duration::from_secs(5),
        minimum_lease: Duration::from_secs(1),
        outbox_lag: Duration::from_secs(2),
        tolerated_dead: 0,
    });
    let publish = |at| metrics.publish_alerts(&store, &bus, "gateway", at);
    let next = async || {
        let lease = queue.claim("ops", Duration::from_secs(5)).await?.unwrap();
        let envelope = EventEnvelope::decode(&lease.event.payload)?;
        let notice = envelope.read::<CapacityNotice>()?;
        assert!(queue.ack(&lease).await?);
        io::Result::Ok((envelope.sequence, envelope.occurred_at, notice.active))
    };
    assert!(
        metrics
            .publish_alerts(&store, &bus, "bad name", 1)
            .await
            .is_err()
    );
    assert_eq!(publish(1).await?, 1);
    assert_eq!(publish(2).await?, 0);
    let sample = |dead| {
        metrics.record(
            DirectoryStats {
                revision: 1,
                rooms: 1,
                queued: 0,
                queued_bytes: 0,
                rejected: 0,
                minimum_lease: None,
            },
            OutboxStats {
                dead,
                ..Default::default()
            },
            Default::default(),
            0,
        )
    };
    sample(1);
    assert_eq!(
        publish(3).await.unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(next().await?, (1, 1, vec![Missing]));
    sample(0);
    // The pending event fills the only slot before the recovery can queue.
    assert_eq!(
        publish(4).await.unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(next().await?, (2, 3, vec![DeadLetters]));
    assert_eq!(publish(5).await?, 1);
    assert_eq!(next().await?, (3, 4, vec![]));
    assert_eq!(publish(6).await?, 0);
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(publish(7).await?, 1);
    assert_eq!(next().await?, (4, 7, vec![Stale]));
    Ok(())
}

#[cfg(all(feature = "eventbus", feature = "fjall"))]
#[tokio::test]
async fn capacity_reopens_a_lost_publication_with_the_original_identity() -> io::Result<()> {
    use liltwire_app::{
        adapters::outbox::{MemoryOutbox, OutboxStats, OutboxStore},
        capacity::{CapacityAlert, CapacityLimits, CapacityMetrics, CapacityNotice},
        cluster::DirectoryStats,
        eventbus::{EventEnvelope, OutboxBus, Publisher},
        profile::Store,
        storage::Database,
    };
    struct LostReply(OutboxBus);
    #[async_trait::async_trait]
    impl Publisher for LostReply {
        async fn publish(&self, event: &EventEnvelope) -> io::Result<()> {
            self.0.publish(event).await?;
            Err(io::ErrorKind::TimedOut.into())
        }
    }
    let tmp = tempfile::tempdir()?;
    let open = async || {
        Database::fjall(tmp.path(), "alerts", Default::default())
            .await
            .map(Store::database)
    };
    let queue = std::sync::Arc::new(MemoryOutbox::new());
    let bus = OutboxBus(queue.clone());
    let metrics = CapacityMetrics::default().with_alerts(CapacityLimits {
        stale_after: Duration::from_secs(60),
        minimum_lease: Duration::ZERO,
        outbox_lag: Duration::from_secs(5),
        tolerated_dead: 0,
    });
    let record = |dead| {
        metrics.record(
            DirectoryStats {
                revision: 1,
                rooms: 1,
                queued: 0,
                queued_bytes: 0,
                rejected: 0,
                minimum_lease: None,
            },
            OutboxStats {
                dead,
                ..Default::default()
            },
            Default::default(),
            0,
        )
    };
    record(0);
    {
        let store = open().await?;
        assert_eq!(
            metrics.publish_alerts(&store, &bus, "realm.1", 10).await?,
            0
        );
        record(1);
        assert_eq!(
            metrics
                .publish_alerts(&store, &LostReply(bus.clone()), "realm.1", 11)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut
        );
    }
    let claim = async || {
        let lease = queue.claim("ops", Duration::from_secs(10)).await?.unwrap();
        assert!(queue.ack(&lease).await?);
        EventEnvelope::decode(&lease.event.payload)
    };
    let original = claim().await?;
    assert_eq!(
        original.read::<CapacityNotice>()?.active,
        [CapacityAlert::DeadLetters]
    );
    record(0);
    let reopened = open().await?;
    assert_eq!(
        metrics
            .publish_alerts(&reopened, &bus, "realm.1", 12)
            .await?,
        2
    );
    assert!(claim().await? == original);
    let recovery = claim().await?;
    assert_eq!(recovery.sequence, 2);
    assert!(recovery.read::<CapacityNotice>()?.active.is_empty());
    assert_eq!(
        metrics
            .publish_alerts(&reopened, &bus, "realm.1", 13)
            .await?,
        0
    );
    assert_eq!(queue.stats().await?.pending, 0);
    Ok(())
}

#[cfg(feature = "commerce")]
#[tokio::test]
async fn resident_monitor_exposes_metrics_and_opt_in_readiness() -> io::Result<()> {
    use liltwire_app::{
        adapters::{messaging::MemoryBus, outbox::MemoryOutbox},
        commerce::{PaymentReconciler, Shop},
        economy::Bank,
        infrastructure::AccountFloors,
        mailbox::Mailbox,
        maintenance::{CancellationToken, ResidentManager},
        profile::Store,
        providers::payment::PaymentRegistry,
    };
    let store = Store::memory();
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store.clone());
    let shop = Shop::new(store.clone());
    let floors = AccountFloors::new(store);
    let registry = PaymentRegistry::new();
    let bus = MemoryBus::new(4)?;
    let outbox = MemoryOutbox::new();
    let manager = ResidentManager::new(
        PaymentReconciler {
            shop: &shop,
            bank: &bank,
            mail: &mail,
            outbox: &outbox,
            registry: &registry,
            order_total_channels: &[],
        },
        &floors,
        &[],
        &bus,
        Default::default(),
        Default::default(),
    )?;
    let monitor = manager.monitor();
    let server = Server::monolith(&config(), world())
        .await?
        .with_resident_monitor(monitor.clone())
        .readiness_probe(move || monitor.ready());
    let addr = server.admin_addr()?;
    let (stop, runner) = run(server);
    expect_ready(addr, 503).await?;
    let token = CancellationToken::new();
    let check = async {
        expect_ready(addr, 204).await?;
        let payload = http(addr, "metrics").await?;
        assert!(payload.contains("liltwire_resident_ready 1"));
        assert!(payload.contains("liltwire_resident_pages_total{task=\"audit\"} 1"));
        token.cancel();
        io::Result::Ok(())
    };
    tokio::try_join!(manager.run(token.clone(), |_, _| {}), check)?;
    expect_ready(addr, 503).await?;
    stop.send(()).unwrap();
    runner.await?
}
