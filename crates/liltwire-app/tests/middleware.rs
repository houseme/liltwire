use liltwire_app::{Bytes, prelude::*};
use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

const GRACE: Duration = Duration::from_secs(60);
type Log = Arc<Mutex<Vec<String>>>;
struct Echo;
impl Route for Echo {
    const ID: u16 = 1;
    const NAME: &'static str = "echo";
    type Request = u8;
    type Response = u8;
}
struct Read;
impl Route for Read {
    const ID: u16 = 2;
    const NAME: &'static str = "read";
    type Request = ();
    type Response = u8;
}

fn verify(credential: &[u8]) -> io::Result<VerifiedPlayer> {
    if credential != b"test" {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(VerifiedPlayer {
        player: 12,
        last_sequence: 0,
    })
}
fn failure(err: io::Error) -> Failure {
    *err.get_ref().unwrap().downcast_ref::<Failure>().unwrap()
}

struct GameModule(Log);
impl Module for GameModule {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Read, _, _>(|_, ()| async { Ok(7) })?;
        routes.register::<Echo, _, _>(move |_, input| {
            self.0.lock().unwrap().push("handler".into());
            async move {
                if input == 0 {
                    Err(Failure::Busy)
                } else {
                    Ok(input)
                }
            }
        })
    }
}

struct Trace(&'static str, Log);
impl Middleware for Trace {
    async fn handle(
        &self,
        ctx: &Context,
        payload: Bytes,
        next: Next<'_>,
    ) -> Result<Bytes, Failure> {
        assert_eq!((ctx.player, ctx.room), (12, 4));
        self.1.lock().unwrap().push(format!("{} in", self.0));
        let result = next.run(payload).await;
        self.1.lock().unwrap().push(format!(
            "{} {}",
            self.0,
            if result.is_ok() { "out" } else { "error" }
        ));
        result
    }
}
struct Adjust;
impl Middleware for Adjust {
    async fn handle(&self, _: &Context, payload: Bytes, next: Next<'_>) -> Result<Bytes, Failure> {
        match payload[0] {
            1 => Err(Failure::Denied),
            2 => Ok(Bytes::from_static(&[8])),
            3 => Ok(vec![0; 32769].into()),
            _ => {
                let response = next.run(payload).await?;
                Ok(Bytes::from(vec![response[0] + 1]))
            }
        }
    }
}

#[tokio::test]
async fn guard_then_global_then_scoped_filters_wrap_response_and_failures() -> io::Result<()> {
    let log = Log::default();
    let audit = log.clone();
    let world = World::builder(4, verify)
        .route_middleware::<Echo>(Trace("echo", log.clone()))
        .mount(GameModule(log.clone()))?
        .middleware(Trace("global", log.clone()))
        .route_middleware::<Echo>(Adjust)
        .guard(move |ctx| {
            audit.lock().unwrap().push("guard".into());
            if ctx.sequence == 1 {
                Err(Failure::Denied)
            } else {
                Ok(())
            }
        })
        .build(1, GRACE)?;
    let mut player = world.local_client(b"test").await?;
    let history = || std::mem::take(&mut *log.lock().unwrap());
    assert_eq!(
        failure(player.call::<Echo>(4).await.unwrap_err()),
        Failure::Denied
    );
    assert_eq!(history(), ["guard"]);
    assert_eq!(player.call::<Read>(()).await?, 7);
    assert_eq!(history(), ["guard", "global in", "global out"]);
    assert_eq!(player.call::<Echo>(9).await?, 10);
    assert_eq!(
        history(),
        [
            "guard",
            "global in",
            "echo in",
            "handler",
            "echo out",
            "global out"
        ]
    );
    assert_eq!(
        failure(player.call::<Echo>(0).await.unwrap_err()),
        Failure::Busy
    );
    assert_eq!(
        history(),
        [
            "guard",
            "global in",
            "echo in",
            "handler",
            "echo error",
            "global error"
        ]
    );
    assert_eq!(
        failure(player.call::<Echo>(1).await.unwrap_err()),
        Failure::Denied
    );
    assert_eq!(
        history(),
        [
            "guard",
            "global in",
            "echo in",
            "echo error",
            "global error"
        ]
    );
    assert_eq!(player.call::<Echo>(2).await?, 8);
    assert_eq!(
        history(),
        ["guard", "global in", "echo in", "echo out", "global out"]
    );
    assert_eq!(
        failure(player.call::<Echo>(3).await.unwrap_err()),
        Failure::Internal
    );
    assert_eq!(world.stats().failures, 4);
    player.logout().await
}

#[test]
fn mismatched_route_cannot_capture_an_existing_handler() {
    struct Wrong;
    impl Route for Wrong {
        const ID: u16 = Echo::ID;
        const NAME: &'static str = "unrelated";
        type Request = ();
        type Response = ();
    }
    let result = World::builder(4, verify)
        .mount(GameModule(Log::default()))
        .unwrap()
        .route_middleware::<Wrong>(Adjust)
        .build(1, GRACE);
    assert_eq!(result.err().unwrap().kind(), io::ErrorKind::InvalidInput);
}

struct Hook(&'static str, Log);
impl Hook {
    fn record(&self, event: &str) {
        self.1.lock().unwrap().push(format!("{} {event}", self.0));
    }
}
impl Lifecycle for Hook {
    async fn start(&self) -> io::Result<()> {
        self.record("start");
        match self.0 {
            "fail" => Err(io::Error::other("startup failed")),
            "hang" => std::future::pending().await,
            _ => Ok(()),
        }
    }
    async fn stop(&self) -> io::Result<()> {
        self.record("stop");
        if self.0 == "bad-stop" {
            return Err(io::Error::other("stop failed"));
        }
        Ok(())
    }
    fn connected(&self, info: PlayerInfo) {
        self.record(&format!("in {}", info.generation));
    }
    fn disconnected(&self, info: PlayerInfo) {
        self.record(&format!("out {}", info.generation));
    }
}
struct WithHook(Log);
impl Module for WithHook {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.lifecycle(Hook("module", self.0));
        routes.register::<Read, _, _>(|_, ()| async { Ok(1) })
    }
}

#[tokio::test]
async fn lifecycle_runs_once_across_clones_and_unwinds_even_after_stop_error() -> io::Result<()> {
    let log = Log::default();
    let w = World::builder(4, verify)
        .mount(WithHook(log.clone()))?
        .lifecycle(Hook("bad-stop", log.clone()))
        .build(1, GRACE)?;
    assert!(!w.is_running());
    assert!(w.local_client(b"test").await.is_err());
    let other = w.clone();
    tokio::try_join!(w.start(), other.start())?;
    assert!(w.is_running());
    assert!(w.local_client(b"deny").await.is_err());
    let player = w.local_client(b"test").await?;
    assert_eq!(
        w.stop().await.unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    player.logout().await?;
    assert_eq!(other.stop().await.unwrap_err().to_string(), "stop failed");
    assert!(!w.is_running());
    w.stop().await?;
    assert!(w.start().await.is_err());
    assert!(w.local_client(b"test").await.is_err());
    assert_eq!(
        *log.lock().unwrap(),
        [
            "module start",
            "bad-stop start",
            "module in 1",
            "bad-stop in 1",
            "bad-stop out 1",
            "module out 1",
            "bad-stop stop",
            "module stop"
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn failed_or_timed_out_start_rolls_back_only_started_hooks() -> io::Result<()> {
    for (failure, kind) in [
        ("fail", io::ErrorKind::Other),
        ("hang", io::ErrorKind::TimedOut),
    ] {
        let log = Log::default();
        let w = World::builder(4, verify)
            .lifecycle(Hook("first", log.clone()))
            .mount(WithHook(log.clone()))?
            .lifecycle(Hook(failure, log.clone()))
            .lifecycle(Hook("unreached", log.clone()))
            .build(1, GRACE)?;
        assert_eq!(w.start().await.unwrap_err().kind(), kind);
        assert!(w.local_client(b"test").await.is_err());
        w.stop().await?;
        assert_eq!(
            *log.lock().unwrap(),
            [
                "first start",
                "module start",
                &format!("{failure} start"),
                "module stop",
                "first stop"
            ]
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelled_start_can_be_cleaned_up_without_repeating_hooks() -> io::Result<()> {
    let log = Log::default();
    let w = World::builder(4, verify)
        .mount(WithHook(log.clone()))?
        .lifecycle(Hook("hang", log.clone()))
        .build(1, GRACE)?;
    assert!(
        tokio::time::timeout(Duration::from_secs(1), w.start())
            .await
            .is_err()
    );
    assert!(w.start().await.is_err());
    w.stop().await?;
    assert_eq!(
        *log.lock().unwrap(),
        ["module start", "hang start", "module stop"]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelled_stop_retries_the_interrupted_hook_but_skips_completed_hooks() -> io::Result<()> {
    struct Drain(Arc<Notify>, Log);
    impl Lifecycle for Drain {
        async fn stop(&self) -> io::Result<()> {
            self.1.lock().unwrap().push("drain".into());
            self.0.notified().await;
            Ok(())
        }
    }
    let resume = Arc::new(Notify::new());
    let log = Log::default();
    let world = World::builder(4, verify)
        .mount(WithHook(log.clone()))?
        .lifecycle(Drain(resume.clone(), log.clone()))
        .lifecycle(Hook("last", log.clone()))
        .build(1, GRACE)?;
    world.start().await?;
    log.lock().unwrap().clear();

    // Cancel from outside before the five-second hook deadline expires.
    assert!(
        tokio::time::timeout(Duration::from_secs(1), world.stop())
            .await
            .is_err()
    );
    assert!(!world.is_running());
    assert_eq!(*log.lock().unwrap(), ["last stop", "drain"]);
    resume.notify_one();
    world.clone().stop().await?;
    world.stop().await?;
    assert_eq!(
        *log.lock().unwrap(),
        ["last stop", "drain", "drain", "module stop"]
    );
    Ok(())
}

struct Delay(Arc<Notify>);
impl Middleware for Delay {
    async fn handle(&self, ctx: &Context, body: Bytes, next: Next<'_>) -> Result<Bytes, Failure> {
        if ctx.sequence == 1 {
            self.0.notified().await;
        }
        next.run_with(body, ctx.sequence).await
    }
}

#[tokio::test(start_paused = true)]
async fn command_deadline_includes_filter_and_consumes_sequence() -> io::Result<()> {
    let w = World::builder(4, verify)
        .middleware(Delay(Arc::default()))
        .mount(GameModule(Log::default()))?
        .build(1, GRACE)?;
    let mut player = w.local_client(b"test").await?;
    assert_eq!(
        failure(player.call::<Echo>(9).await.unwrap_err()),
        Failure::Timeout
    );
    assert_eq!(player.call::<Echo>(8).await?, 8);
    assert_eq!(player.sequence(), 2);
    assert_eq!(w.stats().timeouts, 1);
    assert_eq!(w.stats().panics, 0);
    player.logout().await
}

#[tokio::test(start_paused = true)]
async fn resume_fences_a_delayed_continuation_and_stale_disconnect() -> io::Result<()> {
    let log = Log::default();
    let unblock = Arc::new(Notify::new());
    let w = World::builder(4, verify)
        .middleware(Delay(unblock.clone()))
        .lifecycle(Hook("world", log.clone()))
        .mount(GameModule(log.clone()))?
        .build(1, GRACE)?;
    w.start().await?;
    let mut player = w.local_client(b"test").await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), player.call::<Echo>(9))
            .await
            .is_err()
    );
    let mut resumed = Client::resume(w.local_stream()?, player.disconnect()).await?;
    assert_eq!(resumed.sequence(), 1);
    unblock.notify_one();
    assert_eq!(resumed.call::<Echo>(2).await?, 2);
    resumed.logout().await?;
    w.stop().await?;
    assert_eq!(
        *log.lock().unwrap(),
        [
            "world start",
            "world in 1",
            "world in 2",
            "handler",
            "world out 2",
            "world stop"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn player_hooks_drive_scene_admission_and_release() -> io::Result<()> {
    use liltwire_app::game::scene::Scenes;

    struct SceneBinding(Arc<Mutex<Scenes>>);
    impl Lifecycle for SceneBinding {
        async fn start(&self) -> io::Result<()> {
            self.0.lock().unwrap().create(4, 1, 1)
        }

        fn connected(&self, info: PlayerInfo) {
            self.0.lock().unwrap().join(info.room, info.player).unwrap();
        }

        fn disconnected(&self, info: PlayerInfo) {
            let mut scenes = self.0.lock().unwrap();
            let seat = scenes.seat(info.player).unwrap();
            scenes.disconnect(seat).unwrap();
        }

        async fn stop(&self) -> io::Result<()> {
            let mut scenes = self.0.lock().unwrap();
            scenes.finish(4)?;
            scenes.close(4)?;
            Ok(())
        }
    }

    let scenes = Arc::new(Mutex::new(Scenes::new(1, 1, 30)?));
    let checks = scenes.clone();
    let world = World::builder(4, verify)
        .mount(GameModule(Log::default()))?
        .lifecycle(SceneBinding(scenes.clone()))
        .guard(move |ctx| {
            let scenes = checks.lock().unwrap();
            let seat = scenes.seat(ctx.player).ok_or(Failure::Denied)?;
            scenes.check(seat).map_err(|_| Failure::Denied)
        })
        .build(1, GRACE)?;
    world.start().await?;
    let mut player = world.local_client(b"test").await?;
    assert_eq!(
        failure(player.call::<Echo>(1).await.unwrap_err()),
        Failure::Denied
    );
    let seat = {
        let mut scenes = scenes.lock().unwrap();
        let seat = scenes.seat(player.player()).unwrap();
        scenes.set_ready(seat, true)?;
        scenes.start(seat.scene)?;
        seat
    };
    assert_eq!(player.call::<Echo>(2).await?, 2);
    player.logout().await?;
    assert!(scenes.lock().unwrap().check(seat).is_err());
    world.stop().await?;
    assert!(scenes.lock().unwrap().seat(seat.player).is_none());
    Ok(())
}

struct Bonus(u8);
struct Grant(u8);

impl Middleware for Grant {
    async fn handle(&self, ctx: &Context, body: Bytes, next: Next<'_>) -> Result<Bytes, Failure> {
        let previous = ctx.extension::<Bonus>().map(|bonus| bonus.0);
        if self.0 == 1 {
            assert_eq!(previous, None);
        } else {
            assert_eq!(previous, Some(1));
        }
        let body = if body.as_ref() == [99] {
            vec![0; 32769].into()
        } else {
            body
        };
        let result = next.run_with(body, Bonus(self.0)).await;
        assert_eq!(ctx.extension::<Bonus>().map(|bonus| bonus.0), previous);
        result
    }
}

struct Rewards;
impl Module for Rewards {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Echo, _, _>(|ctx, input| async move {
            assert_eq!(ctx.route_name, Echo::NAME);
            assert!(ctx.started_at <= std::time::Instant::now());
            assert!(ctx.extension::<u8>().is_none());
            Ok(input + ctx.extension::<Bonus>().unwrap().0)
        })?;
        routes.register::<Read, _, _>(
            |ctx, ()| async move { Ok(ctx.extension::<Bonus>().unwrap().0) },
        )
    }
}

#[tokio::test]
async fn route_extensions_shadow_globals_only_for_the_current_command() -> io::Result<()> {
    let world = World::builder(4, verify)
        .mount(Rewards)?
        .middleware(Grant(1))
        .route_middleware::<Echo>(Grant(3))
        .build(1, GRACE)?;
    assert_eq!(world.route_name(Echo::ID), Some(Echo::NAME));
    assert_eq!(world.route_name(99), None);
    let mut player = world.local_client(b"test").await?;
    assert_eq!(
        failure(player.call::<Echo>(99).await.unwrap_err()),
        Failure::Invalid
    );
    assert_eq!(player.call::<Echo>(5).await?, 8);
    assert_eq!(player.call::<Read>(()).await?, 1);
    Ok(())
}

struct TrackCommand(Arc<()>);

impl Middleware for TrackCommand {
    async fn handle(&self, ctx: &Context, body: Bytes, next: Next<'_>) -> Result<Bytes, Failure> {
        assert!(ctx.extension::<Arc<()>>().is_none());
        next.run_with(body, self.0.clone()).await
    }
}

struct WaitOnce;

impl Module for WaitOnce {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Echo, _, _>(|ctx, input| async move {
            let token = ctx.extension::<Arc<()>>().unwrap();
            assert_eq!(ctx.extension::<Bonus>().unwrap().0, 1);
            if ctx.sequence == 1 {
                std::future::pending::<()>().await;
            }
            assert_eq!(Arc::strong_count(token), 3);
            Ok(input)
        })
    }
}

#[tokio::test(start_paused = true)]
async fn timeout_releases_nested_extensions_before_next_command() -> io::Result<()> {
    let token = Arc::new(());
    let world = World::builder(4, verify)
        .middleware(TrackCommand(token.clone()))
        .route_middleware::<Echo>(Grant(1))
        .mount(WaitOnce)?
        .build(1, GRACE)?;
    let mut player = world.local_client(b"test").await?;
    assert_eq!(
        failure(player.call::<Echo>(1).await.unwrap_err()),
        Failure::Timeout
    );
    assert_eq!(Arc::strong_count(&token), 2);
    assert_eq!(player.call::<Echo>(2).await?, 2);
    assert_eq!(Arc::strong_count(&token), 2);
    player.logout().await
}
