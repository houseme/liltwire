use liltwire_app::prelude::*;
use std::{io, sync::Arc, time::Duration};
use tokio::{sync::Notify, time::timeout};

struct Wait;
impl Route for Wait {
    const ID: u16 = 777;
    const NAME: &'static str = "test.wait";
    type Request = bool;
    type Response = u64;
}

#[derive(Clone, Default)]
struct Barrier {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Module for Barrier {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Wait, _, _>(move |ctx, block| {
            let barrier = self.clone();
            async move {
                if block {
                    barrier.entered.notify_one();
                    barrier.release.notified().await;
                }
                Ok(ctx.sequence)
            }
        })
    }
}

fn builder() -> liltwire_app::WorldBuilder {
    World::builder(1, |credential| {
        Ok(VerifiedPlayer {
            player: credential[0].into(),
            last_sequence: 0,
        })
    })
}

#[tokio::test(start_paused = true)]
async fn unrelated_players_do_not_queue_behind_a_slow_handler() -> io::Result<()> {
    let barrier = Barrier::default();
    let world = builder()
        .mount(barrier.clone())?
        .build(2, Duration::from_secs(30))?;
    let mut first = world.local_client(&[1]).await?;
    let mut second = world.local_client(&[65]).await?;
    let stalled = tokio::spawn(async move { first.call::<Wait>(true).await });
    barrier.entered.notified().await;
    let reply = timeout(Duration::from_millis(50), second.call::<Wait>(false)).await;
    barrier.release.notify_one();
    assert_eq!(stalled.await.unwrap()?, 1);
    assert_eq!(reply??, 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn reconnect_still_waits_for_an_admitted_handler() -> io::Result<()> {
    let barrier = Barrier::default();
    let world = builder()
        .mount(barrier.clone())?
        .build(1, Duration::from_secs(30))?;
    let mut first = world.local_client(&[1]).await?;
    assert!(
        timeout(Duration::from_millis(50), first.call::<Wait>(true))
            .await
            .is_err()
    );
    barrier.entered.notified().await;
    let mut second = Client::resume(world.local_stream()?, first.disconnect()).await?;
    let mut reply = std::pin::pin!(second.call::<Wait>(false));
    assert!(
        timeout(Duration::from_millis(50), &mut reply)
            .await
            .is_err()
    );
    barrier.release.notify_one();
    assert_eq!(reply.await?, 2);
    Ok(())
}

struct Broken;
impl Lifecycle for Broken {
    fn disconnected(&self, _: PlayerInfo) {
        panic!("disconnect hook failed")
    }
}

#[tokio::test]
async fn disconnect_hook_failure_does_not_leave_a_phantom_session() -> io::Result<()> {
    let world = builder()
        .mount(Barrier::default())?
        .lifecycle(Broken)
        .build(1, Duration::from_secs(30))?;
    world.start().await?;
    let client = world.local_client(&[1]).await?;
    let closed = client.logout().await;
    assert_eq!(world.stats().online, 0);
    world.stop().await?;
    closed
}

#[tokio::test(start_paused = true)]
async fn concurrency_remains_bounded_across_distinct_players() -> io::Result<()> {
    let barrier = Barrier::default();
    let world = builder()
        .mount(barrier.clone())?
        .build(65, Duration::from_secs(30))?;
    let mut tasks = tokio::task::JoinSet::new();
    for id in 1..=64 {
        let mut client = world.local_client(&[id]).await?;
        tasks.spawn(async move { client.call::<Wait>(true).await });
        timeout(Duration::from_millis(100), barrier.entered.notified()).await?;
    }
    let mut last = world.local_client(&[65]).await?;
    let mut reply = std::pin::pin!(last.call::<Wait>(false));
    assert!(
        timeout(Duration::from_millis(100), &mut reply)
            .await
            .is_err()
    );
    barrier.release.notify_one();
    assert_eq!(timeout(Duration::from_millis(100), &mut reply).await??, 1);
    barrier.release.notify_waiters();
    while let Some(result) = tasks.join_next().await {
        assert_eq!(result.unwrap()?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn lifecycle_unwinds_started_modules_even_when_a_hook_panics() -> io::Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Early(Arc<AtomicBool>);
    impl Lifecycle for Early {
        async fn stop(&self) -> io::Result<()> {
            self.0.store(true, Ordering::Relaxed);
            Ok(())
        }
    }
    struct Panics(bool);
    impl Lifecycle for Panics {
        async fn start(&self) -> io::Result<()> {
            assert!(!self.0, "start failed");
            Ok(())
        }
        async fn stop(&self) -> io::Result<()> {
            panic!("stop failed")
        }
    }
    for fail_start in [false, true] {
        let cleaned = Arc::new(AtomicBool::new(false));
        let world = builder()
            .mount(Barrier::default())?
            .lifecycle(Early(cleaned.clone()))
            .lifecycle(Panics(fail_start))
            .build(1, Duration::from_secs(1))?;
        if fail_start {
            assert!(world.start().await.is_err());
        } else {
            world.start().await?;
            assert!(world.stop().await.is_err());
        }
        assert!(cleaned.load(Ordering::Relaxed));
        assert!(!world.is_running());
        world.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn rejected_connection_never_notifies_unstarted_hooks_or_strands_a_seat() -> io::Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    struct RejectOnce(AtomicBool);
    impl Lifecycle for RejectOnce {
        fn connected(&self, _: PlayerInfo) {
            assert!(!self.0.swap(false, Ordering::Relaxed), "setup failed")
        }
    }
    struct Observer(Arc<AtomicUsize>);
    impl Lifecycle for Observer {
        fn disconnected(&self, _: PlayerInfo) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let world = builder()
        .mount(Barrier::default())?
        .lifecycle(RejectOnce(AtomicBool::new(true)))
        .lifecycle(Observer(count.clone()))
        .build(1, Duration::from_secs(30))?;
    world.start().await?;
    assert!(world.local_client(&[1]).await.is_err());
    assert_eq!(world.stats().online, 0);
    assert_eq!(count.load(Ordering::Relaxed), 0);
    world.local_client(&[1]).await?.logout().await?;
    assert_eq!(count.load(Ordering::Relaxed), 1);
    world.stop().await
}
