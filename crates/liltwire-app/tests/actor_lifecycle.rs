use liltwire_app::{
    actor::{Actor, ActorConfig, ActorError, Fault, Status},
    prelude::*,
};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::{Notify, oneshot};

const SECOND: Duration = Duration::from_secs(1);

struct Submit;
impl Route for Submit {
    const ID: u16 = 48;
    const NAME: &'static str = "test.submit";
    type Request = ();
    type Response = ();
}

#[derive(Default, Clone)]
struct Worker {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Actor for Worker {
    type Message = Context;
    type Reply = ();

    async fn handle(&mut self, ctx: Context) -> io::Result<()> {
        assert!(ctx.is_current());
        self.entered.notify_one();
        self.release.notified().await;
        assert!(!ctx.is_current(), "logged-out writer still current");
        Ok(())
    }
}

impl Module for Worker {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        let worker = routes.actor(
            "work",
            ActorConfig {
                capacity: 1,
                handler_timeout: 20 * SECOND,
                ..Default::default()
            },
            move || Ok(self.clone()),
        )?;
        routes.register::<Submit, _, _>(move |ctx, ()| {
            std::future::ready(worker.tell(ctx).map_err(Into::into))
        })
    }
}

fn builder() -> liltwire_app::WorldBuilder {
    World::builder(1, |_| {
        Ok(VerifiedPlayer {
            player: 3,
            last_sequence: 0,
        })
    })
}

#[tokio::test(start_paused = true)]
async fn cancelled_stop_can_resume_and_reap_a_stuck_actor() -> io::Result<()> {
    let worker = Worker::default();
    let world = builder().mount(worker.clone())?.build(1, SECOND)?;
    world.start().await?;
    let mut client = world.local_client(b"test").await?;
    client.call::<Submit>(()).await?;
    worker.entered.notified().await;
    client.logout().await?;
    assert!(tokio::time::timeout(SECOND, world.stop()).await.is_err());
    let monitor = world.actor("work").unwrap();
    assert_eq!(monitor.status(), Status::Draining);
    assert_eq!(
        world.stop().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(monitor.status(), Status::Failed(Fault::Aborted));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn graceful_stop_waits_for_an_accepted_tell_after_logout() -> io::Result<()> {
    let worker = Worker::default();
    let world = builder().mount(worker.clone())?.build(1, SECOND)?;
    world.start().await?;
    let mut client = world.local_client(b"test").await?;
    client.call::<Submit>(()).await?;
    worker.entered.notified().await;
    assert_eq!(
        world.stop().await.unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    client.logout().await?;
    let stop = world.stop();
    tokio::pin!(stop);
    assert!(futures_util::poll!(&mut stop).is_pending());
    worker.release.notify_one();
    stop.await?;
    let actor = world.actor("work").unwrap();
    assert_eq!(actor.status(), Status::Stopped);
    assert_eq!(actor.stats().completed, 1);
    Ok(())
}

struct Broken(oneshot::Sender<liltwire_app::actor::ActorRef<Worker>>);
impl Module for Broken {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        let first = routes.actor("first", ActorConfig::default(), || Ok(Worker::default()))?;
        let _bad = routes.actor::<Worker>("bad", ActorConfig::default(), || {
            Err(io::Error::other("fixture"))
        })?;
        let last = routes.actor::<Worker>("last", ActorConfig::default(), || {
            panic!("should not be started")
        })?;
        assert!(self.0.send(last).is_ok());
        routes.register::<Submit, _, _>(move |ctx, ()| {
            std::future::ready(first.tell(ctx).map_err(Into::into))
        })
    }
}

#[tokio::test]
async fn startup_rollback_closes_started_failed_and_unstarted_addresses() -> io::Result<()> {
    let (tx, rx) = oneshot::channel();
    let world = builder().mount(Broken(tx))?.build(1, SECOND)?;
    let last = rx.await.unwrap();
    assert!(world.start().await.is_err());
    assert!(!world.is_ready());
    assert_eq!(world.actor("first").unwrap().status(), Status::Stopped);
    assert_eq!(
        world.actor("bad").unwrap().status(),
        Status::Failed(Fault::Init)
    );
    assert_eq!(last.monitor().status(), Status::Stopped);
    world.stop().await
}

#[tokio::test]
async fn stopped_before_start_closes_and_fails_invalid_or_duplicate_registrations() -> io::Result<()>
{
    let worker = Worker::default();
    let world = builder().mount(worker.clone())?.build(1, SECOND)?;
    world.stop().await?;
    assert_eq!(world.actor("work").unwrap().status(), Status::Stopped);
    let mut routes = Routes::default();
    for name in ["", "bad\"label", "x\ny"] {
        assert!(
            routes
                .actor(name, ActorConfig::default(), || Ok(Worker::default()))
                .is_err()
        );
    }
    worker.register(&mut routes)?;
    assert!(
        routes
            .actor("work", ActorConfig::default(), || Ok(Worker::default()))
            .is_err()
    );
    assert_eq!(Failure::from(ActorError::Full), Failure::Busy);
    assert_eq!(Failure::from(ActorError::Timeout), Failure::Timeout);
    Ok(())
}
