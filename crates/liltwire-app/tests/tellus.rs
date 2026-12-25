#![cfg(feature = "tellus")]

use liltwire_app::{
    actor::{Fault, Status},
    prelude::*,
    tellus::{
        Actor, ActorConfig, ActorContext, ActorRef, Control, Host, HostConfig, HostEnvelope,
        Hosted, Incoming, MailboxCapacity, ReplyTo, Unstashed, Untimed,
    },
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(2);

struct Child(Arc<AtomicBool>);

impl Drop for Child {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

impl Actor for Child {
    type Message = Hosted<ReplyTo<u64>>;
    type State = u64;
    type Timers = Untimed;
    type Stash = Unstashed;
    type Error = io::Error;

    fn init(&self, _: &ActorContext<Self::Message>) -> io::Result<u64> {
        Ok(0)
    }

    fn receive(
        &self,
        _: &ActorContext<Self::Message>,
        incoming: Incoming<Self::Message>,
        state: u64,
    ) -> io::Result<Control<u64>> {
        match incoming {
            Incoming::Message(Hosted::Passivate) => return Ok(Control::Stop),
            Incoming::Message(Hosted::Message(r)) => r.reply(state + 1),
            Incoming::Terminated(_) => {}
        }
        Ok(Control::Continue(state + 1))
    }
}

struct Team {
    child_gone: Arc<AtomicBool>,
    fail_init: bool,
}

impl Actor for Team {
    type Message = (bool, ReplyTo<u64>);
    type State = ActorRef<Hosted<ReplyTo<u64>>>;
    type Timers = Untimed;
    type Stash = Unstashed;
    type Error = io::Error;

    fn init(&self, ctx: &ActorContext<Self::Message>) -> io::Result<Self::State> {
        let child = ctx.spawn_with_config(
            Child(self.child_gone.clone()),
            ActorConfig::default()
                .with_mailbox_capacity(MailboxCapacity::Bounded(4.try_into().unwrap())),
        );
        ctx.watch(&child);
        if self.fail_init {
            return Err(io::Error::other("startup failed"));
        }
        Ok(child)
    }

    fn receive(
        &self,
        _: &ActorContext<Self::Message>,
        incoming: Incoming<Self::Message>,
        child: Self::State,
    ) -> io::Result<Control<Self::State>> {
        match incoming {
            Incoming::Message((false, reply)) => child.tell(Hosted::Message(reply)),
            _ => return Err(io::Error::other("team unavailable")),
        }
        Ok(Control::Continue(child))
    }
}

#[tokio::test(start_paused = true)]
async fn keyed_children_passivate_and_reopen_without_leaking_state() -> io::Result<()> {
    let gone = Arc::new(AtomicBool::new(false));
    let dropped = gone.clone();
    let config = HostConfig::default().with_idle_timeout(WAIT).unwrap();
    let host = Host::new(config, move |_: &u64, ctx| {
        ctx.spawn_with_config(
            Child(dropped.clone()),
            ActorConfig::default()
                .with_mailbox_capacity(MailboxCapacity::Bounded(4.try_into().unwrap())),
        )
    });
    let (service, mut owner) = liltwire_app::actor::prepare_tellus(host, 8)?;
    owner.start_ready().await?;
    let visit = |key| service.ask(WAIT, move |message| HostEnvelope { key, message });
    assert_eq!(visit(1).await, Ok(1));
    assert_eq!(visit(1).await, Ok(2));
    assert_eq!(visit(2).await, Ok(1));
    // Virtual time covers both the idle period and the next host check.
    tokio::time::sleep(3 * WAIT).await;
    assert!(gone.load(SeqCst));
    assert_eq!(visit(1).await, Ok(1));
    owner.shutdown();
    assert_eq!(owner.join().await, Status::Stopped);
    Ok(())
}

struct Count;
impl Route for Count {
    const ID: u16 = 71;
    const NAME: &'static str = "team.count";
    type Request = bool;
    type Response = u64;
}

impl Module for Team {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        let team = routes.tellus("team", 8, self)?;
        routes.register::<Count, _, _>(move |_, fail| {
            let team = team.clone();
            async move { Ok(team.ask(WAIT, |r| (fail, r)).await?) }
        })
    }
}

fn fixture(fail_init: bool) -> io::Result<(World, Arc<AtomicBool>)> {
    let child_gone = Arc::new(AtomicBool::new(false));
    let world = World::builder(1, |_| {
        Ok(VerifiedPlayer {
            player: 7,
            last_sequence: 0,
        })
    })
    .mount(Team {
        child_gone: child_gone.clone(),
        fail_init,
    })?
    .build(1, WAIT)?;
    Ok((world, child_gone))
}

#[tokio::test]
async fn world_starts_native_tree_and_waits_for_children_on_shutdown() -> io::Result<()> {
    let (world, gone) = fixture(false)?;
    let monitor = world.actor("team").unwrap();
    assert_eq!(monitor.status(), Status::Pending);
    assert!(!world.is_ready());
    world.start().await?;
    assert!(world.is_ready());
    let mut client = world.local_client(b"fixture").await?;
    assert_eq!(client.call::<Count>(false).await?, 1);
    assert_eq!(client.call::<Count>(false).await?, 2);
    client.logout().await?;
    assert!(!gone.load(SeqCst));
    timeout(WAIT, world.stop()).await??;
    assert!(gone.load(SeqCst));
    assert_eq!(monitor.status(), Status::Stopped);
    assert_eq!(monitor.stats().completed, 2);
    Ok(())
}

#[tokio::test]
async fn root_init_failure_never_opens_admission_and_reaps_its_child() -> io::Result<()> {
    let (world, gone) = fixture(true)?;
    assert!(timeout(WAIT, world.start()).await?.is_err());
    assert!(!world.is_running());
    assert!(gone.load(SeqCst));
    assert_eq!(
        world.actor("team").unwrap().status(),
        Status::Failed(Fault::Init)
    );
    assert!(world.local_client(b"fixture").await.is_err());
    world.stop().await
}

#[tokio::test]
async fn interrupted_start_cannot_publish_a_late_root() -> io::Result<()> {
    let (world, gone) = fixture(false)?;
    {
        let start = world.start();
        tokio::pin!(start);
        assert!(futures_util::poll!(&mut start).is_pending());
    }
    world.stop().await?;
    assert!(!world.is_ready());
    assert_eq!(world.actor("team").unwrap().status(), Status::Stopped);
    assert!(!gone.load(SeqCst), "cancelled startup spawned a child");
    Ok(())
}

#[tokio::test]
async fn fatal_native_error_retires_the_world() -> io::Result<()> {
    let (world, gone) = fixture(false)?;
    world.start().await?;
    let mut client = world.local_client(b"fixture").await?;
    assert!(client.call::<Count>(true).await.is_err());
    let error = timeout(WAIT, world.actor_exit()).await?;
    assert!(error.to_string().contains("team"));
    assert!(gone.load(SeqCst));
    assert_eq!(
        world.actor("team").unwrap().status(),
        Status::Failed(Fault::Handler)
    );
    assert!(!world.is_ready());
    client.logout().await?;
    assert!(world.stop().await.is_err());
    Ok(())
}

#[tokio::test]
async fn native_actor_reports_only_measured_counters_and_fatal_exit_stops_server() -> io::Result<()>
{
    use liltwire_app::network::{Tcp, TcpConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (world, gone) = fixture(false)?;
    let bind = "127.0.0.1:0".parse().unwrap();
    let server = Server::monolith(
        &AppConfig {
            listen: bind,
            world: bind,
            gateway_admin: bind,
            world_admin: bind,
            capacity: 5,
        },
        world.clone(),
    )
    .await?;
    let addr = server.local_addr()?;
    let admin = server.admin_addr()?;
    let task = tokio::spawn(server.run_until(std::future::pending()));
    timeout(WAIT, async {
        let mut client =
            Client::login(Tcp::connect(addr, TcpConfig::plain()).await?, b"fixture").await?;
        assert_eq!(client.call::<Count>(false).await?, 1);
        let mut stream = tokio::net::TcpStream::connect(admin).await?;
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await?;
        let mut text = String::new();
        stream.read_to_string(&mut text).await?;
        assert!(text.contains("liltwire_actor_ready{actor=\"team\"} 1\n"));
        assert!(text.contains("liltwire_actor_completed_total{actor=\"team\"} 1\n"));
        assert!(!text.contains("liltwire_actor_queued{actor=\"team\"}"));
        assert!(client.call::<Count>(true).await.is_err());
        let error = task.await?.unwrap_err();
        assert!(error.to_string().contains("team"));
        assert!(gone.load(SeqCst));
        assert!(!world.is_running());
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn later_start_failure_rolls_back_a_live_native_tree() -> io::Result<()> {
    struct Broken;
    impl Lifecycle for Broken {
        async fn start(&self) -> io::Result<()> {
            Err(io::Error::other("unavailable"))
        }
    }
    let gone = Arc::new(AtomicBool::new(false));
    let world = World::builder(1, |_| unreachable!())
        .mount(Team {
            child_gone: gone.clone(),
            fail_init: false,
        })?
        .lifecycle(Broken)
        .build(1, WAIT)?;
    assert!(world.start().await.is_err());
    assert!(!world.is_ready());
    assert_eq!(world.actor("team").unwrap().status(), Status::Stopped);
    assert!(gone.load(SeqCst));
    Ok(())
}
