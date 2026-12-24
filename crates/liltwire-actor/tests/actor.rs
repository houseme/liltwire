use liltwire_actor::{
    Actor, ActorConfig, ActorError, Fault, RestartPolicy, Status, prepare, spawn,
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{sync::oneshot, time::timeout};

const SECOND: Duration = Duration::from_secs(1);

enum Command {
    Add(usize),
    Hold(oneshot::Sender<()>, oneshot::Receiver<()>),
    Fail,
    Panic,
}

struct Counter(usize);
impl Actor for Counter {
    type Message = Command;
    type Reply = usize;

    async fn handle(&mut self, message: Command) -> io::Result<usize> {
        match message {
            Command::Add(n) => self.0 += n,
            Command::Hold(started, release) => {
                started.send(()).unwrap();
                let _ = release.await;
                self.0 += 1;
            }
            Command::Fail => return Err(io::Error::other("lost owner")),
            Command::Panic => panic!("injected failure"),
        }
        Ok(self.0)
    }
}

fn config(capacity: usize) -> ActorConfig {
    ActorConfig {
        capacity,
        handler_timeout: 4 * SECOND,
        ..Default::default()
    }
}

#[tokio::test]
async fn bounded_fifo_closes_all_clones_before_draining() -> io::Result<()> {
    let (actor, mut owner) = prepare(config(2), || Ok(Counter(0)))?;
    assert_eq!(actor.tell(Command::Add(100)), Err(ActorError::Unavailable));
    owner.start()?;
    assert!(owner.start().is_err());
    let peer = actor.clone();
    actor.tell(Command::Add(3)).unwrap();
    let query = peer.ask(Command::Add(1), SECOND);
    tokio::pin!(query);
    assert!(futures_util::poll!(&mut query).is_pending());
    assert_eq!(actor.tell(Command::Add(100)), Err(ActorError::Full));
    assert_eq!(
        actor.ask(Command::Add(100), SECOND).await,
        Err(ActorError::Full)
    );
    let monitor = actor.monitor();
    assert_eq!(monitor.stats().queued, 2);
    owner.shutdown();
    assert_eq!(peer.tell(Command::Add(100)), Err(ActorError::Closed));
    assert_eq!(query.await, Ok(4));
    assert_eq!(owner.join().await, Status::Stopped);
    assert_eq!(monitor.terminated().await, Status::Stopped);
    let stats = monitor.stats();
    assert_eq!((stats.queued, stats.completed, stats.full), (0, 2, 2));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn expired_and_cancelled_asks_skip_pending_work_but_started_work_finishes() -> io::Result<()>
{
    let (actor, mut owner) = spawn(config(3), || Ok(Counter(0)))?;
    let (started, running) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let call = actor.ask(Command::Hold(started, wait), SECOND);
    let quick = actor.ask(Command::Add(100), SECOND);
    let cancelled = actor.ask(Command::Add(50), 3 * SECOND);
    let (a, b, c) = tokio::join!(biased; call, quick, timeout(SECOND / 2, cancelled));
    running.await.unwrap();
    assert_eq!(a, Err(ActorError::Timeout));
    assert_eq!(b, Err(ActorError::Timeout));
    assert!(c.is_err());
    assert!(actor.monitor().stats().in_flight);
    assert_eq!(actor.monitor().stats().ask_timeouts, 2);
    release.send(()).unwrap();
    assert_eq!(actor.ask(Command::Add(0), SECOND).await, Ok(1));
    assert_eq!(actor.monitor().stats().discarded, 2);
    drop(actor);
    assert_eq!(owner.join().await, Status::Stopped);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn restart_fences_the_broken_generation_and_has_a_lifetime_budget() -> io::Result<()> {
    let mut cfg = config(4);
    cfg.restart = Some(RestartPolicy {
        max_restarts: 1,
        backoff: SECOND,
    });
    let (actor, mut owner) = spawn(cfg, || Ok(Counter(5)))?;
    let monitor = actor.monitor();
    actor.tell(Command::Add(9)).unwrap();
    actor.tell(Command::Panic).unwrap();
    assert_eq!(
        actor.ask(Command::Add(50), 2 * SECOND).await,
        Err(ActorError::Failed)
    );
    assert_eq!(monitor.status(), Status::Restarting);
    assert_eq!(actor.tell(Command::Add(100)), Err(ActorError::Unavailable));
    tokio::time::sleep(2 * SECOND).await;
    assert_eq!(actor.ask(Command::Add(1), SECOND).await, Ok(6));
    assert_eq!(
        actor.ask(Command::Fail, SECOND).await,
        Err(ActorError::Failed)
    );
    assert_eq!(monitor.terminated().await, Status::Failed(Fault::Handler));
    assert_eq!(owner.join().await, Status::Failed(Fault::Handler));
    let stats = monitor.stats();
    assert_eq!((stats.restarts, stats.failures, stats.discarded), (1, 2, 1));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_stuck_handler_fails_closed_and_wakes_waiters() -> io::Result<()> {
    let (actor, mut owner) = spawn(config(2), || Ok(Counter(0)))?;
    let (started, running) = oneshot::channel();
    let (_keep, wait) = oneshot::channel();
    actor.tell(Command::Hold(started, wait)).unwrap();
    running.await.unwrap();
    assert_eq!(
        actor.ask(Command::Add(2), 6 * SECOND).await,
        Err(ActorError::Failed)
    );
    assert_eq!(owner.join().await, Status::Failed(Fault::Timeout));
    assert!(!actor.monitor().stats().in_flight);
    assert_eq!(actor.monitor().stats().handler_timeouts, 1);
    assert_eq!(actor.monitor().stats().queued, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shutdown_interrupts_backoff_and_never_recreates_state() -> io::Result<()> {
    let starts = Arc::new(AtomicUsize::new(0));
    let count = starts.clone();
    let mut cfg = config(1);
    cfg.restart = Some(RestartPolicy {
        max_restarts: 10,
        backoff: 60 * SECOND,
    });
    let (actor, mut owner) = spawn(cfg, move || {
        count.fetch_add(1, Relaxed);
        Ok(Counter(0))
    })?;
    assert_eq!(
        actor.ask(Command::Fail, SECOND).await,
        Err(ActorError::Failed)
    );
    assert_eq!(actor.monitor().status(), Status::Restarting);
    owner.shutdown();
    assert_eq!(
        timeout(SECOND, owner.join()).await?,
        Status::Failed(Fault::Handler)
    );
    assert_eq!(starts.load(Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn invalid_limits_never_launch_and_bad_deadlines_never_enqueue() -> io::Result<()> {
    for bad in [
        config(0),
        config(usize::MAX),
        ActorConfig {
            handler_timeout: Duration::ZERO,
            ..config(1)
        },
        ActorConfig {
            handler_timeout: Duration::MAX,
            ..config(1)
        },
        ActorConfig {
            restart: Some(RestartPolicy {
                max_restarts: 0,
                backoff: SECOND,
            }),
            ..config(1)
        },
        ActorConfig {
            restart: Some(RestartPolicy {
                max_restarts: 1,
                backoff: Duration::ZERO,
            }),
            ..config(1)
        },
    ] {
        assert!(
            matches!(prepare(bad, || Ok(Counter(0))), Err(e) if e.kind() == io::ErrorKind::InvalidInput)
        );
    }
    let (actor, mut owner) = spawn(config(1), || Ok(Counter(0)))?;
    for bad in [Duration::ZERO, Duration::MAX] {
        assert_eq!(
            actor.ask(Command::Add(1), bad).await,
            Err(ActorError::InvalidTimeout)
        );
    }
    assert_eq!(actor.ask(Command::Add(1), SECOND).await, Ok(1));
    owner.shutdown();
    assert_eq!(owner.join().await, Status::Stopped);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn failed_factories_are_terminal_at_start_and_budgeted_on_restart() -> io::Result<()> {
    let mut cfg = config(1);
    cfg.restart = Some(RestartPolicy {
        max_restarts: 2,
        backoff: SECOND,
    });
    let (actor, mut owner) = prepare::<Counter>(cfg, || panic!("init"))?;
    assert!(owner.start().is_err());
    assert_eq!(
        actor.monitor().terminated().await,
        Status::Failed(Fault::Panic)
    );
    assert_eq!(actor.tell(Command::Fail), Err(ActorError::Closed));

    let mut starts = 0;
    let (actor, mut owner) = spawn(cfg, move || {
        starts += 1;
        match starts {
            1 => Ok(Counter(0)),
            2 => panic!("recovery failed"),
            _ => Err(io::Error::other("unavailable")),
        }
    })?;
    actor.tell(Command::Fail).unwrap();
    assert_eq!(
        timeout(3 * SECOND, owner.join()).await?,
        Status::Failed(Fault::Init)
    );
    let stats = actor.monitor().stats();
    assert_eq!((stats.failures, stats.restarts), (3, 2));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn owner_loss_and_cancelled_join_do_not_orphan_a_task() -> io::Result<()> {
    let (actor, owner) = prepare(config(1), || Ok(Counter(0)))?;
    drop(owner);
    assert_eq!(actor.monitor().terminated().await, Status::Stopped);

    let (actor, owner) = spawn(config(1), || Ok(Counter(0)))?;
    actor.tell(Command::Add(1)).unwrap();
    drop(owner);
    assert_eq!(
        actor.monitor().terminated().await,
        Status::Failed(Fault::Aborted)
    );
    assert_eq!(actor.monitor().stats().discarded, 1);

    let (actor, mut owner) = spawn(config(2), || Ok(Counter(0)))?;
    let (started, running) = oneshot::channel();
    let (_keep, wait) = oneshot::channel();
    actor.tell(Command::Hold(started, wait)).unwrap();
    running.await.unwrap();
    let pending = actor.ask(Command::Add(3), 2 * SECOND);
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    owner.shutdown();
    assert!(timeout(SECOND, owner.join()).await.is_err());
    owner.abort();
    assert_eq!(owner.join().await, Status::Failed(Fault::Aborted));
    assert_eq!(pending.await, Err(ActorError::Failed));
    assert_eq!(actor.monitor().stats().discarded, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_close_drains_exactly_the_accepted_messages() -> io::Result<()> {
    let (actor, mut owner) = spawn(config(32), || Ok(Counter(0)))?;
    let gate = Arc::new(tokio::sync::Barrier::new(9));
    let mut senders = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let producer = actor.clone();
        let gate = gate.clone();
        senders.spawn(async move {
            let mut accepted = 0;
            for step in 0..2000 {
                if step == 500 {
                    gate.wait().await;
                }
                match producer.tell(Command::Add(1)) {
                    Ok(()) => accepted += 1,
                    Err(ActorError::Full) => tokio::task::yield_now().await,
                    Err(ActorError::Closed) => break,
                    other => panic!("{other:?}"),
                }
            }
            accepted
        });
    }
    gate.wait().await;
    owner.shutdown();
    let mut accepted = 0;
    while let Some(count) = senders.join_next().await {
        accepted += count?;
    }
    assert_eq!(timeout(4 * SECOND, owner.join()).await?, Status::Stopped);
    let stats = actor.monitor().stats();
    assert!(accepted > 0);
    assert_eq!(
        (stats.completed, stats.queued, stats.discarded),
        (accepted, 0, 0)
    );
    Ok(())
}
