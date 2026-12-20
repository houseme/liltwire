use liltwire_profile::Store;
use liltwire_scheduler::{offline::*, *};
use std::{
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

fn unix(time: &str) -> i64 {
    time.parse::<jiff::Timestamp>().unwrap().as_second()
}
#[test]
fn next_window_boundaries() -> io::Result<()> {
    for (expr, zone, start, next) in [
        (
            "0 0 * * *",
            "UTC",
            "2024-01-01T00:00:00Z",
            "2024-01-02T00:00:00Z",
        ),
        (
            "0 0 * * 1",
            "UTC",
            "2024-01-01T00:00:00Z",
            "2024-01-08T00:00:00Z",
        ),
        (
            "0 0 29 2 *",
            "UTC",
            "2024-03-01T00:00:00Z",
            "2028-02-29T00:00:00Z",
        ),
        (
            "*/15 8-11 * * 1,2",
            "UTC",
            "2024-01-01T08:03:00Z",
            "2024-01-01T08:15:00Z",
        ),
    ] {
        assert_eq!(
            Cron::parse(expr, zone)?.next_after(unix(start))?,
            unix(next)
        );
    }
    assert!(Cron::parse("*/0 * * * *", "UTC").is_err());
    assert!(Cron::parse("0 0 30 2 *", "UTC")?.next_after(0).is_err());
    Ok(())
}
#[cfg(unix)]
#[test]
fn dst_gap_and_overlap() -> io::Result<()> {
    let zone = "America/New_York";
    let spring = Cron::parse("30 2 * * *", zone)?;
    assert_eq!(
        spring.next_after(unix("2024-03-10T05:00:00Z"))?,
        unix("2024-03-11T06:30:00Z")
    );
    let fall = Cron::parse("30 1 * * *", zone)?;
    let first = fall.next_after(unix("2024-11-03T04:00:00Z"))?;
    assert_eq!(first, unix("2024-11-03T05:30:00Z"));
    assert_eq!(fall.next_after(first)?, unix("2024-11-04T06:30:00Z"));
    Ok(())
}

fn task() -> TaskDefinition {
    TaskDefinition {
        id: "a".into(),
        cron: "* * * * *".into(),
        timezone: "UTC".into(),
        rule_version: 1,
        enabled: true,
    }
}
struct Ready;
#[async_trait::async_trait]
impl Job for Ready {
    async fn prepare(&self, run: &TaskRun) -> io::Result<Vec<u8>> {
        Ok(vec![run.task.rule_version as u8])
    }
}
struct Slow;
#[async_trait::async_trait]
impl Job for Slow {
    async fn prepare(&self, _: &TaskRun) -> io::Result<Vec<u8>> {
        tokio::time::sleep(Duration::from_secs(1)).await;
        Ok(vec![9])
    }
}
fn engine(store: Store, clock: Arc<AtomicI64>, timeout: Duration) -> Engine {
    Engine::with_clock(
        store,
        Policy {
            lease_seconds: 6,
            timeout,
            max_attempts: 2,
            ..Default::default()
        },
        move || clock.load(Relaxed),
    )
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn competing_executors_reject_expired_writer() -> io::Result<()> {
    let clock = Arc::new(AtomicI64::new(60));
    let store = Store::memory();
    let a = engine(store.clone(), clock.clone(), Duration::from_secs(10));
    let b = engine(store, clock.clone(), Duration::from_secs(10));
    a.register_task(task()).await?;
    let first =
        tokio::spawn(async move { a.trigger("a", 60, &Slow, CancellationToken::new()).await });
    tokio::task::yield_now().await;
    assert_eq!(
        b.trigger("a", 60, &Ready, CancellationToken::new())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    clock.store(67, Relaxed);
    let result = b.trigger("a", 60, &Ready, CancellationToken::new()).await?;
    assert_eq!(result.epoch, 2);
    assert_eq!(
        first.await?.unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    assert_eq!(
        result,
        b.trigger("a", 60, &Slow, CancellationToken::new()).await?
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn timeout_backoff_and_pinned_rules() -> io::Result<()> {
    let clock = Arc::new(AtomicI64::new(60));
    let a = engine(Store::memory(), clock.clone(), Duration::from_millis(500));
    a.register_task(task()).await?;
    let stop = CancellationToken::new();
    assert_eq!(
        a.trigger("a", 60, &Slow, stop.clone()).await?.outcome,
        JobOutcome::Retry
    );
    a.register_task(TaskDefinition {
        rule_version: 2,
        ..task()
    })
    .await?;
    assert_eq!(
        a.trigger("a", 60, &Ready, stop.clone())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    clock.store(120, Relaxed);
    let done = a.trigger("a", 60, &Slow, stop.clone()).await?;
    assert_eq!(done.outcome, JobOutcome::Failed);
    assert_eq!(done.task.rule_version, 1);
    assert_eq!(a.failures(), 1);
    assert_eq!(
        a.trigger("a", 120, &Ready, stop).await?.outcome,
        JobOutcome::Succeeded(vec![2])
    );
    Ok(())
}

#[tokio::test]
async fn checkpoint_award_and_replay() -> io::Result<()> {
    use liltwire_economy::{Bank, Economy};
    use liltwire_game::storage::{CheckpointStore, RoomSnapshot, SnapshotStore};
    let dir = tempfile::tempdir()?;
    let store = SnapshotStore::open(dir.path(), 1024)?;
    let player = (1, 1, 7);
    let state = OfflineState {
        player,
        offline_since: 20,
        offline_until: 100,
        rule_version: 1,
    };
    store
        .save_checkpoint(RoomSnapshot {
            room_id: 1,
            epoch: 1,
            tick: 8,
            payload: postcard::to_allocvec(&state).unwrap(),
        })
        .await?;
    let a = Engine::with_clock(Store::memory(), Policy::default(), || 120)?;
    a.register_task(task()).await?;
    let job = OfflineJob {
        checkpoints: store,
        room: 1,
        owner_epoch: 1,
        player,
        currency: 4,
        per_second: 2,
        period_seconds: 60,
        rule_version: 1,
    };
    let b = Bank::memory();
    for w in [60, 120, 60, 120] {
        assert!(
            a.trigger("a", w, &job, CancellationToken::new())
                .await?
                .terminal()
        );
        a.settle_offline("a", w, &b).await?;
    }
    assert_eq!(b.balance(player, 4).await?, 160);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn driver_catches_up_and_stops_without_starting_future_windows() -> io::Result<()> {
    let a = Engine::with_clock(Store::memory(), Policy::default(), || 120)?;
    a.register_task(task()).await?;
    let stop = CancellationToken::new();
    tokio::try_join!(a.run_until("a", 0, &Ready, stop.clone()), async {
        tokio::task::yield_now().await;
        stop.cancel();
        Ok(())
    })?;
    let rows = a.list_runs("a", &[60, 120, 180]).await?;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(TaskRun::terminal));
    Ok(())
}

struct LongJob;

#[async_trait::async_trait]
impl Job for LongJob {
    async fn prepare(&self, _: &TaskRun) -> io::Result<Vec<u8>> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn renew_and_release_on_cancellation() -> io::Result<()> {
    let start = tokio::time::Instant::now();
    let a = Engine::with_clock(
        Store::memory(),
        Policy {
            lease_seconds: 6,
            ..Default::default()
        },
        move || 60 + start.elapsed().as_secs() as i64,
    )?;
    a.register_task(task()).await?;
    let stop = CancellationToken::new();
    let (run, ()) = tokio::try_join!(a.trigger("a", 60, &LongJob, stop.clone()), async {
        tokio::time::sleep(Duration::from_secs(7)).await;
        assert_eq!(
            a.trigger("a", 60, &Ready, CancellationToken::new())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
        stop.cancel();
        Ok(())
    })?;
    assert_eq!(run.outcome, JobOutcome::Cancelled);
    let resumed = a.trigger("a", 60, &Ready, CancellationToken::new()).await?;
    assert_eq!((resumed.attempt, resumed.epoch), (1, 2));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn catch_up_allows_shutdown_before_draining_a_large_backlog() -> io::Result<()> {
    let engine = Engine::with_clock(Store::memory(), Policy::default(), || 60_000)?;
    engine.register_task(task()).await?;
    let stop = CancellationToken::new();
    tokio::try_join!(
        biased;
        engine.run_until("a", 0, &Ready, stop.clone()),
        async {
            stop.cancel();
            Ok(())
        }
    )?;
    assert!(engine.list_runs("a", &[60_000]).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn disabled_schedule_preserves_completed_windows_and_refuses_new_ones() -> io::Result<()> {
    let engine = Engine::with_clock(Store::memory(), Policy::default(), || 120)?;
    engine.register_task(task()).await?;
    let completed = engine.trigger("a", 60, &Ready, Default::default()).await?;
    engine
        .register_task(TaskDefinition {
            enabled: false,
            rule_version: 2,
            ..task()
        })
        .await?;
    assert_eq!(
        engine.trigger("a", 60, &Ready, Default::default()).await?,
        completed
    );
    assert_eq!(
        engine
            .trigger("a", 120, &Ready, Default::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::PermissionDenied
    );
    assert!(engine.register_task(task()).await.is_err());
    assert_eq!(engine.list_runs("a", &[60, 120]).await?, vec![completed]);
    Ok(())
}
