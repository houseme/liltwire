use liltwire_game::{Game, Room, RoomConfig};
use std::{io::ErrorKind, sync::Arc, time::Duration};
use tokio::{
    sync::mpsc::error::TrySendError,
    time::{Instant, advance, timeout},
};

#[derive(Default)]
struct Recorder {
    commands: Vec<u8>,
    boundaries: Vec<usize>,
}

impl Game for Recorder {
    type Command = u8;
    type Snapshot = Vec<u8>;

    fn apply(&mut self, command: u8) {
        self.commands.push(command);
    }

    fn tick(&mut self, tick: u64) {
        assert_eq!(tick, self.boundaries.len() as u64 + 1);
        self.boundaries.push(self.commands.len());
    }

    fn snapshot(&self) -> Vec<u8> {
        self.commands.clone()
    }
}

const LIMITS: RoomConfig = RoomConfig {
    tick_period: Duration::from_millis(50),
    command_capacity: 3,
    max_commands_per_tick: 2,
};

#[tokio::test(start_paused = true)]
async fn fifo_and_backpressure_across_ticks() {
    let start = Instant::now();
    let (room, task) = Room::spawn(Recorder::default(), LIMITS).unwrap();
    let mut view = room.subscribe();
    assert_eq!(view.latest().tick, 0);
    for i in 1..=3 {
        room.try_send(i).unwrap();
    }
    assert_eq!(room.try_send(4), Err(TrySendError::Full(4)));
    assert!(
        timeout(Duration::from_millis(20), view.changed())
            .await
            .is_err()
    );
    let first = view.changed().await.unwrap();
    assert!(start.elapsed() >= LIMITS.tick_period);
    assert_eq!(first.tick, 1);
    assert_eq!(first.state, [1, 2]);
    room.try_send(4).unwrap();
    assert_eq!(view.changed().await.unwrap().state, [1, 2, 3, 4]);
    assert_eq!(view.changed().await.unwrap().tick, 3);
    room.shutdown();
    assert_eq!(task.await.unwrap().boundaries, [2, 4, 4]);
    assert!(view.changed().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn stalled_subscriber_skips_old_snapshots_and_never_blocks_ticks() {
    let (room, task) = Room::spawn(Recorder::default(), LIMITS).unwrap();
    let mut fast = room.subscribe();
    let mut slow = room.subscribe();
    let held = slow.latest();
    let mut newest = fast.latest();
    for i in 1..=10 {
        room.try_send(i).unwrap();
        newest = fast.changed().await.unwrap();
    }
    assert!(held.state.is_empty());
    assert_eq!(newest.tick, 10);
    assert!(Arc::ptr_eq(&newest, &slow.changed().await.unwrap()));
    let mut late = room.subscribe();
    assert_eq!(late.changed().await.unwrap().tick, 11);
    drop(room);
    assert_eq!(task.await.unwrap().boundaries.len(), 11);
    assert!(late.changed().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn shutdown_drains_accepted_inputs_and_closes_all_handles() {
    let start = Instant::now();
    let (room, task) = Room::spawn(Recorder::default(), LIMITS).unwrap();
    let other = room.clone();
    let mut view = room.subscribe();
    room.try_send(1).unwrap();
    other.try_send(2).unwrap();
    room.try_send(3).unwrap();
    room.shutdown();
    other.shutdown();
    assert_eq!(other.try_send(4), Err(TrySendError::Closed(4)));
    let game = task.await.unwrap();
    assert!(start.elapsed().is_zero());
    assert_eq!(game.commands, [1, 2, 3]);
    assert_eq!(game.boundaries, [2, 3]);
    let last = view.changed().await.unwrap();
    assert_eq!(last.tick, 2);
    assert_eq!(last.state, game.commands);
    assert!(view.changed().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn delayed_owner_skips_wall_clock_backlog() {
    let (room, task) = Room::spawn(Recorder::default(), LIMITS).unwrap();
    let mut view = room.subscribe();
    tokio::task::yield_now().await;
    advance(LIMITS.tick_period * 10).await;
    assert_eq!(view.changed().await.unwrap().tick, 1);
    assert!(
        timeout(Duration::from_millis(10), view.changed())
            .await
            .is_err()
    );
    drop(room);
    assert_eq!(task.await.unwrap().boundaries, [0]);
}

#[tokio::test]
async fn invalid_limits_fail_before_spawning() {
    for config in [
        RoomConfig {
            tick_period: Duration::ZERO,
            ..LIMITS
        },
        RoomConfig {
            tick_period: Duration::MAX,
            ..LIMITS
        },
        RoomConfig {
            command_capacity: 0,
            ..LIMITS
        },
        RoomConfig {
            command_capacity: usize::MAX,
            ..LIMITS
        },
        RoomConfig {
            max_commands_per_tick: 0,
            ..LIMITS
        },
    ] {
        let Some(error) = Room::spawn(Recorder::default(), config).err() else {
            panic!("unexpected success for {config:?}");
        };
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }
}
