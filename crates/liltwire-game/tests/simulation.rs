use liltwire_game::{Game, Recorded, Room, RoomConfig};
use std::{future::ready, io::ErrorKind, time::Duration};
use tokio::sync::mpsc::error::TrySendError;

const CONFIG: RoomConfig = RoomConfig {
    tick_period: Duration::from_millis(20),
    command_capacity: 4,
    max_commands_per_tick: 2,
};

/// Both players' scores belong to one simulation. Decimal concatenation makes
/// reordering observable, and the tick is part of the authoritative snapshot.
#[derive(Debug, Clone, Default, PartialEq)]
struct Match {
    scores: [u64; 2],
    last_tick: u64,
}

impl Game for Match {
    type Command = (usize, u64);
    type Snapshot = Self;

    fn apply(&mut self, (player, points): Self::Command) {
        self.scores[player] = self.scores[player] * 10 + points;
    }

    fn tick(&mut self, tick: u64) {
        assert_eq!(self.last_tick + 1, tick);
        self.last_tick = tick;
    }

    fn snapshot(&self) -> Self {
        self.clone()
    }
}

#[tokio::test(start_paused = true)]
async fn cancelled_freeze_can_be_joined_once_and_aborted_transfer_restarts_all_members() {
    let (room, mut owner) = Room::spawn(Match::default(), CONFIG).unwrap();
    let old = room.clone();
    let mut cursor = old.subscribe();
    room.try_send((0, 9)).unwrap();
    old.try_send((1, 1)).unwrap();
    old.try_send((1, 2)).unwrap();
    tokio::select! {
        biased;
        _ = room.freeze(&mut owner) => panic!("owner has not been polled"),
        _ = ready(()) => {}
    }
    assert_eq!(old.try_send((0, 7)), Err(TrySendError::Closed((0, 7))));
    let frozen = old.freeze(&mut owner).await.unwrap();
    assert_eq!(frozen.tick(), 2);
    assert_eq!(frozen.game().scores, [9, 12]);
    assert_eq!(cursor.latest().state, *frozen.game());
    assert!(cursor.changed().await.is_none());
    old.shutdown();
    assert_eq!(
        room.freeze(&mut owner).await.err().unwrap().kind(),
        ErrorKind::AlreadyExists
    );

    let (restarted, mut owner) = frozen.resume().unwrap();
    assert!(old.try_send((1, 0)).is_err());
    assert_eq!(restarted.subscribe().latest().tick, 2);
    restarted.try_send((0, 8)).unwrap();
    let (tick, transferred) = restarted.freeze(&mut owner).await.unwrap().into_parts();
    assert_eq!((tick, transferred.scores), (3, [98, 12]));
    let (target, task) = Room::spawn_at(transferred, tick, CONFIG).unwrap();
    assert!(restarted.try_send((0, 5)).is_err());
    target.try_send((1, 5)).unwrap();
    let step = target.subscribe().changed().await.unwrap();
    assert_eq!((step.tick, step.state.scores), (4, [98, 125]));
    target.shutdown();
    assert_eq!(task.await.unwrap(), step.state);
}

#[tokio::test(start_paused = true)]
async fn wrong_owner_cannot_stop_source_and_lost_owner_cannot_return_state() {
    let (room, mut owner) = Room::spawn(Match::default(), CONFIG).unwrap();
    let (second, mut other) = Room::spawn(Match::default(), CONFIG).unwrap();
    assert_eq!(
        room.freeze(&mut other).await.err().unwrap().kind(),
        ErrorKind::InvalidInput
    );
    room.try_send((0, 3)).unwrap();
    second.try_send((0, 4)).unwrap();
    assert_eq!(room.freeze(&mut owner).await.unwrap().game().scores, [3, 0]);
    other.abort();
    assert!(second.freeze(&mut other).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn replay_checks_every_tick_including_empty_and_shutdown_steps() {
    assert!(Recorded::new(Match::default(), 0, 0).is_err());
    let game = Recorded::new(Match::default(), 0, 4).unwrap();
    let (room, mut owner) = Room::spawn(game, CONFIG).unwrap();
    let mut cursor = room.subscribe();
    assert_eq!(cursor.changed().await.unwrap().tick, 1);
    for command in [(1, 9), (1, 2), (0, 3)] {
        room.try_send(command).unwrap();
    }
    let frozen = room.freeze(&mut owner).await.unwrap();
    let (game, mut log) = frozen.into_parts().1.into_parts();
    assert_eq!(log.ticks.len(), 3);
    assert!(log.ticks[0].commands.is_empty());
    assert_eq!(log.ticks[1].commands, [(1, 9), (1, 2)]);
    assert_eq!(game, log.replay(Match::default(), 0).unwrap());
    log.ticks[1].commands.reverse();
    assert_eq!(
        log.replay(Match::default(), 0).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    log.ticks[1].commands.reverse();
    log.ticks[1].state.scores[0] = 1;
    assert!(log.replay(Match::default(), 0).is_err());
    log.ticks[1].state.scores[0] = 0;
    log.ticks[1].tick += 1;
    assert!(log.replay(Match::default(), 0).is_err());
}

#[tokio::test(start_paused = true)]
async fn rolling_recording_requires_exact_checkpoint() {
    let initial = Match {
        last_tick: 15,
        ..Default::default()
    };
    let game = Recorded::new(initial.clone(), 15, 2).unwrap();
    let (room, owner) = Room::spawn_at(game, 15, CONFIG).unwrap();
    let mut cursor = room.subscribe();
    for points in 1..=4 {
        room.try_send((0, points)).unwrap();
        cursor.changed().await.unwrap();
    }
    room.shutdown();
    let (game, log) = owner.await.unwrap().into_parts();
    assert_eq!(log.ticks.len(), 2);
    assert_eq!(log.base.tick, 17);
    assert_eq!(log.base.state.scores, [12, 0]);
    assert_eq!(log.ticks[0].tick, 18);
    assert!(log.replay(initial.clone(), 15).is_err());
    assert!(log.replay(initial, 17).is_err());
    assert_eq!(game, log.replay(log.base.state.clone(), 17).unwrap());
}

#[tokio::test(start_paused = true)]
async fn never_wrap_a_restored_tick_or_lose_queued_commands() {
    assert!(Room::spawn_at(Match::default(), u64::MAX, CONFIG).is_err());
    let start = u64::MAX - CONFIG.command_capacity as u64 - 1;
    let game = Match {
        last_tick: start,
        ..Default::default()
    };
    let (room, owner) = Room::spawn_at(game, start, CONFIG).unwrap();
    for points in 1..=4 {
        room.try_send((0, points)).unwrap();
    }
    let game = owner.await.unwrap();
    assert_eq!(game.last_tick, start + 2);
    assert_eq!(game.scores, [1234, 0]);
    assert!(room.try_send((1, 1)).is_err());
}

#[tokio::test(start_paused = true)]
async fn concurrent_producers_only_apply_accepted_inputs_once_during_seal() {
    struct Counter(usize);

    impl Game for Counter {
        type Command = ();
        type Snapshot = usize;

        fn apply(&mut self, (): ()) {
            self.0 += 1;
        }

        fn tick(&mut self, _: u64) {}

        fn snapshot(&self) -> usize {
            self.0
        }
    }

    let config = RoomConfig {
        command_capacity: 512,
        max_commands_per_tick: 7,
        ..CONFIG
    };
    let (room, mut owner) = Room::spawn(Counter(0), config).unwrap();
    let ready = std::sync::Barrier::new(5);
    let accepted: usize = std::thread::scope(|scope| {
        let producers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    room.try_send(()).unwrap();
                    ready.wait();
                    let mut count = 1;
                    while room.try_send(()).is_ok() {
                        count += 1
                    }
                    count
                })
            })
            .collect();
        ready.wait();
        room.shutdown();
        producers.into_iter().map(|task| task.join().unwrap()).sum()
    });
    let frozen = room.freeze(&mut owner).await.unwrap();
    assert_eq!(frozen.game().0, accepted);
    assert_eq!(
        frozen.tick(),
        accepted.div_ceil(config.max_commands_per_tick) as u64
    );
}
