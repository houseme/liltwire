use liltwire_game::storage::{RoomSnapshot, SnapshotStore};
use std::{
    fs,
    io::ErrorKind,
    path::PathBuf,
    sync::{
        Barrier,
        atomic::{AtomicU64, Ordering},
    },
    thread,
};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "liltwire-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn open(&self) -> SnapshotStore {
        SnapshotStore::open(&self.0, 128).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn snapshot(epoch: u64, tick: u64) -> RoomSnapshot {
    RoomSnapshot {
        room_id: 7,
        epoch,
        tick,
        payload: vec![4, 5, 6, 7],
    }
}

#[test]
fn checkpoint_bytes_match_disk_and_require_exactly_one_bounded_room() {
    let dir = Fixture::new();
    let state = snapshot(4, 19);
    let bytes = state.encode().unwrap();
    dir.open().save(&state).unwrap();
    assert_eq!(fs::read(dir.0.join("7.room")).unwrap(), bytes);
    let limit = state.payload.len();
    assert_eq!(RoomSnapshot::decode(&bytes, 7, limit).unwrap(), state);
    assert_eq!(
        RoomSnapshot::decode(&bytes, 7, limit - 1)
            .unwrap_err()
            .kind(),
        ErrorKind::FileTooLarge
    );
    assert_eq!(
        RoomSnapshot::decode(&bytes, 8, limit).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    // A checkpoint store must not silently accept a concatenated second record.
    let joined = bytes.repeat(2);
    assert_eq!(
        RoomSnapshot::decode(&joined, 7, joined.len())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn restart_and_monotonic_ownership() {
    let d = Fixture::new();
    let s = d.open();
    assert_eq!(s.load(7).unwrap(), None);
    assert_eq!(fs::read_dir(&d.0).unwrap().count(), 0);
    let first = snapshot(1, 0);
    let latest = snapshot(2, 8);
    s.save(&first).unwrap();
    s.save(&snapshot(1, 8)).unwrap();
    s.save(&latest).unwrap();
    s.save(&latest).unwrap();
    let mut conflict = latest.clone();
    conflict.payload.clear();
    for stale in [snapshot(1, 100), snapshot(3, 7), snapshot(2, 7), conflict] {
        assert_eq!(s.save(&stale).unwrap_err().kind(), ErrorKind::InvalidInput);
    }
    drop(s);
    let recovered = d.open().restore(7).unwrap().unwrap();
    assert!(!recovered.used_previous);
    assert_eq!(recovered.snapshot, latest);
}

#[test]
fn torn_checkpoint_falls_back_without_permitting_stale_writes() {
    let d = Fixture::new();
    let s = d.open();
    s.save(&snapshot(1, 5)).unwrap();
    let previous = snapshot(1, 6);
    s.save(&previous).unwrap();
    let latest = snapshot(2, 7);
    s.save(&latest).unwrap();
    s.save(&latest).unwrap();
    let head = d.0.join("7.room");
    let original = fs::read(&head).unwrap();
    for offset in [0, 8, 16, 24, 32, 40, original.len() - 1] {
        let mut corrupted = original.clone();
        corrupted[offset] ^= 1;
        fs::write(&head, corrupted).unwrap();
        let recovered = s.restore(7).unwrap().unwrap();
        assert!(recovered.used_previous);
        assert_eq!(recovered.snapshot, previous);
        assert!(s.save(&snapshot(1, 10)).is_err());
    }
    fs::write(&head, b"partial header").unwrap();
    assert_eq!(s.load(7).unwrap().unwrap(), previous);
    fs::remove_file(head).unwrap();
    assert_eq!(s.load(7).unwrap().unwrap(), previous);
    assert_eq!(
        s.save(&snapshot(1, 8)).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    fs::write(d.0.join("7.previous"), b"bad").unwrap();
    assert!(s.load(7).is_err());
}

#[test]
fn staging_is_not_published_and_failed_rotation_preserves_head() {
    let d = Fixture::new();
    let s = d.open();
    let head = snapshot(1, 1);
    let next = snapshot(1, 2);
    s.save(&head).unwrap();
    let stage = d.0.join("7.pending");
    fs::hard_link(d.0.join("7.room"), &stage).unwrap();
    let link = d.0.join("7.link");
    fs::create_dir(&link).unwrap();
    assert!(s.save(&next).is_err());
    assert!(stage.exists());
    assert_eq!(d.open().load(7).unwrap().unwrap(), head);
    fs::remove_dir(&link).unwrap();
    s.save(&next).unwrap();
    assert!(!stage.exists());
    assert_eq!(s.load(7).unwrap().unwrap(), next);
}

#[test]
fn unsupported_versions_and_size_policy_do_not_revert_history() {
    let d = Fixture::new();
    let s = d.open();
    for n in [0, usize::MAX] {
        assert!(SnapshotStore::open(&d.0, n).is_err());
    }
    assert!(s.load(0).is_err());
    assert!(s.save(&snapshot(0, 0)).is_err());
    let mut latest = snapshot(1, 0);
    latest.room_id = 0;
    assert!(s.save(&latest).is_err());
    latest.room_id = 7;
    latest.payload.clear();
    s.save(&latest).unwrap();
    latest.tick = 1;
    latest.payload = vec![7; 129];
    assert_eq!(s.save(&latest).unwrap_err().kind(), ErrorKind::InvalidInput);
    latest.payload.pop();
    s.save(&latest).unwrap();
    let smaller = SnapshotStore::open(&d.0, 127).unwrap();
    assert_eq!(smaller.load(7).unwrap_err().kind(), ErrorKind::FileTooLarge);
    let head = d.0.join("7.room");
    let mut data = fs::read(&head).unwrap();
    data[4] += 1;
    fs::write(head, data).unwrap();
    assert_eq!(s.load(7).unwrap_err().kind(), ErrorKind::Unsupported);
    assert!(s.save(&snapshot(3, 4)).is_err());
}

#[test]
fn competing_writers_cannot_commit_distinct_states_for_one_tick() {
    let d = Fixture::new();
    d.open().save(&snapshot(1, 0)).unwrap();
    let barrier = Barrier::new(8);
    let winner = thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|index| {
                let barrier = &barrier;
                let store = d.open();
                scope.spawn(move || {
                    let mut candidate = snapshot(2, 1);
                    candidate.payload.push(index);
                    barrier.wait();
                    match store.save(&candidate) {
                        Ok(()) => Some(candidate),
                        Err(e) => {
                            assert_eq!(e.kind(), ErrorKind::InvalidInput);
                            None
                        }
                    }
                })
            })
            .collect();
        let mut winners = handles
            .into_iter()
            .filter_map(|handle| handle.join().unwrap());
        let one = winners.next().unwrap();
        assert!(winners.next().is_none());
        one
    });
    assert_eq!(d.open().load(7).unwrap().unwrap(), winner);
}

#[tokio::test]
async fn recorder_coalesces_slow_writes_and_flushes_last_published_tick() {
    use liltwire_game::{Game, Room, RoomConfig};
    struct GameState(u64);
    impl Game for GameState {
        type Command = u64;
        type Snapshot = u64;
        fn apply(&mut self, delta: u64) {
            self.0 += delta;
        }
        fn tick(&mut self, _: u64) {}
        fn snapshot(&self) -> u64 {
            self.0
        }
    }
    let dir = Fixture::new();
    let (room, mut owner) = Room::spawn(GameState(1), RoomConfig::default()).unwrap();
    let mut cursor = room.subscribe();
    let writer = tokio::spawn(dir.open().record(7, 2, room.subscribe(), 100, |value| {
        Ok(value.to_le_bytes().to_vec())
    }));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while dir.open().load(7).unwrap().is_none() {
            tokio::task::yield_now().await;
        }
        room.try_send(2).unwrap();
        while cursor.changed().await.unwrap().state != 3 {}
    })
    .await
    .unwrap();
    room.try_send(4).unwrap();
    let stopped = room.freeze(&mut owner).await.unwrap();
    assert_eq!(writer.await.unwrap().unwrap(), stopped.tick());
    let saved = dir.open().load(7).unwrap().unwrap();
    assert_eq!(saved.payload, 7u64.to_le_bytes());
    assert_eq!((saved.epoch, saved.tick), (2, stopped.tick()));
}

#[test]
fn restart_after_writer_process_exits_without_cleanup() {
    const CHILD: &str = "LILTWIRE_TEST_WRITER_DIR";
    if let Some(dir) = std::env::var_os(CHILD) {
        let store = SnapshotStore::open(dir, 128).unwrap();
        store.save(&snapshot(8, 77)).unwrap();
        std::process::exit(19);
    }
    let d = Fixture::new();
    d.open().save(&snapshot(8, 76)).unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "restart_after_writer_process_exits_without_cleanup",
        ])
        .env(CHILD, &d.0)
        .status()
        .unwrap();
    assert_eq!(result.code(), Some(19));
    let store = d.open();
    assert_eq!(store.load(7).unwrap(), Some(snapshot(8, 77)));
    store.save(&snapshot(9, 78)).unwrap();
}
