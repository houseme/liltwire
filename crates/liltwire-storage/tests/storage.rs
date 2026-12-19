//! Run the same record and ownership contract against each selected storage engine.
#![cfg(any(
    feature = "fjall",
    feature = "postgres",
    feature = "mysql",
    feature = "redis"
))]
use liltwire_cluster::{Owner, transfer};
use liltwire_game::{
    Game, Room, RoomConfig,
    storage::{self, CheckpointStore, RoomSnapshot},
};
use liltwire_storage::{Database, PoolConfig};
use std::io::{self, ErrorKind};

fn snapshot(epoch: u64, tick: u64) -> RoomSnapshot {
    RoomSnapshot {
        room_id: u64::MAX,
        epoch,
        tick,
        payload: tick.to_le_bytes().to_vec(),
    }
}

struct Score(u64);

impl Game for Score {
    type Command = u64;
    type Snapshot = u64;
    fn apply(&mut self, points: u64) {
        self.0 += points;
    }
    fn tick(&mut self, _: u64) {}
    fn snapshot(&self) -> u64 {
        self.0
    }
}

async fn record_and_restore(db: &Database) -> io::Result<()> {
    let config = RoomConfig::default();
    let (room, mut task) = Room::spawn(Score(10), config)?;
    let writer = tokio::spawn(storage::record(
        db.clone(),
        7,
        2,
        room.subscribe(),
        100,
        |n| Ok(n.to_le_bytes().to_vec()),
    ));
    room.try_send(3).unwrap();
    let frozen = room.freeze(&mut task).await?;
    assert_eq!(writer.await.unwrap()?, frozen.tick());
    let owner = Owner {
        room: 7,
        node: 1,
        epoch: 2,
    };
    let staged = transfer::restore(db, owner, frozen.tick(), config, |data| {
        assert_eq!(data, 13u64.to_le_bytes());
        Ok(Score(13))
    })
    .await?;
    assert_eq!(staged.tick(), frozen.tick());
    assert!(
        transfer::restore::<Score>(db, owner, frozen.tick() + 1, config, |_| panic!(
            "stale progress"
        ))
        .await
        .is_err()
    );
    Ok(())
}

async fn contract(db: Database) -> io::Result<()> {
    assert_eq!(db.load_checkpoint(u64::MAX).await?, None);
    assert_eq!(db.get("player:10").await?, None);
    assert!(db.compare_exchange("player:10", None, b"first").await?);
    assert!(!db.compare_exchange("player:10", None, b"second").await?);
    assert!(
        !db.compare_exchange("player:10", Some(b"stale"), b"second")
            .await?
    );
    assert!(
        db.compare_exchange("player:10", Some(b"first"), b"second")
            .await?
    );
    assert_eq!(db.get("player:10").await?.unwrap(), b"second");
    assert!(db.compare_exchange("binary", None, b"\0\xff\0").await?);
    assert!(
        !db.compare_exchange("binary", Some(b"\0\xff"), b"wrong")
            .await?
    );
    assert!(
        db.compare_exchange("binary", Some(b"\0\xff\0"), b"")
            .await?
    );
    assert_eq!(db.get("binary").await?, Some(Vec::new()));
    assert!(!db.compare_exchange("binary", None, b"wrong").await?);
    // A no-op compare still has to verify the current bytes. An absent value
    // and a present, empty value have distinct creation semantics.
    assert!(db.compare_exchange("binary", Some(b""), b"").await?);
    assert!(!db.compare_exchange("missing", Some(b""), b"").await?);
    assert!(!db.compare_exchange("binary", Some(b"old"), b"old").await?);
    record_and_restore(&db).await?;

    let first = snapshot(3, 12);
    db.save_checkpoint(first.clone()).await?;
    db.save_checkpoint(first.clone()).await?;
    let mut conflict = first.clone();
    conflict.payload.push(1);
    for bad in [conflict, snapshot(2, 13), snapshot(4, 11), snapshot(0, 20)] {
        assert_eq!(
            db.save_checkpoint(bad).await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    let mut tasks = tokio::task::JoinSet::new();
    for id in 1u8..=8 {
        let db = db.clone();
        tasks.spawn(async move {
            let mut next = snapshot(4, 13);
            next.payload.push(id);
            db.save_checkpoint(next).await
        });
    }
    let mut winners = 0;
    while let Some(result) = tasks.join_next().await {
        match result.unwrap() {
            Ok(_) => winners += 1,
            Err(e) => assert_eq!(e.kind(), ErrorKind::InvalidInput, "{e}"),
        }
    }
    assert_eq!(winners, 1);
    let last = snapshot(u64::MAX, u64::MAX);
    db.save_checkpoint(last.clone()).await?;
    assert_eq!(
        db.load_checkpoint(last.room_id).await?.unwrap().snapshot,
        last
    );
    assert_eq!(db.stats().in_flight, 0);
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn reopening_with_a_smaller_limit_cannot_silently_rollback_a_checkpoint() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let original = PoolConfig::default();
    let mut first = snapshot(1, 1);
    first.payload = vec![1];
    let second = snapshot(1, 2);
    {
        let db = Database::fjall(dir.path(), "rules", original).await?;
        db.save_checkpoint(first).await?;
        db.save_checkpoint(second.clone()).await?;
        assert!(db.compare_exchange("example", None, b"large").await?);
    }
    {
        let restricted = PoolConfig {
            max_payload: 1,
            ..original
        };
        let db = Database::fjall(dir.path(), "rules", restricted).await?;
        let err = db.load_checkpoint(second.room_id).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FileTooLarge);
        assert_eq!(
            db.get("example").await.unwrap_err().kind(),
            ErrorKind::FileTooLarge
        );
    }
    let db = Database::fjall(dir.path(), "rules", original).await?;
    let restored = db.load_checkpoint(second.room_id).await?.unwrap();
    assert!(!restored.used_previous);
    assert_eq!(restored.snapshot, second);
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn a_business_key_named_like_a_room_cannot_overwrite_its_checkpoint() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::fjall(dir.path(), "isolation", PoolConfig::default()).await?;
    let state = snapshot(1, 1);
    let key = format!("room:{}", state.room_id);
    assert!(db.compare_exchange(&key, None, b"inventory").await?);
    db.save_checkpoint(state.clone()).await?;
    assert!(
        db.compare_exchange(&key, Some(b"inventory"), b"updated")
            .await?
    );
    assert_eq!(
        db.load_checkpoint(state.room_id).await?.unwrap().snapshot,
        state
    );
    assert_eq!(db.get(&key).await?.unwrap(), b"updated");
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn key_limits_use_utf8_bytes_and_refuse_oversize_before_admission() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::fjall(dir.path(), "bounds", PoolConfig::default()).await?;
    let valid = "é".repeat(64);
    let too_long = format!("{valid}x");
    assert_eq!(
        db.get(&too_long).await.unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        db.compare_exchange(&too_long, None, b"x")
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(db.stats().peak_in_flight, 0);
    assert!(db.compare_exchange(&valid, None, b"x").await?);
    assert_eq!(db.get(&valid).await?.unwrap(), b"x");
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn embedded_reopen() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = PoolConfig::default();
    contract(Database::fjall(dir.path(), "game", config).await?).await?;
    let db = Database::fjall(dir.path(), "game", config).await?;
    assert_eq!(
        db.load_checkpoint(u64::MAX).await?.unwrap().snapshot,
        snapshot(u64::MAX, u64::MAX)
    );
    assert_eq!(db.get("player:10").await?.unwrap(), b"second");
    Ok(())
}

#[cfg(any(feature = "postgres", feature = "mysql", feature = "redis"))]
async fn live(
    connect: impl AsyncFn(&str, &str, PoolConfig) -> io::Result<Database>,
    env: &str,
) -> io::Result<()> {
    let url = std::env::var(env).expect("set the requested disposable test database URL");
    let namespace = format!("test_{}", jiff::Timestamp::now().as_nanosecond());
    let db = connect(
        &url,
        &namespace,
        PoolConfig {
            max_connections: 2,
            ..Default::default()
        },
    )
    .await?;
    contract(db.clone()).await?;
    assert!(db.stats().connections <= 2);
    assert_eq!(db.stats().rejected, 0);
    assert_eq!(db.stats().timed_out, 0);
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_POSTGRES"]
async fn postgres() -> io::Result<()> {
    live(Database::postgres, "LILTWIRE_TEST_POSTGRES").await
}
#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_MYSQL"]
async fn mysql() -> io::Result<()> {
    live(Database::mysql, "LILTWIRE_TEST_MYSQL").await
}
#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_REDIS"]
async fn redis() -> io::Result<()> {
    live(Database::redis, "LILTWIRE_TEST_REDIS").await
}
