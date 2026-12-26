#![cfg(feature = "fjall")]

use liltwire_app::{
    cluster::{Client, Coordinator, Limits, OpenMode},
    game::{Game, RoomConfig, storage::RoomSnapshot},
    network::{Tcp, TcpConfig},
    recovery::RoomArchive,
    storage::Database,
};

struct State(u8);

impl Game for State {
    type Command = u8;
    type Snapshot = u8;
    fn apply(&mut self, value: u8) {
        self.0 += value;
    }
    fn tick(&mut self, _: u64) {}
    fn snapshot(&self) -> u8 {
        self.0
    }
}
use std::{
    io::{self, ErrorKind},
    path::Path,
};

async fn node(dir: &Coordinator, id: u64) -> io::Result<Client> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let link = listener.accept().await?;
    let dir = dir.clone();
    tokio::spawn(async move { dir.serve_as(link, id).await });
    Client::register(stream, id, 5).await
}

async fn database(path: &Path) -> io::Result<Database> {
    Database::fjall(path.join("data"), "archive", Default::default()).await
}

#[tokio::test]
async fn crash_after_takeover_preserves_last_committed_large_checkpoint() -> io::Result<()> {
    let limits = Limits::default();
    let data = vec![11; 90_000];
    if let Some(path) = std::env::var_os("LW_ARCHIVE_TEST_DIR") {
        let path = Path::new(&path);
        let create = std::env::var_os("LW_ARCHIVE_INITIAL").is_some();
        let mode = if create {
            OpenMode::Create
        } else {
            OpenMode::Resume(1)
        };
        let dir = Coordinator::persistent(path.join("authority"), limits, mode)?;
        let mut client = node(&dir, 1).await?;
        let archive = RoomArchive::new(database(path).await?);
        if create {
            let owner = client.assign(9).await?;
            assert_eq!(
                archive
                    .save(&mut client, owner, 0, 30, data.clone())
                    .await?,
                1
            );
            assert_eq!(archive.save(&mut client, owner, 0, 30, data).await?, 1);
            assert!(
                archive
                    .save(&mut client, owner, 1, 30, vec![9])
                    .await
                    .is_err()
            );
            client.send(owner, 1, b"pending").await?;
        } else {
            let expired = client.inspect(9).await?;
            let claimed = client.recover(expired).await?;
            assert_eq!(claimed.epoch, 2);
        }
        // Exit before any graceful seal or checkpoint rewrite under the new epoch.
        std::process::exit(0);
    }
    let tmp = tempfile::tempdir()?;
    for initial in [true, false] {
        let mut process = std::process::Command::new(std::env::current_exe()?);
        process
            .args([
                "--exact",
                "crash_after_takeover_preserves_last_committed_large_checkpoint",
            ])
            .env("LW_ARCHIVE_TEST_DIR", tmp.path())
            .env_remove("LW_ARCHIVE_INITIAL");
        if initial {
            process.env("LW_ARCHIVE_INITIAL", "1");
        }
        assert!(process.status()?.success());
    }
    let dir = Coordinator::persistent(tmp.path().join("authority"), limits, OpenMode::Resume(1))?;
    let mut client = node(&dir, 2).await?;
    let expired = client.inspect(9).await?;
    let owner = client.recover(expired).await?;
    let archive = RoomArchive::new(database(tmp.path()).await?);
    assert_eq!(owner.epoch, 3);
    assert!(
        archive
            .save(&mut client, expired, 1, 90, vec![9])
            .await
            .is_err()
    );
    assert!(archive.load(&mut client, owner, 31).await.is_err());
    let (version, snapshot) = archive.load(&mut client, owner, 30).await?;
    assert_eq!((version, snapshot.epoch, snapshot.tick), (1, 1, 30));
    assert_eq!(snapshot.payload, data);
    assert_eq!(client.poll(owner).await?.unwrap().payload, b"pending");
    assert_eq!(
        archive
            .save(&mut client, owner, version, 31, vec![4])
            .await?,
        2
    );
    assert_eq!(
        archive
            .save(&mut client, owner, version, 32, vec![3])
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
    let (rev, room, task) = archive
        .start(&mut client, owner, 31, RoomConfig::default(), |bytes| {
            Ok(State(bytes[0]))
        })
        .await?;
    assert_eq!(rev, 2);
    let mut sub = room.subscribe();
    assert_eq!(sub.latest().tick, 31);
    room.try_send(1).unwrap();
    room.shutdown();
    assert_eq!(task.await?.0, 5);
    assert_eq!(sub.latest().tick, 32);
    Ok(())
}

#[tokio::test]
async fn corrupted_or_unpublished_data_never_replaces_the_directory_head() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = Coordinator::persistent(
        tmp.path().join("authority"),
        Limits::default(),
        OpenMode::Create,
    )?;
    let mut client = node(&dir, 1).await?;
    let owner = client.assign(9).await?;
    let db = database(tmp.path()).await?;
    let archive = RoomArchive::new(db.clone());
    let bytes = |tick| {
        RoomSnapshot {
            room_id: 9,
            epoch: owner.epoch,
            tick,
            payload: vec![9],
        }
        .encode()
    };
    let key = |value: &[u8]| format!("archive:v1:{}", blake3::hash(value));
    let orphan = bytes(50)?;
    assert!(db.compare_exchange(&key(&orphan), None, &orphan).await?);
    assert_eq!(
        archive
            .load(&mut client, owner, 0)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    archive.save(&mut client, owner, 0, 10, vec![9]).await?;
    assert_eq!(archive.load(&mut client, owner, 0).await?.1.tick, 10);
    let original = bytes(10)?;
    assert!(
        db.compare_exchange(&key(&original), Some(&original), &orphan)
            .await?
    );
    assert_eq!(
        archive
            .load(&mut client, owner, 0)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        archive
            .save(&mut client, owner, 0, 10, vec![9])
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(client.read_value(owner).await?.0, 1);
    Ok(())
}

#[tokio::test]
async fn external_records_publish_together_and_reject_delayed_writers() -> io::Result<()> {
    let db = tempfile::tempdir()?;
    exercise_records(database(db.path()).await?).await
}

macro_rules! external {
    ($feature:literal, $backend:ident, $url:literal) => {
        #[cfg(feature=$feature)]
        #[tokio::test]
        #[ignore=$url]
        async fn $backend() -> io::Result<()> {
            let url = std::env::var($url).expect("requires a disposable database");
            let namespace = format!("records_{}", std::process::id());
            exercise_records(Database::$backend(&url, &namespace, Default::default()).await?).await
        }
    };
}
external!("redis", redis, "LILTWIRE_TEST_REDIS");
external!("mysql", mysql, "LILTWIRE_TEST_MYSQL");
external!("postgres", postgres, "LILTWIRE_TEST_POSTGRES");

async fn exercise_records(database: Database) -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = Coordinator::incremental(
        tmp.path().join("authority"),
        Limits::default(),
        OpenMode::Create,
    )?;
    let mut a = node(&dir, 1).await?;
    let mut b = node(&dir, 2).await?;
    let owner = a.assign(9).await?;
    let archive = RoomArchive::new(database);
    let data = vec![3; 90_000];
    assert_eq!(archive.save(&mut a, owner, 0, 10, vec![1]).await?, 1);
    let change = archive
        .stage(
            &mut a,
            owner,
            1,
            Some((11, vec![2])),
            &[("score", b"100"), ("inventory", &data)],
        )
        .await?;
    assert_eq!(
        archive.read_record(&mut a, owner, "score").await?,
        (1, None)
    );
    assert_eq!(archive.load(&mut a, owner, 0).await?.1.tick, 10);
    let competing = archive
        .stage(&mut a, owner, 1, None, &[("score", b"99")])
        .await?;
    assert_eq!(change.publish(&mut a).await?, 2);
    assert_eq!(change.publish(&mut a).await?, 2);
    assert_eq!(
        competing.publish(&mut a).await.unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(
        archive.read_record(&mut a, owner, "score").await?,
        (2, Some(b"100".to_vec()))
    );
    assert_eq!(archive.load(&mut a, owner, 11).await?.1.payload, [2]);
    let late = archive
        .stage(&mut a, owner, 2, None, &[("inventory", b"stale")])
        .await?;
    let transfer = a.prepare(owner, 2).await?;
    assert_eq!(
        late.publish(&mut a).await.unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    b.ready(transfer).await?;
    let new = a.commit(transfer).await?;
    assert_eq!(
        late.publish(&mut a).await.unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    assert_eq!(
        late.publish(&mut b).await.unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    assert_eq!(
        archive.read_record(&mut b, new, "inventory").await?,
        (2, Some(data))
    );
    assert_eq!(archive.save(&mut b, new, 2, 12, vec![4]).await?, 3);
    assert_eq!(
        archive.read_record(&mut b, new, "score").await?,
        (3, Some(b"100".to_vec()))
    );
    assert_eq!(
        archive
            .stage(&mut b, new, 3, None, &[("score", b"101")])
            .await?
            .publish(&mut b)
            .await?,
        4
    );
    assert_eq!(archive.load(&mut b, new, 12).await?.0, 4);
    Ok(())
}

#[tokio::test]
async fn published_records_survive_crash_but_staged_versions_do_not() -> io::Result<()> {
    const CHILD: &str = "LW_RECORD_CRASH_DIR";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let dir =
            Coordinator::persistent(path.join("authority"), Limits::default(), OpenMode::Create)?;
        let mut c = node(&dir, 1).await?;
        let owner = c.assign(7).await?;
        let archive = RoomArchive::new(database(path).await?);
        archive
            .stage(&mut c, owner, 0, Some((8, vec![8])), &[("wallet", b"old")])
            .await?
            .publish(&mut c)
            .await?;
        let _pending = archive
            .stage(&mut c, owner, 1, Some((9, vec![9])), &[("wallet", b"new")])
            .await?;
        std::process::exit(0);
    }
    let tmp = tempfile::tempdir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "published_records_survive_crash_but_staged_versions_do_not",
        ])
        .env(CHILD, tmp.path())
        .status()?;
    assert!(status.success());
    let dir = Coordinator::persistent(
        tmp.path().join("authority"),
        Limits::default(),
        OpenMode::Resume(1),
    )?;
    let mut c = node(&dir, 2).await?;
    let previous = c.inspect(7).await?;
    let owner = c.recover(previous).await?;
    let archive = RoomArchive::new(database(tmp.path()).await?);
    assert_eq!(
        archive.read_record(&mut c, owner, "wallet").await?,
        (1, Some(b"old".to_vec()))
    );
    assert_eq!(archive.load(&mut c, owner, 8).await?.1.payload, [8]);
    Ok(())
}

#[tokio::test]
async fn records_share_a_budget_and_distinguish_absent_empty_and_invalid() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = Coordinator::persistent(
        tmp.path().join("authority"),
        Limits::default(),
        OpenMode::Create,
    )?;
    let mut c = node(&dir, 1).await?;
    let owner = c.assign(7).await?;
    let config = liltwire_app::storage::PoolConfig {
        max_payload: 128,
        ..Default::default()
    };
    let archive =
        RoomArchive::new(Database::fjall(tmp.path().join("data"), "bounded", config).await?);
    assert_eq!(
        archive.read_record(&mut c, owner, "empty").await?,
        (0, None)
    );
    assert_eq!(
        archive
            .stage(&mut c, owner, 0, Some((8, vec![1; 50])), &[("a", &[1; 80])])
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::FileTooLarge
    );
    archive
        .stage(&mut c, owner, 0, None, &[("empty", b"")])
        .await?
        .publish(&mut c)
        .await?;
    assert_eq!(
        archive.read_record(&mut c, owner, "empty").await?,
        (1, Some(Vec::new()))
    );
    assert_eq!(archive.save(&mut c, owner, 1, 10, vec![2]).await?, 2);
    assert_eq!(
        archive
            .stage(&mut c, owner, 2, Some((10, vec![3])), &[("a", b"new")])
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::InvalidInput
    );
    let (rev, mut index) = c.read_value(owner).await?;
    assert_eq!(rev, 2);
    index.push(0);
    c.write_value(owner, rev, &index).await?;
    assert_eq!(
        archive
            .read_record(&mut c, owner, "empty")
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        archive.load(&mut c, owner, 0).await.unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    Ok(())
}

#[tokio::test]
async fn record_limits_corruption_and_expired_leases_fail_closed() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = Coordinator::persistent(
        tmp.path().join("authority"),
        Limits::default(),
        OpenMode::Create,
    )?;
    let mut c = node(&dir, 1).await?;
    let owner = c.assign(7).await?;
    let db = database(tmp.path()).await?;
    let archive = RoomArchive::new(db.clone());
    assert!(archive.stage(&mut c, owner, 0, None, &[]).await.is_err());
    for name in ["", "a/b", &"x".repeat(65)] {
        assert!(
            archive
                .stage(&mut c, owner, 0, None, &[(name, b"x")])
                .await
                .is_err()
        );
    }
    assert!(
        archive
            .stage(&mut c, owner, 0, None, &[("a", b"1"), ("a", b"2")])
            .await
            .is_err()
    );
    let names: Vec<_> = (0..64).map(|n| format!("{n:064}")).collect();
    let records: Vec<_> = names.iter().map(|n| (n.as_str(), n.as_bytes())).collect();
    archive
        .stage(&mut c, owner, 0, None, &records)
        .await?
        .publish(&mut c)
        .await?;
    assert_eq!(
        archive.load(&mut c, owner, 0).await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        archive
            .stage(&mut c, owner, 1, None, &[("extra", b"x")])
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::StorageFull
    );
    let (name, body) = records[0];
    let key = format!("record:v1:{}", blake3::hash(body));
    assert!(db.compare_exchange(&key, Some(body), b"corrupt").await?);
    assert_eq!(
        archive
            .read_record(&mut c, owner, name)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert!(
        archive
            .stage(&mut c, owner, 1, None, &[(name, body)])
            .await
            .is_err()
    );
    let pending = archive
        .stage(&mut c, owner, 1, None, &[(name, b"uncommitted")])
        .await?;
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    tokio::time::resume();
    assert!(pending.publish(&mut c).await.is_err());
    let mut next = node(&dir, 2).await?;
    let current = next.recover(owner).await?;
    assert_eq!(next.read_value(current).await?.0, 1);
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an empty disposable LILTWIRE_TEST_POSTGRES database"]
async fn postgres_takeover_rejects_staged_writes_from_the_old_authority()
-> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
    let pool = sqlx::PgPool::connect(&url).await?;
    Coordinator::ensure_postgres_schema(&pool).await?;
    let ttl = std::time::Duration::from_secs(30);
    let open = |pool, mode| Coordinator::postgres(pool, "archive", Limits::default(), mode, ttl);
    let old = open(pool.clone(), OpenMode::Create).await?;
    let mut a = node(&old, 1).await?;
    let owner = a.assign(9).await?;
    let archive = async || {
        Database::postgres(&url, "archive", Default::default())
            .await
            .map(RoomArchive::new)
    };
    let first = archive().await?;
    let bytes = vec![3; 90_000];
    let published = first
        .stage(
            &mut a,
            owner,
            0,
            Some((8, bytes.clone())),
            &[("score", b"9")],
        )
        .await?;
    assert_eq!(published.publish(&mut a).await?, 1);
    let staged = first
        .stage(&mut a, owner, 1, Some((9, vec![4])), &[("score", b"10")])
        .await?;
    let floor = old.stats()?.revision;
    sqlx::query("UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='archive'")
        .execute(&pool)
        .await?;
    let fresh = open(sqlx::PgPool::connect(&url).await?, OpenMode::Resume(floor)).await?;
    let mut b = node(&fresh, 2).await?;
    let current = b.recover(owner).await?;
    assert!(staged.publish(&mut a).await.is_err());
    assert!(staged.publish(&mut b).await.is_err());
    let restored = archive().await?;
    assert_eq!(restored.load(&mut b, current, 8).await?.1.payload, bytes);
    assert_eq!(
        restored.read_record(&mut b, current, "score").await?,
        (1, Some(b"9".to_vec()))
    );
    assert_eq!(restored.save(&mut b, current, 1, 9, vec![5]).await?, 2);
    Ok(())
}
