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
