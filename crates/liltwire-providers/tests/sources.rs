//! Verify that a source can only replace the current policy with a valid newer one.
use liltwire_gateway::{Gateway, GatewayLimits};
use liltwire_providers::{CancellationToken, DiscoverySnapshot, MAX_DOCUMENT, Source, Update};
use std::{
    fs,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{sync::mpsc, time::timeout};

const DEADLINE: Duration = Duration::from_secs(3);

fn doc(revision: u64, healthy: &str) -> String {
    format!(
        r#"
[routes]
service = "counter"
revision = {revision}
target = "blue"
window_ms = 500
max_pause_ms = 100
parallelism = 1

[routes.backends.blue]
addr = "127.0.0.1:7001"
capacity = 2

[routes.backends.green]
addr = "127.0.0.1:7002"
capacity = 4

[discovery]
healthy = [{healthy}]
"#
    )
}

fn gateway() -> Gateway {
    DiscoverySnapshot::parse(&doc(1, "'blue'"))
        .unwrap()
        .gateway(GatewayLimits::default())
        .unwrap()
}

fn assert_eligible(g: &Gateway, names: &[&str]) {
    let actual: Vec<_> = g
        .backend_stats(None)
        .into_iter()
        .filter(|s| s.eligible)
        .map(|s| s.name)
        .collect();
    assert_eq!(actual, names)
}

#[tokio::test]
async fn equal_revision_cannot_change_health_or_pause_admission() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("snapshot.toml");
    let source = Source::file(&path);
    let gateway = gateway();
    for healthy in ["'green'", ""] {
        fs::write(&path, doc(1, healthy))?;
        assert_eq!(
            source.refresh(&gateway, DEADLINE).await?,
            Update::Unchanged(1)
        );
        assert_eligible(&gateway, &["blue"]);
    }
    fs::write(&path, doc(2, ""))?;
    assert_eq!(
        source.refresh(&gateway, DEADLINE).await?,
        Update::Applied(2)
    );
    assert_eligible(&gateway, &[]);
    Ok(())
}

#[tokio::test]
async fn document_limit_counts_bytes_and_bad_utf8_preserves_the_last_policy() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("snapshot.toml");
    let source = Source::file(&path);
    let gateway = gateway();
    let mut exact = doc(2, "'green'").into_bytes();
    exact.extend_from_slice("# café".as_bytes());
    exact.resize(MAX_DOCUMENT, b' ');
    fs::write(&path, &exact)?;
    assert_eq!(
        source.refresh(&gateway, DEADLINE).await?,
        Update::Applied(2)
    );
    exact.push(b' ');
    fs::write(&path, &exact)?;
    assert_eq!(
        source.load(DEADLINE).await.unwrap_err().kind(),
        ErrorKind::FileTooLarge
    );
    fs::write(&path, [0xff, 0xfe])?;
    assert_eq!(
        source.refresh(&gateway, DEADLINE).await.unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(gateway.config().revision, 2);
    assert_eligible(&gateway, &["green"]);
    Ok(())
}

#[tokio::test]
async fn file_updates_require_a_valid_new_revision_and_preserve_previous_state() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("routes.toml");
    let source = Source::file(&file);
    let g = gateway();
    assert_eq!(
        source.refresh(&g, DEADLINE).await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    fs::write(&file, doc(2, "'green'"))?;
    assert_eq!(source.refresh(&g, DEADLINE).await?, Update::Applied(2));
    assert_eq!(source.refresh(&g, DEADLINE).await?, Update::Unchanged(2));
    assert_eligible(&g, &["green"]);
    for invalid in [
        doc(1, "'blue'"),
        doc(3, "'unknown'"),
        doc(3, "'blue'").replace("counter", "wrong"),
        doc(3, "'blue'").replace(":7001", ":9900"),
        doc(3, "'blue'").replace("parallelism", "misspelled"),
        "bad data".to_owned(),
        " ".repeat(MAX_DOCUMENT + 1),
    ] {
        fs::write(&file, invalid)?;
        assert!(source.refresh(&g, DEADLINE).await.is_err());
        assert_eq!(g.config().revision, 2);
        assert_eligible(&g, &["green"]);
    }
    fs::write(&file, doc(3, ""))?;
    assert_eq!(source.refresh(&g, DEADLINE).await?, Update::Applied(3));
    assert_eligible(&g, &[]);
    Ok(())
}

#[tokio::test]
async fn watch_recovers_from_failure_stops_and_rejects_bad_timers() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("routes.toml");
    let source = Source::file(&file);
    let g = gateway();
    let stop = CancellationToken::new();
    assert!(
        source
            .clone()
            .watch(g.clone(), Duration::ZERO, DEADLINE, stop.clone(), |_| {})
            .await
            .is_err()
    );
    assert!(source.load(Duration::ZERO).await.is_err());
    let (tx, mut rx) = mpsc::channel(8);
    let worker = tokio::spawn(source.clone().watch(
        g.clone(),
        Duration::from_millis(25),
        DEADLINE,
        stop.clone(),
        move |event| {
            let _ = tx.try_send(event);
        },
    ));
    let first = timeout(DEADLINE, rx.recv()).await?.unwrap();
    assert_eq!(first.unwrap_err().kind(), ErrorKind::NotFound);
    fs::write(&file, doc(4, "'green'"))?;
    timeout(DEADLINE, async {
        while !matches!(rx.recv().await.unwrap(), Ok(Update::Applied(4))) {}
    })
    .await?;
    stop.cancel();
    timeout(DEADLINE, worker).await?.unwrap()?;
    assert_eligible(&g, &["green"]);
    fs::write(&file, doc(5, "'blue'"))?;
    source
        .watch(g.clone(), DEADLINE, DEADLINE, stop, |_| {
            panic!("cancelled before reading")
        })
        .await?;
    assert_eq!(g.config().revision, 4);
    Ok(())
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_row_change_is_atomic_and_slow_pool_can_be_cancelled()
-> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::query(
        "CREATE TABLE liltwire_discovery(service TEXT PRIMARY KEY, document BLOB NOT NULL)",
    )
    .execute(&pool)
    .await?;
    let source = Source::sqlite(pool.clone(), "counter");
    let g = gateway();
    assert_eq!(
        source.refresh(&g, DEADLINE).await.unwrap_err().kind(),
        ErrorKind::NotFound
    );

    for (step, document) in [
        doc(2, "'green'"),
        doc(3, "'blue'").replace("counter", "another"),
        "x".repeat(MAX_DOCUMENT + 1),
    ]
    .into_iter()
    .enumerate()
    {
        sqlx::query(
            "INSERT OR REPLACE INTO liltwire_discovery (service,document) VALUES ('counter',?)",
        )
        .bind(document.into_bytes())
        .execute(&pool)
        .await?;
        let result = source.refresh(&g, DEADLINE).await;
        match step {
            0 => assert_eq!(result?, Update::Applied(2)),
            1 => assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData),
            _ => assert_eq!(result.unwrap_err().kind(), ErrorKind::FileTooLarge),
        }
        assert_eligible(&g, &["green"]);
    }
    let held = pool.acquire().await?;
    assert_eq!(
        source
            .load(Duration::from_millis(25))
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
    let stop = CancellationToken::new();
    let worker = tokio::spawn(
        source.watch(g.clone(), DEADLINE, DEADLINE, stop.clone(), |_| {
            panic!("unexpected read")
        }),
    );
    tokio::time::sleep(Duration::from_millis(25)).await;
    stop.cancel();
    timeout(Duration::from_secs(1), worker).await???;
    drop(held);
    assert_eq!(g.config().revision, 2);
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn embedded_discovery() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db =
        liltwire_providers::Database::fjall(dir.path(), "discovery", Default::default()).await?;
    external(db).await
}

#[cfg(any(
    feature = "mysql",
    feature = "postgres",
    feature = "redis",
    feature = "fjall"
))]
async fn external(db: liltwire_providers::Database) -> io::Result<()> {
    let key = "counter";
    let g = gateway();
    let source = Source::database(db.clone(), key);
    assert_eq!(
        source.refresh(&g, DEADLINE).await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    let document = doc(2, "'green'");
    assert!(db.compare_exchange(key, None, document.as_bytes()).await?);
    assert_eq!(source.refresh(&g, DEADLINE).await?, Update::Applied(2));
    assert_eligible(&g, &["green"]);
    assert!(
        db.compare_exchange(key, Some(document.as_bytes()), b"broken")
            .await?
    );
    assert!(source.refresh(&g, DEADLINE).await.is_err());
    assert_eq!(g.config().revision, 2);
    assert_eligible(&g, &["green"]);
    Ok(())
}

#[cfg(any(feature = "mysql", feature = "postgres", feature = "redis"))]
macro_rules! live {
    ($name:ident,$env:literal) => {
        #[tokio::test]
        #[ignore = "requires an explicitly configured disposable test database"]
        async fn $name() -> io::Result<()> {
            let url = std::env::var($env).expect("set a disposable database URL");
            let namespace = format!("test_discovery_{}", jiff::Timestamp::now().as_nanosecond());
            let config = liltwire_providers::PoolConfig {
                max_payload: MAX_DOCUMENT,
                ..Default::default()
            };
            let db = liltwire_providers::Database::$name(&url, &namespace, config).await?;
            external(db).await
        }
    };
}

#[cfg(feature = "redis")]
live!(redis, "LILTWIRE_TEST_REDIS");
#[cfg(feature = "mysql")]
live!(mysql, "LILTWIRE_TEST_MYSQL");
#[cfg(feature = "postgres")]
live!(postgres, "LILTWIRE_TEST_POSTGRES");
