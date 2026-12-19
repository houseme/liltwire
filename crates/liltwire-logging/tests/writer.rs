//! Exercise file ownership and queue behavior through the public tracing writer.
use liltwire_logging::{Settings, start};
use std::{
    fs,
    io::{self, Write},
    path::Path,
    thread,
};
use tracing_subscriber::fmt::MakeWriter;

fn logs(dir: &Path) -> Vec<Vec<u8>> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .collect();
    names.sort();
    names.iter().map(|p| fs::read(p).unwrap()).collect()
}

#[test]
fn shutdown_drains_clones_and_releases_the_prefix() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Settings::new(dir.path(), "world");
    let (writer, guard) = start(config.clone())?;
    assert!(start(Settings::new(dir.path().join("."), "world")).is_err());
    let (_, other) = start(Settings::new(dir.path(), "gateway"))?;
    other.shutdown()?;
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer(writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || tracing::info!(round = 9, "match ended"));
    guard.shutdown()?;
    assert!(
        String::from_utf8(logs(dir.path()).concat())
            .unwrap()
            .contains("match ended")
    );
    assert!(!writer.try_write(b"late"));
    assert_eq!(writer.stats().dropped, 1);
    let (_, new_guard) = start(config)?;
    new_guard.shutdown()
}

#[test]
fn record_boundaries_survive_rotation_and_retention() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Settings::new(dir.path(), "session");
    config.max_file_bytes = 6;
    config.max_files = 2;
    let (writer, guard) = start(config)?;
    for n in 0..4 {
        let mut event = writer.make_writer();
        event.write_all(b"row")?;
        writeln!(event, "{n}")?;
    }
    assert!(!writer.try_write(b"oversized"));
    guard.shutdown()?;
    assert_eq!(logs(dir.path()), [b"row2\n".to_vec(), b"row3\n".to_vec()]);
    assert_eq!(writer.stats().dropped, 1);
    assert_eq!(writer.stats().io_errors, 0);
    Ok(())
}

#[test]
fn a_retired_writer_cannot_publish_into_a_reopened_prefix() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Settings::new(dir.path(), "world");
    let (old, guard) = start(config.clone())?;
    assert!(old.try_write(b"accepted before shutdown\n"));
    let mut unfinished = old.make_writer();
    unfinished.write_all(b"started but not published\n")?;
    // Only queued records belong to the drain. The unfinished event still
    // holds its original writer even after a new worker acquires the lock.
    drop(guard);
    let (new, guard) = start(config)?;
    drop(unfinished);
    assert!(!old.try_write(b"late\n"));
    assert!(new.try_write(b"new owner\n"));
    guard.shutdown()?;
    assert_eq!(old.stats().dropped, 2);
    assert_eq!(new.stats().dropped, 0);
    assert_eq!(
        logs(dir.path()).concat(),
        b"accepted before shutdown\nnew owner\n"
    );
    Ok(())
}

#[test]
fn another_process_must_wait_for_the_same_prefix_lock() -> io::Result<()> {
    const CHILD: &str = "LILTWIRE_TEST_LOG_LOCK_DIR";
    if let Some(path) = std::env::var_os(CHILD) {
        let result = start(Settings::new(path, "world"));
        assert_eq!(
            result.err().expect("the parent owns this prefix").kind(),
            io::ErrorKind::WouldBlock
        );
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let (_, guard) = start(Settings::new(dir.path(), "world"))?;
    let output = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "another_process_must_wait_for_the_same_prefix_lock",
        ])
        .env(CHILD, dir.path())
        .output()?;
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    guard.shutdown()
}

#[test]
fn producers_drain_without_splitting_lines_or_exceeding_budget() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut settings = Settings::new(dir.path(), "busy");
    settings.queue_capacity = 4;
    settings.queue_bytes = 12;
    let (writer, guard) = start(settings)?;
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..1000 {
                    writer.try_write(b"hello\n");
                    assert!(writer.stats().queued_bytes <= 12);
                }
            });
        }
    });
    guard.shutdown()?;
    let data = logs(dir.path()).concat();
    assert!(data.chunks(6).all(|v| v == b"hello\n"));
    assert_eq!(data.len() as u64 / 6 + writer.stats().dropped, 8000);
    assert_eq!(writer.stats().queued_bytes, 0);
    Ok(())
}

#[test]
fn invalid_settings_fail_before_creating_files() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    for prefix in ["", "../escape", ".", "a/b", "a\\b"] {
        assert!(start(Settings::new(dir.path(), prefix)).is_err());
    }
    let mut cfg = Settings::new(dir.path(), "test");
    cfg.queue_capacity = 0;
    assert!(start(cfg).is_err());
    assert_eq!(fs::read_dir(dir.path())?.count(), 0);
    Ok(())
}

#[test]
fn partial_oversized_event_is_discarded_as_a_unit() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Settings::new(dir.path(), "small");
    config.queue_bytes = 4;
    let (writer, guard) = start(config)?;
    {
        let mut event = writer.make_writer();
        event.write_all(b"abc")?;
        event.write_all(b"de")?;
        event.write_all(b"f")?;
    }
    assert!(writer.try_write(b"next"));
    guard.shutdown()?;
    assert_eq!(writer.stats().dropped, 1);
    assert_eq!(logs(dir.path()).concat(), b"next");
    Ok(())
}

#[test]
fn io_failure_is_counted_and_reported_at_shutdown() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("service");
    let (writer, guard) = start(Settings::new(&path, "test"))?;
    // Move the directory containing the still-locked file before first output.
    fs::rename(path, dir.path().join("moved"))?;
    assert!(writer.try_write(b"record"));
    assert!(guard.shutdown().is_err());
    assert_eq!(writer.stats().io_errors, 1);
    assert_eq!(writer.stats().dropped, 0);
    Ok(())
}
