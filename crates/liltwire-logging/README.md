# liltwire-logging

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [Source](src/lib.rs) · [Apache-2.0](../../LICENSE)

Write complete `tracing` events to rotating local files without making the producer perform disk I/O. A single worker owns the file, archive cleanup and optional stdout mirror. The queue limits both pending records and bytes. A caller can inspect pressure and errors even after shutdown.

For a service that also needs Prometheus, OTLP or CPU profiling, use [liltwire-observability](../liltwire-observability/README.md). It installs the subscriber and coordinates shutdown. The standalone writer is useful when the host already configures its own subscriber.

## Connect a subscriber

From the repository root run `cargo +stable test --locked -p liltwire-logging`. The example uses `liltwire-logging`, `tracing`, `tracing-subscriber` with `fmt` and `tempfile`. The [workspace manifest](../../Cargo.toml) declares these dependencies. Each run uses a separate temporary directory and a scoped subscriber on a synchronous thread. To keep the files after exit, replace `dir.path()` with a trusted writable directory and choose a prefix unique to the service.

```rust
use liltwire_logging::{Settings, start};

fn main() -> std::io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut settings = Settings::new(dir.path(), "arena");
    settings.max_file_bytes = 16 * 1024 * 1024;
    settings.max_files = 12;
    settings.mirror_stdout = true;
    let (writer, guard) = start(settings)?;
    let subscriber = tracing_subscriber::fmt()
        .with_writer(writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tracing::info!(room_count = 3, "simulation ready");
    });
    guard.shutdown()?;
    println!("{:?}", writer.stats());
    Ok(())
}
```

The event should appear on stdout and in one segment. A quiet run ends with zero dropped records, I/O errors and queued bytes. An empty directory can contain just the lock file until the first event arrives. To submit a complete record directly, call `writer.try_write(b"ready\n")` and check the returned boolean. Supply your own newline.

## Configure memory, files and flushing

| Field | Default | Effect |
| --- | ---: | --- |
| `queue_capacity` | 8,192 | Pending records, shared by all clones. Valid range 1 through 1,048,576 |
| `queue_bytes` | 8 MiB | Total queued payload bytes. The active worker buffer and events still being formatted are outside this limit |
| `max_file_bytes` | 64 MiB | Maximum size of a segment. An individual record must fit in both the file and byte budgets |
| `max_files` | 64 | Maximum files for this prefix after successful cleanup, including the live segment |
| `retention_days` | 7 | UTC calendar days retained, including today |
| `flush_interval` | 1 second | Scheduled flush interval, checked under sustained traffic as well as during idle periods |
| `mirror_stdout` | `false` | Enable a second output on the same worker. A slow stdout consumer can increase queue pressure |

Numeric limits and the interval must be positive. The prefix allows up to 128 ASCII letters, digits, underscores, hyphens and dots, with no leading dot. Directory creation and locking happen during `start`. The file itself is opened by the worker when a record arrives. A successful start alone cannot establish that all later writes will succeed.

## Rotation and retention

```text
logs/.arena.lock
logs/arena.2026-12-19.0000000000.log
logs/arena.2026-12-19.0000000001.log
logs/arena.2026-12-20.0000000000.log
```

The [segment writer](src/files.rs) checks the UTC date when it handles each record. A record that fills a segment exactly stays in that file. The next record opens a segment if the date changed or the remaining space is insufficient. After a restart the writer selects the next sequence for that day. It creates a new file exclusively and never splits a formatted event between segments.

Rotation prunes the oldest matching regular files until both the age and count limits hold. Only canonical names with this prefix, a valid date and a ten-digit sequence qualify. Keep unrelated data outside this naming scheme. Pruning runs on rotation, so an idle service can retain older files until its next write.

## Admission and shutdown

- `LogWriter` implements `MakeWriter`. The formatter can issue multiple writes per event. Dropping the temporary record publishes it once. Drop unfinished records before shutting down if you want them included.
- `try_write` returns true for local admission. Oversized records, full queues and writes after closure increment `dropped`. Sample `stats().queued_bytes` alongside the change in `dropped` over time. A persistently full queue is a reason to reduce volume or investigate the output device.
- `io_errors` counts output, rotation, cleanup and flush failures. The worker attempts subsequent records and reports its first I/O failure at shutdown. Monitor this counter independently of drops.
- Keep `LogGuard` alive for the producer lifetime. Stop service tasks and exporters first, then call `guard.shutdown()` on a blocking thread. In Tokio use `tokio::task::spawn_blocking(move || guard.shutdown()).await??`. The guard seals admission for every clone, drains the queue, flushes buffers and joins the worker. A flush alone provides no power-loss guarantee.
- One process can own a directory/prefix pair at a time. Keep the lock file in place, including across restarts. After shutdown an old writer cannot send to the new owner.

When restarting a writer, wait for `shutdown()` to finish. The worker attempts to release the prefix lock after flushing, even if the last write failed. Handle any returned error before assuming the old log is complete.

## Verify the contract

```sh
cargo +stable test --locked -p liltwire-logging
cargo +stable test --locked -p liltwire-logging --test writer
cargo +stable test --locked -p liltwire-observability --test local
```

[Writer tests](tests/writer.rs) cover concurrent producers, cross-process locks, shutdown, I/O errors and event boundaries. [Rotation tests](src/files.rs) use explicit dates to check UTC midnight, exact byte limits, restart numbering and preservation of unrelated files. The [service tests](../liltwire-observability/tests/local.rs) verify stdout-only, file-only and mirrored operation without an exporter.
