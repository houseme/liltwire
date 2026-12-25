//! Time acknowledged directory writes, keeping unrelated inboxes populated.
//! Run on a trusted local filesystem with the same sync semantics as deployment.
use liltwire::{Role, TcpConfig, TcpSession};
use liltwire_cluster::{Client, Coordinator, Limits, OpenMode};
use std::{
    io,
    time::{Duration, Instant},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "full".into());
    if !matches!(mode.as_str(), "full" | "incremental") {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    for (rooms, bytes) in [(1, 0), (64, 0), (64, 4096), (256, 4096)] {
        measure(rooms, bytes, &mode).await?;
    }
    Ok(())
}

async fn measure(rooms: u64, bytes: usize, mode: &str) -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let limits = Limits {
        lease_duration: Duration::from_secs(300),
        ..Limits::default()
    };
    let open = |start| {
        if mode == "full" {
            Coordinator::persistent(tmp.path(), limits, start)
        } else {
            Coordinator::incremental(tmp.path(), limits, start)
        }
    };
    let coordinator = open(OpenMode::Create)?;
    let (front, back) = tokio::io::duplex(65536);
    let client = TcpSession::from_io(front, TcpConfig::plain(), Role::Client)?;
    let server = TcpSession::from_io(back, TcpConfig::plain(), Role::Server)?;
    let service = coordinator.clone();
    let task = tokio::spawn(async move { service.serve_as(server, 1).await });
    let mut client = Client::register(client, 1, rooms as u32).await?;
    let active = client.assign(1).await?;
    let payload = vec![1; bytes];
    for room in 2..=rooms {
        let assigned = client.assign(room).await?;
        if bytes != 0 {
            assert!(client.send(assigned, 1, &payload).await?);
        }
    }

    let mut value = [5u8; 64];
    let mut samples = Vec::with_capacity(100);
    for revision in 0..110u64 {
        value[..8].copy_from_slice(&revision.to_le_bytes());
        let start = Instant::now();
        let next = client.write_value(active, revision, &value).await?;
        let elapsed = start.elapsed().as_nanos();
        assert_eq!(next, revision + 1);
        if revision >= 10 {
            samples.push(elapsed);
        }
    }
    assert_eq!(client.read_value(active).await?, (110, value.to_vec()));
    samples.sort_unstable();
    let stats = coordinator.stats()?;
    assert_eq!(stats.queued_bytes, (rooms as usize - 1) * bytes);
    let head =
        std::fs::metadata(
            tmp.path()
                .join(if mode == "full" { "1.room" } else { "2.room" }),
        )?
        .len();
    let rate = 1e11 / samples.iter().sum::<u128>() as f64;
    drop(client);
    task.await??;
    drop(coordinator);
    let now = Instant::now();
    let reopened = open(OpenMode::Resume(stats.revision))?;
    let reopen = now.elapsed().as_micros();
    let restored = reopened.stats()?;
    assert_eq!(
        (restored.rooms, restored.queued_bytes, restored.revision),
        (stats.rooms, stats.queued_bytes, stats.revision)
    );
    println!(
        "mode={mode} rooms={rooms} queued_bytes={} head_bytes={head} samples=100 writes_s={rate:.0} p50_ns={} p95_ns={} p99_ns={} reopen_us={reopen}",
        stats.queued_bytes, samples[49], samples[94], samples[98]
    );
    Ok(())
}
