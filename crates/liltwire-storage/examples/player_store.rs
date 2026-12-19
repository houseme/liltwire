//! Closed-loop business data exercise. Use a disposable database.
//! cargo run -p liltwire-storage --features fjall --example player_store -- fjall 512 4 4 32

#[cfg(not(any(
    feature = "postgres",
    feature = "mysql",
    feature = "redis",
    feature = "fjall"
)))]
fn main() {
    eprintln!("Enable postgres, mysql, redis or fjall with --features");
}

#[cfg(any(
    feature = "postgres",
    feature = "mysql",
    feature = "redis",
    feature = "fjall"
))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use liltwire_storage::{Database, PoolConfig};
    use std::{env, io, time::Instant};
    use tokio::task::JoinSet;

    let mut args = env::args().skip(1);
    let backend = args
        .next()
        .ok_or("expected postgres, mysql, redis or fjall")?;
    let players: usize = args.next().as_deref().unwrap_or("512").parse()?;
    let rounds: usize = args.next().as_deref().unwrap_or("4").parse()?;
    let max_connections = args.next().as_deref().unwrap_or("4").parse()?;
    let max_in_flight = args.next().as_deref().unwrap_or("32").parse()?;
    if args.next().is_some()
        || players == 0
        || rounds == 0
        || players.saturating_mul(rounds) > 1_000_000
        || !(1..=4096).contains(&max_in_flight)
    {
        return Err("use BACKEND PLAYERS ROUNDS CONNECTIONS CONCURRENCY (at most 1M updates and 4096 workers)".into());
    }
    let config = PoolConfig {
        max_connections,
        max_in_flight,
        ..Default::default()
    };
    let namespace = format!("demo_{}", jiff::Timestamp::now().as_nanosecond());
    #[cfg(feature = "fjall")]
    let dir = tempfile::tempdir()?;
    let db = match backend.as_str() {
        #[cfg(feature = "fjall")]
        "fjall" => Database::fjall(dir.path(), &namespace, config).await?,
        #[cfg(feature = "postgres")]
        "postgres" => {
            Database::postgres(&env::var("LILTWIRE_DATABASE_URL")?, &namespace, config).await?
        }
        #[cfg(feature = "mysql")]
        "mysql" => Database::mysql(&env::var("LILTWIRE_DATABASE_URL")?, &namespace, config).await?,
        #[cfg(feature = "redis")]
        "redis" => Database::redis(&env::var("LILTWIRE_DATABASE_URL")?, &namespace, config).await?,
        _ => return Err("enable the chosen backend with --features".into()),
    };

    // Partition players across bounded workers. Each worker shares the same
    // pool and only holds a connection during a database operation.
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    for worker in 0..players.min(max_in_flight) {
        let db = db.clone();
        tasks.spawn(async move {
            let mut samples = Vec::new();
            for round in 0..rounds as u64 {
                for id in (worker..players).step_by(max_in_flight) {
                    let key = format!("player:{id}:score");
                    let before = Instant::now();
                    let old = db.get(&key).await?;
                    let score = match old.as_deref() {
                        None => 0,
                        Some(bytes) => u64::from_le_bytes(
                            bytes.try_into().map_err(|_| io::ErrorKind::InvalidData)?,
                        ),
                    };
                    if score != round
                        || !db
                            .compare_exchange(&key, old.as_deref(), &(score + 1).to_le_bytes())
                            .await?
                    {
                        return Err(io::Error::other("unexpected player revision"));
                    }
                    samples.push(before.elapsed().as_micros());
                }
            }
            io::Result::Ok(samples)
        });
    }
    let mut samples = Vec::with_capacity(players * rounds);
    while let Some(result) = tasks.join_next().await {
        samples.extend(result??);
    }
    let elapsed = start.elapsed();
    let stats = db.stats();
    assert_eq!(stats.in_flight, 0);
    assert!(stats.connections <= max_connections as usize && stats.peak_in_flight <= max_in_flight);
    samples.sort_unstable();
    let percentile = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    println!(
        "backend={backend} players={players} updates={} pool_limit={max_connections} concurrency={max_in_flight} updates_per_sec={:.0} p50_us={} p95_us={} p99_us={} {stats:?}",
        samples.len(),
        samples.len() as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(95),
        percentile(99)
    );
    Ok(())
}
