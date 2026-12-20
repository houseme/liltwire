//! Fixed-size local smoke workload. No external services or player data.
use liltwire_app::{
    adapters::outbox::{MemoryOutbox, OutboxStore},
    economy::{Bank, Economy},
    matchmaking::{MatchRequest, Matchmaker, MemoryRatings, RatingPolicy},
};
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::JoinSet;

fn report(label: &str, mut times: Vec<Duration>, since: Instant) {
    let rate = times.len() as f64 / since.elapsed().as_secs_f64();
    times.sort_unstable();
    println!(
        "{label} operations={} per_second={rate:.0} p95={:?} p99={:?}",
        times.len(),
        times[times.len() * 95 / 100],
        times[times.len() * 99 / 100]
    );
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> io::Result<()> {
    let policy = RatingPolicy::parse(
        "revision=1\ninitial_gap=0\nexpand_per_second=8\nrelax_seconds=3\nexpire_seconds=6\npositions=[1,2]\ntiers=[0,1500]",
    )?;
    let mut q = Matchmaker::new((1, 1), MemoryRatings::default(), policy, 1, 8192)?;
    let mut times = Vec::new();
    let start = Instant::now();
    for room in 1..=100000 {
        let t = Instant::now();
        for n in 1..=2 {
            q.enqueue(MatchRequest {
                mode: 1,
                members: vec![((1, 1, n), n as u16)],
            })
            .await?;
        }
        assert_eq!(q.poll(1, room)?.expect("complete team").members.len(), 2);
        q.close(room)?;
        times.push(t.elapsed());
    }
    report("matches", times, start);

    // Queue everyone before timing placement. Check exact FIFO membership.
    for user in 1..=8192 {
        q.enqueue(MatchRequest {
            mode: 1,
            members: vec![((1, 1, user), 2 - (user % 2) as u16)],
        })
        .await?;
    }
    let mut times = Vec::with_capacity(4096);
    let start = Instant::now();
    for room in 1..=4096 {
        let t = Instant::now();
        let team = q.poll(1, room)?.expect("queued team");
        assert_eq!(team.members, [(1, 1, 2 * room - 1), (1, 1, 2 * room)]);
        q.close(room)?;
        times.push(t.elapsed());
    }
    report("queued", times, start);

    let bank = Arc::new(Bank::memory());
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    for user in 1..=4 {
        let bank = bank.clone();
        tasks.spawn(async move {
            let mut times = Vec::new();
            let mut busy = 0u32;
            for n in 0..5000 {
                let id = format!("perf-{user}-{n}");
                let t = Instant::now();
                loop {
                    match bank.credit((1, 1, user), 1, 1, &id, "sample").await {
                        Ok(_) => break,
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock && busy < 5000 => {
                            busy += 1;
                            tokio::task::yield_now().await;
                        }
                        Err(e) => return Err(e),
                    }
                }
                times.push(t.elapsed());
            }
            io::Result::Ok((times, busy))
        });
    }
    let mut times = Vec::new();
    let mut retries = 0;
    while let Some(t) = tasks.join_next().await {
        let (samples, busy) = t??;
        times.extend(samples);
        retries += busy;
    }
    report("credits", times, start);
    for user in 1..=4 {
        assert_eq!(bank.balance((1, 1, user), 1).await?, 5000);
    }
    let queue = MemoryOutbox::with_capacity(20000)?;
    let start = Instant::now();
    while bank.flush_one(&queue).await? {}
    let pending = queue.stats().await?.pending;
    assert_eq!(pending, 20000);
    while let Some(lease) = queue.claim("perf", Duration::from_secs(5)).await? {
        assert!(queue.ack(&lease).await?);
    }
    assert_eq!(queue.stats().await?.pending, 0);
    println!(
        "busy_retries={retries} pending={pending}->0 publish_and_ack={:?}",
        start.elapsed()
    );
    Ok(())
}
