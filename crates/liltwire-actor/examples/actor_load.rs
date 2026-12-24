//! Concurrent senders sharing one service actor. Verify accepted requests,
//! per-sender ordering, rejected work, response routing and shutdown.
use liltwire_actor::{Actor, ActorConfig, ActorError, Status, spawn};
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};

struct Sequences(Vec<usize>);

impl Actor for Sequences {
    type Message = (usize, usize);
    type Reply = (usize, usize);

    async fn handle(&mut self, (sender, sequence): Self::Message) -> io::Result<Self::Reply> {
        // A rejected request can leave a gap.
        assert!(sequence > self.0[sender]);
        self.0[sender] = sequence;
        Ok((sender, sequence))
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let usage = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "actor_load [senders=32] [rounds=10000] [capacity=64], positive values, at most 256 senders, 5M calls and 65536 slots",
        )
    };
    let mut number = |default: usize| match args.next() {
        Some(s) => s.parse::<usize>().ok().filter(|&v| v > 0).ok_or_else(usage),
        None => Ok(default),
    };
    let senders = number(32)?;
    let rounds = number(10000)?;
    let capacity = number(64)?;
    if args.next().is_some() || senders > 256 || rounds > 5_000_000 / senders || capacity > 65536 {
        return Err(usage());
    }
    let (actor, mut owner) = spawn(
        ActorConfig {
            capacity,
            ..Default::default()
        },
        move || Ok(Sequences(vec![0; senders])),
    )?;
    let gate = Arc::new(Barrier::new(senders + 1));
    let mut tasks = JoinSet::new();
    for sender in 0..senders {
        let gate = gate.clone();
        let service = actor.clone();
        tasks.spawn(async move {
            let mut elapsed = Vec::with_capacity(rounds);
            let mut full = 0;
            gate.wait().await;
            for sequence in 1..=rounds {
                let start = Instant::now();
                match service
                    .ask((sender, sequence), Duration::from_secs(3))
                    .await
                {
                    Ok(echo) => {
                        assert_eq!(echo, (sender, sequence));
                        elapsed.push(start.elapsed());
                    }
                    Err(ActorError::Full) => {
                        full += 1;
                        tokio::task::yield_now().await;
                    }
                    Err(error) => return Err(io::Error::other(error)),
                }
            }
            Ok((elapsed, full))
        });
    }
    let mut samples = Vec::with_capacity(senders * rounds);
    let mut rejected = 0;
    let start = Instant::now();
    gate.wait().await;
    while let Some(task) = tasks.join_next().await {
        let (elapsed, full) = task??;
        samples.extend(elapsed);
        rejected += full;
    }
    let elapsed = start.elapsed();
    owner.shutdown();
    assert_eq!(owner.join().await, Status::Stopped);
    let stats = actor.monitor().stats();
    assert_eq!(samples.len() + rejected, senders * rounds);
    assert_eq!(stats.completed, samples.len() as u64);
    assert_eq!(stats.full, rejected as u64);
    assert_eq!((stats.queued, stats.discarded, stats.failures), (0, 0, 0));
    samples.sort_unstable();
    let percentile = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    println!(
        "completed={} full={} queued={} rate={:.0}/s p50={:?} p95={:?} p99={:?}",
        stats.completed,
        stats.full,
        stats.queued,
        stats.completed as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(95),
        percentile(99)
    );
    Ok(())
}
