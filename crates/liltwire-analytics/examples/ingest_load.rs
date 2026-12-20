//! Concurrent nonblocking producers and a single JSONL exporter.
//! The sink discards serialized bytes, isolating queue and encoding cost.
use liltwire_analytics::{JsonLines, Name, Observation, Stats, channel};
use std::{
    io,
    sync::{Arc, Barrier},
    thread,
    time::Instant,
};

fn run(producers: usize, events: usize, capacity: usize) -> io::Result<Stats> {
    if !(1..=64).contains(&producers) || events == 0 || events > 10_000_000 / producers {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let (collector, worker) = channel(capacity, [7; 32])?;
    let consumer = thread::spawn(move || worker.run(&mut JsonLines(io::sink())));
    let ready = Arc::new(Barrier::new(producers + 1));
    let mut handles = Vec::new();
    for id in 1..=producers as u64 {
        let sender = collector.clone();
        let gate = ready.clone();
        handles.push(thread::spawn(move || {
            gate.wait();
            let mut posted = 0;
            for seq in 0..events {
                posted += usize::from(sender.collect(Observation {
                    name: Name::LevelEnter,
                    version: 1,
                    player: (1, 1, id),
                    session: id,
                    fields: &[("level", 1)],
                    occurred_at: seq as u64,
                })?);
            }
            io::Result::Ok(posted)
        }));
    }
    drop(collector);
    let start = Instant::now();
    ready.wait();
    let mut posted = 0;
    for task in handles {
        posted += task.join().unwrap()?;
    }
    let enqueue = start.elapsed();
    let stats = consumer.join().unwrap();
    let total = start.elapsed();
    let attempts = producers * events;
    assert_eq!(stats.accepted as usize, posted);
    assert_eq!(stats.exported, stats.accepted);
    assert_eq!(stats.dropped as usize + posted, attempts);
    assert_eq!((stats.rejected, stats.failed_export), (0, 0));
    println!(
        "attempts={attempts} capacity={capacity} accepted={posted} dropped={} drop_pct={:.2} attempts_per_second={:.0} exported_per_second={:.0} drain={:?}",
        stats.dropped,
        100. * stats.dropped as f64 / attempts as f64,
        attempts as f64 / enqueue.as_secs_f64(),
        posted as f64 / total.as_secs_f64(),
        total - enqueue
    );
    Ok(stats)
}

fn main() -> io::Result<()> {
    let args = std::env::args()
        .skip(1)
        .map(|s| s.parse::<usize>().map_err(|_| io::ErrorKind::InvalidInput))
        .collect::<Result<Vec<_>, _>>()?;
    let (p, n, c) = match args.as_slice() {
        [] => (4, 50000, 1024),
        &[p, n, c] => (p, n, c),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ingest_load [producers events_per_producer capacity]",
            ));
        }
    };
    run(p, n, c).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_accounting_and_bounds() -> io::Result<()> {
        assert!(run(0, 10, 1).is_err());
        assert!(run(2, usize::MAX, 1).is_err());
        assert!(run(1, 1, 0).is_err());
        assert_eq!(run(4, 50, 200)?.exported, 200);
        run(4, 500, 1)?;
        Ok(())
    }
}
