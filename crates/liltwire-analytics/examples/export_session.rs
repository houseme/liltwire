//! Drain sanitized JSON Lines.
use liltwire_analytics::{JsonLines, Name, Observation, channel};
fn main() -> std::io::Result<()> {
    // Only a local fixture. Deployed exporters need a protected key.
    let (collector, worker) = channel(8, [7; 32])?;
    let output = std::thread::spawn(move || {
        let mut sink = JsonLines(Vec::new());
        let stats = worker.run(&mut sink);
        (stats, sink.0)
    });
    assert!(collector.collect(Observation {
        player: (1, 2, 3),
        session: 8,
        name: Name::LevelEnter,
        version: 1,
        fields: &[("level", 4)],
        occurred_at: 60
    })?);
    // The last producer closes the queue. Join after dropping it.
    drop(collector);
    let (stats, bytes) = output.join().unwrap();
    assert_eq!(stats.exported, 1);
    print!("{}", String::from_utf8(bytes).unwrap());
    Ok(())
}
