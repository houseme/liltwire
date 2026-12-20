use liltwire_analytics::*;
use std::io;
fn observation<'a>(name: Name, version: u16, fields: &'a [(&'a str, u32)]) -> Observation<'a> {
    Observation {
        player: (1, 2, 3),
        session: 91,
        name,
        version,
        fields,
        occurred_at: 10,
    }
}
#[derive(Default)]
struct Buffer(Vec<AnalyticsEvent>);
impl Exporter for Buffer {
    fn export(&mut self, batch: &[AnalyticsEvent]) -> io::Result<()> {
        self.0.extend_from_slice(batch);
        Ok(())
    }
}
#[test]
fn rejects_unknown_fields_and_drops_excess() -> io::Result<()> {
    let (collector, worker) = channel(2, [5; 32])?;
    for name in [
        "password",
        "ticket",
        "chat",
        "position",
        "other",
        "completed",
    ] {
        assert!(
            collector
                .collect(observation(Name::LevelEnter, 1, &[("level", 2), (name, 1)]))
                .is_err()
        );
    }
    let entry = || observation(Name::LevelEnter, 1, &[("level", 2)]);
    assert!(collector.collect(entry())?);
    assert!(collector.collect(observation(
        Name::LevelExit,
        2,
        &[("level", 2), ("duration_ms", 30), ("completed", 1)]
    ))?);
    assert!(!collector.collect(entry())?);
    assert_eq!(collector.stats().dropped, 1);
    drop(collector);
    let mut buffer = Buffer::default();
    assert_eq!(worker.run(&mut buffer).exported, 2);
    let m = aggregate(&buffer.0, 2, 10..11);
    assert_eq!(
        (m.players, m.entered_then_exited, m.total_ms, m.completed),
        (1, 1, 30, 1)
    );
    assert_eq!(aggregate(&buffer.0, 2, 0..10).enters, 0);
    let mut sink = JsonLines(Vec::new());
    sink.export(&buffer.0)?;
    let mut again = JsonLines(Vec::new());
    again.export(&buffer.0)?;
    assert_eq!(sink.0, again.0);
    let text = String::from_utf8(sink.0).unwrap();
    assert_eq!(text.lines().count(), 2);
    assert!(text.contains("\"completed\":null") && text.contains("\"completed\":true"));
    assert!(!text.contains("\"player\":"));
    Ok(())
}

#[test]
fn retention_distinguishes_realms_and_covers_exact_boundaries() -> io::Result<()> {
    let (collector, worker) = channel(10, [7; 32])?;
    for (realm, at) in [(1, 1), (1, 2), (1, 10), (2, 1), (2, 20)] {
        let mut event = observation(Name::LevelEnter, 2, &[("level", 5)]);
        event.player.1 = realm;
        event.occurred_at = at;
        collector.collect(event)?;
    }
    drop(collector);
    let mut buffer = Buffer::default();
    worker.run(&mut buffer);
    assert_eq!(retention(&buffer.0, 0..10, 10..20)?, (2, 1));
    assert!(retention(&buffer.0, 0..11, 10..20).is_err());
    Ok(())
}

#[test]
fn failed_batch_is_counted_and_the_worker_keeps_draining() -> io::Result<()> {
    struct FailFirst(bool);
    impl Exporter for FailFirst {
        fn export(&mut self, _: &[AnalyticsEvent]) -> io::Result<()> {
            if std::mem::take(&mut self.0) {
                Err(io::ErrorKind::BrokenPipe.into())
            } else {
                Ok(())
            }
        }
    }
    let (c, w) = channel(300, [6; 32])?;
    for _ in 0..300 {
        assert!(c.collect(observation(Name::LevelEnter, 1, &[("level", 1)]))?);
    }
    drop(c);
    let stats = w.run(&mut FailFirst(true));
    assert_eq!(stats.failed_export, 256);
    assert_eq!(stats.exported, 44);
    assert_eq!(stats.dropped, 0);
    Ok(())
}
