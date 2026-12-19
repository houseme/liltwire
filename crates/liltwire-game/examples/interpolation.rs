//! Echo a prediction key in the owner's view and interpolate a remote entity.
use liltwire_game::netcode::{Apply, History, Interpolation, PredictedEntities, Replica};
use std::{collections::BTreeMap, io, time::Duration};

fn main() -> io::Result<()> {
    let mut predicted = PredictedEntities::new(7, 8, 5)?;
    predicted.advance_to(10)?;
    let key = predicted.register(-1_i64)?;
    let period = Duration::from_millis(20);
    let mut remote = Interpolation::new(4, period, 1, 3)?;
    let mut history = History::new(7, 4, 2, 4)?;
    let mut replica = Replica::new(7, 2)?;
    for (tick, x, arrival) in [(10, 0_i32, Duration::ZERO), (12, 20, period * 2)] {
        // The server has authorized the spawn. Echo the key only to its owner.
        history.record(
            tick,
            BTreeMap::from([(42, (1, Some(key))), (50, (x, None))]),
        )?;
        let frame = history.frame(replica.tick()).unwrap();
        assert_eq!(replica.apply(frame)?, Apply::Applied);

        let tick = replica.tick().unwrap();
        assert!(predicted.advance_to(tick)?.is_empty());
        let key = replica.state()[&42].1.unwrap();
        if let Some(entity) = predicted.resolve(key, 42)? {
            println!(
                "temporary={} authoritative={}",
                entity.temporary, entity.authoritative
            );
        }
        remote.insert(tick, replica.state()[&50].0, arrival)?;
    }
    // Render at 12.5 minus one tick of delay, between the two snapshots.
    let sample = remote.sample(12, 0.5)?.unwrap();
    let x = f64::from(*sample.previous) + f64::from(sample.next - sample.previous) * sample.alpha;
    assert_eq!(x, 15.0);
    println!("x={x}");
    Ok(())
}
