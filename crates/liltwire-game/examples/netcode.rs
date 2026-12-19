//! Two predicted steps, an authoritative collision and a delayed hit test.
use liltwire_game::netcode::{Apply, History, Prediction, Replica};
use std::{collections::BTreeMap, io};

fn main() -> io::Result<()> {
    let mut history = History::new(1, 4, 8, 3)?;
    let mut view = Replica::new(1, 8)?;
    let mut positions = BTreeMap::from([(1, (0, 0)), (2, (3, 4))]);
    history.record(0, positions.clone())?;
    view.apply(history.frame(None).unwrap())?;
    let mut local = Prediction::new(
        1,
        0,
        0,
        view.state()[&1],
        8,
        |pos: &mut (i32, i32), dx: &i32| {
            pos.0 = pos.0.saturating_add(*dx);
        },
    )?;
    let first = local.predict(2)?;
    local.predict(1)?;
    assert_eq!(local.state(), &(3, 0));

    // Server clipped the first move. The second has not yet been applied.
    positions.insert(1, (1, 0));
    history.record(1, positions)?;
    let packet = history.frame(view.tick()).unwrap();
    assert_eq!(packet.entries.len(), 1);
    if view.apply(packet)? == Apply::NeedFull {
        view.apply(history.frame(None).unwrap())?;
    }
    let count = local.reconcile(1, view.tick().unwrap(), first, view.state()[&1])?;
    assert_eq!(local.state(), &(2, 0));
    println!("replayed={count} corrected={:?}", local.state());

    // The server has verified the claimed tick is within the rewind window.
    assert_eq!(history.in_range(1, 0, 1, 2, 5), Some(true));
    assert_eq!(history.in_range(5, 0, 1, 2, 5), None);
    println!("tick 0 hit accepted at tick 1 and expired by tick 5");
    Ok(())
}
