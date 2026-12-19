//! Replay a lost delta over two simulated links using actual encoded frames.
use liltwire_game::{
    net_sim::{NetSimConfig, SendOutcome, SimulatedLink},
    netcode::{Apply, History, Replica},
};
use std::{collections::BTreeMap, error::Error, time::Duration};

fn main() -> Result<(), Box<dyn Error>> {
    let mut history = History::new(1, 4, 2, 3)?;
    let mut replica = Replica::<u64>::new(1, 2)?;
    let mut updates = SimulatedLink::new(NetSimConfig {
        seed: 0,
        latency: Duration::from_millis(20),
        loss_rate: 0.15,
        ..Default::default()
    })?;
    let mut acknowledgements = SimulatedLink::new(NetSimConfig {
        seed: 1,
        latency: Duration::from_millis(10),
        ..Default::default()
    })?;
    let mut ack = None;
    for tick in 0..=3 {
        let now = Duration::from_millis(tick * 50);
        for bytes in acknowledgements.receive(now)? {
            ack = Some(u64::from_le_bytes(bytes));
        }
        // Tick 2 moves player 1, tick 3 moves player 2.
        let state = BTreeMap::from([(1, tick.min(2)), (2, tick.saturating_sub(2))]);
        history.record(tick, state)?;
        let frame = history.frame(ack).unwrap();
        let bytes = postcard::to_allocvec(&frame)?;
        let sent = updates.send(now, bytes.len(), bytes)?;
        println!("tick={tick} base={:?} sent={sent:?}", frame.base);
        if tick == 2 {
            assert_eq!(sent, SendOutcome::DroppedByLoss);
        }
        if tick == 3 {
            // The last confirmed base still predates both moves.
            assert_eq!(frame.base, Some(1));
            assert_eq!(frame.entries, [(1, Some(2)), (2, Some(1))]);
        }
        let received_at = now + Duration::from_millis(20);
        for bytes in updates.receive(received_at)? {
            let applied = replica.apply(postcard::from_bytes(&bytes)?)?;
            assert_eq!(applied, Apply::Applied);
            let reply = replica.tick().unwrap().to_le_bytes();
            acknowledgements.send(received_at, reply.len(), reply)?;
        }
    }
    assert_eq!(replica.tick(), Some(3));
    assert_eq!(replica.state(), history.at(3, 3).unwrap());
    assert_eq!(
        acknowledgements.receive(Duration::from_millis(180))?,
        [3_u64.to_le_bytes()]
    );
    Ok(())
}
