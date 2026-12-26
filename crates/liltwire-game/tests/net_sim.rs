use liltwire_game::net_sim::{NetSimConfig, SendOutcome, SimulatedLink};
use std::{io, time::Duration};

const ZERO: Duration = Duration::ZERO;
const MS: Duration = Duration::from_millis(1);

#[test]
fn latency_preserves_fifo_for_ties_and_time_cannot_regress() -> io::Result<()> {
    let mut link = SimulatedLink::new(NetSimConfig {
        latency: 50 * MS,
        ..Default::default()
    })?;
    assert_eq!(link.next_delivery(), None);
    for id in 1..=3 {
        assert_eq!(link.send(MS, 8, id)?, SendOutcome::Queued);
    }
    assert_eq!(link.next_delivery(), Some(51 * MS));
    assert!(link.receive(50 * MS)?.is_empty());
    assert!(link.send(49 * MS, 1, 4).is_err());
    assert!(link.receive(MS).is_err());
    assert_eq!(link.receive(51 * MS)?, [1, 2, 3]);
    assert_eq!(link.next_delivery(), None);
    assert!(link.receive(51 * MS)?.is_empty());
    link.send(52 * MS, 8, 4)?;
    link.send(103 * MS, 8, 5)?;
    assert_eq!(link.next_delivery(), Some(103 * MS));
    assert_eq!(link.receive(103 * MS)?, [4]);
    Ok(())
}

#[test]
fn packet_and_byte_pressure_drop_new_arrivals_without_delaying_the_next_send() -> io::Result<()> {
    let mut link = SimulatedLink::new(NetSimConfig {
        bytes_per_second: Some(1000),
        max_packets: 2,
        max_bytes: 10,
        ..Default::default()
    })?;
    assert_eq!(link.send(ZERO, 7, 'a')?, SendOutcome::Queued);
    assert_eq!(link.send(MS, 4, 'b')?, SendOutcome::DroppedByCapacity);
    assert_eq!(
        link.send(MS, usize::MAX, 'c')?,
        SendOutcome::DroppedByCapacity
    );
    assert_eq!(link.send(MS, 2, 'd')?, SendOutcome::Queued);
    assert_eq!(link.send(MS, 1, 'e')?, SendOutcome::DroppedByCapacity);
    assert!(link.receive(6 * MS)?.is_empty());
    assert_eq!(link.receive(7 * MS)?, ['a']);
    assert_eq!(link.send(7 * MS, 8, 'f')?, SendOutcome::Queued);
    assert_eq!(link.receive(9 * MS)?, ['d']);
    assert_eq!(link.next_delivery(), Some(17 * MS));
    assert_eq!(link.receive(17 * MS)?, ['f']);
    Ok(())
}

#[test]
fn duplicates_consume_bandwidth_and_yield_to_the_original_under_pressure() -> io::Result<()> {
    let mut link = SimulatedLink::new(NetSimConfig {
        duplicate_rate: 1.0,
        bytes_per_second: Some(3),
        max_bytes: 3,
        ..Default::default()
    })?;
    let period = Duration::from_nanos(333_333_334);
    assert_eq!(link.send(ZERO, 1, 1)?, SendOutcome::Duplicated);
    assert_eq!(link.send(ZERO, 1, 2)?, SendOutcome::Queued);
    assert_eq!(link.next_delivery(), Some(period));
    assert_eq!(link.receive(period)?, [1]);
    assert_eq!(link.receive(2 * period)?, [1]);
    assert_eq!(link.receive(3 * period)?, [2]);
    Ok(())
}

#[test]
fn loss_and_reordering_can_be_isolated() -> io::Result<()> {
    let mut lossy = SimulatedLink::new(NetSimConfig {
        loss_rate: 1.0,
        duplicate_rate: 1.0,
        ..Default::default()
    })?;
    assert_eq!(lossy.send(MS, 1, ())?, SendOutcome::DroppedByLoss);
    assert!(lossy.receive(ZERO).is_err());
    assert!(lossy.receive(Duration::MAX)?.is_empty());
    let mut link = SimulatedLink::new(NetSimConfig {
        seed: 3,
        reorder_rate: 0.5,
        reorder_delay: 10 * MS,
        ..Default::default()
    })?;
    link.send(ZERO, 1, 1)?;
    link.send(MS, 1, 2)?;
    assert_eq!(link.receive(MS)?, [2]);
    assert_eq!(link.receive(10 * MS)?, [1]);
    Ok(())
}

#[test]
fn same_seed_replays_the_arrival_schedule() -> io::Result<()> {
    let trace = |seed| -> io::Result<Vec<_>> {
        let mut link = SimulatedLink::new(NetSimConfig {
            seed,
            latency: 2 * MS,
            jitter: 8 * MS,
            loss_rate: 0.2,
            duplicate_rate: 0.4,
            ..Default::default()
        })?;
        for id in 0..100 {
            link.send(ZERO, 1, id)?;
        }
        let mut packets = vec![];
        while let Some(due) = link.next_delivery() {
            assert!((2 * MS..=10 * MS).contains(&due));
            packets.push((due, link.receive(due)?));
        }
        Ok(packets)
    };
    let first = trace(42)?;
    assert!(first.len() > 1);
    assert_eq!(first, trace(42)?);
    assert_ne!(first, trace(43)?);
    Ok(())
}

#[test]
fn scheduling_errors_leave_clock_queue_and_bandwidth_untouched() -> io::Result<()> {
    let mut link = SimulatedLink::new(NetSimConfig {
        max_packets: 2,
        bytes_per_second: Some(1000),
        duplicate_rate: 1.0,
        ..Default::default()
    })?;
    assert!(link.send(Duration::MAX, 0, 0).is_err());
    // Only the first copy would fit in the remaining time.
    assert!(link.send(Duration::MAX - MS, 1, 1).is_err());
    assert_eq!(link.next_delivery(), None);
    assert_eq!(link.send(ZERO, 1, 2)?, SendOutcome::Duplicated);
    assert_eq!(link.receive(2 * MS)?, [2, 2]);
    let mut last = SimulatedLink::new(NetSimConfig {
        latency: Duration::MAX,
        ..Default::default()
    })?;
    assert!(last.send(MS, 1, 1).is_err());
    last.send(ZERO, 1, 2)?;
    assert_eq!(last.receive(Duration::MAX)?, [2]);
    Ok(())
}

#[test]
fn invalid_limits_and_probabilities_are_rejected() {
    let base = NetSimConfig::default();
    for config in [
        NetSimConfig {
            loss_rate: f64::NAN,
            ..base
        },
        NetSimConfig {
            duplicate_rate: -0.1,
            ..base
        },
        NetSimConfig {
            reorder_rate: 1.1,
            ..base
        },
        NetSimConfig {
            bytes_per_second: Some(0),
            ..base
        },
        NetSimConfig {
            max_packets: 0,
            ..base
        },
        NetSimConfig {
            max_bytes: 0,
            ..base
        },
    ] {
        assert!(SimulatedLink::<()>::new(config).is_err());
    }
}

#[test]
fn mobile_matrix_reorders_encoded_frames_and_converges_after_outage() -> io::Result<()> {
    use liltwire_game::netcode::{History, Replica};
    use std::collections::BTreeMap;
    for (delay, loss, jitter) in [
        (5, 0., 1),
        (30, 0.005, 10),
        (50, 0.01, 15),
        (100, 0.03, 30),
        (300, 0.1, 100),
        (800, 0.3, 300),
    ] {
        let mut link = SimulatedLink::<Vec<u8>>::new(NetSimConfig {
            seed: 17,
            latency: MS * delay,
            loss_rate: loss,
            jitter: MS * jitter,
            duplicate_rate: 0.05,
            reorder_rate: 0.1,
            reorder_delay: MS * 90,
            ..Default::default()
        })?;
        let mut history = History::new(1, 64, 2, 32)?;
        let mut view = Replica::<u64>::new(1, 2)?;
        let mut drops = 0;
        for tick in 1..=600u64 {
            let now = MS * (tick as u32 * 20);
            for packet in link.receive(now)? {
                let prior = view.tick();
                view.apply(
                    postcard::from_bytes::<liltwire_game::netcode::Frame<u64>>(&packet).unwrap(),
                )?;
                assert!(view.tick() >= prior);
                if let Some(t) = view.tick() {
                    assert_eq!(view.state()[&1], t);
                }
            }
            history.record(tick, BTreeMap::from([(1, tick)]))?;
            // No transmissions for five seconds while the client is suspended.
            if (201..451).contains(&tick) {
                continue;
            }
            let frame = history.frame(view.tick()).unwrap();
            if tick == 451 {
                assert!(frame.base.is_none());
            }
            let data = postcard::to_allocvec(&frame).unwrap();
            match link.send(now, data.len(), data)? {
                SendOutcome::DroppedByLoss => drops += 1,
                SendOutcome::DroppedByCapacity => panic!("test queue overflow"),
                _ => {}
            }
        }
        assert!(view.tick().is_some_and(|t| t >= 451));
        if loss >= 0.03 {
            assert!(drops > 0);
        }
        // The new route delivers a full resync. Late frames from the old
        // network must never roll the resumed player back.
        view.apply(history.frame(None).unwrap())?;
        for packet in link.receive(Duration::from_secs(20))? {
            view.apply(postcard::from_bytes(&packet).unwrap())?;
        }
        assert_eq!(view.state(), history.at(600, 600).unwrap());
        println!(
            "latency_ms={delay} jitter_ms={jitter} loss={loss} dropped={drops} final_tick=600"
        );
    }
    Ok(())
}
