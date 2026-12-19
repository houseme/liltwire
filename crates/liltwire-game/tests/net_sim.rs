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
