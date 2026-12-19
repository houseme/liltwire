use liltwire_game::{
    FixedStepClock,
    netcode::{Input, InputAck, InputPacket, InputReceiver, InputSender, TickProbe, TickResponse},
};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};

fn input(sequence: u64, target_tick: u64) -> Input<u64> {
    Input {
        sequence,
        target_tick,
        value: sequence,
    }
}

#[test]
fn loss_reordering_and_lost_ack_do_not_repeat_inputs() -> io::Result<()> {
    let mut tx = InputSender::new(9, 0, 4, 2)?;
    let mut rx = InputReceiver::new(9, 0, 4, 0, 8)?;
    assert!(tx.packet().is_none());
    for i in 1..=4 {
        assert_eq!(tx.record(10 + i, i)?, i);
    }
    assert_eq!(tx.record(15, 5).unwrap_err().kind(), ErrorKind::WouldBlock);

    // Packets 1–3 were lost. Include the oldest gap even under pressure.
    let packet = tx.packet().unwrap();
    assert_eq!(packet.inputs, [input(1, 11), input(4, 14)]);
    let bytes = postcard::to_allocvec(&packet).unwrap();
    let first = rx.receive(
        10,
        postcard::from_bytes::<InputPacket<u64>>(&bytes).unwrap(),
    )?;
    assert_eq!(first.accepted, packet.inputs);
    assert_eq!(first.ack.sequence, 1);
    let retry = rx.receive(11, packet.clone())?;
    assert!(retry.accepted.is_empty());
    assert_eq!(retry.ack, first.ack);
    tx.acknowledge(retry.ack)?;
    let second = rx.receive(11, tx.packet().unwrap())?;
    assert_eq!(second.accepted, [input(2, 12)]);
    assert_eq!(second.ack.sequence, 2);
    tx.acknowledge(second.ack)?;
    let third = rx.receive(12, tx.packet().unwrap())?;
    assert_eq!(third.accepted, [input(3, 13)]);
    assert_eq!(third.ack.sequence, 4);
    tx.acknowledge(third.ack)?;
    tx.acknowledge(first.ack)?;
    assert!(tx.packet().is_none());
    assert_eq!(rx.receive(50, packet)?.ack, third.ack);
    Ok(())
}

#[test]
fn arbitrary_overlaps_match_a_receipt_bitmap() -> io::Result<()> {
    let inputs = |mask: u32| {
        (0..5)
            .filter(|i| mask & (1 << i) != 0)
            .map(|i| input(1 + i, 10))
            .collect::<Vec<_>>()
    };
    for first in 1..32 {
        for second in 1..32 {
            let mut rx = InputReceiver::new(2, 0, 5, 0, 0)?;
            let mut seen = 0_u32;
            for mask in [first, second, 31] {
                let packet = InputPacket {
                    epoch: 2,
                    inputs: inputs(mask),
                };
                let received = rx.receive(10, packet)?;
                assert_eq!(received.accepted, inputs(mask & !seen));
                seen |= mask;
                assert_eq!(received.ack.sequence, u64::from(seen.trailing_ones()));
            }
        }
    }
    Ok(())
}

#[test]
fn invalid_packet_cannot_partially_advance_the_stream() -> io::Result<()> {
    let mut rx = InputReceiver::new(5, 0, 3, 1, 2)?;
    let packet = |inputs| InputPacket { epoch: 5, inputs };
    for bad in [
        InputPacket {
            epoch: 4,
            inputs: vec![input(1, 10)],
        },
        packet(vec![]),
        packet(vec![input(0, 10)]),
        packet(vec![input(1, 0)]),
        packet(vec![input(1, 10), input(2, 13)]),
        packet(vec![input(1, 10), input(4, 10)]),
        packet(vec![input(1, 10), input(1, 11)]),
        packet(vec![input(2, 10), input(1, 10)]),
        packet(vec![input(1, 10); 4]),
    ] {
        assert_eq!(
            rx.receive(10, bad).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    let later = rx.receive(10, packet(vec![input(3, 12)]))?;
    assert_eq!(later.ack.sequence, 0);
    assert_eq!(later.accepted, [input(3, 12)]);
    // An expired gap closes without admitting late gameplay.
    let recovered = rx.receive(10, packet(vec![input(1, 8), input(2, 9)]))?;
    assert_eq!(recovered.expired, 1);
    assert_eq!(recovered.accepted, [input(2, 9)]);
    assert_eq!(recovered.ack.sequence, 3);
    Ok(())
}

#[test]
fn invalid_limits_wrong_epochs_and_end_of_sequence() -> io::Result<()> {
    for (epoch, capacity, limit) in [(0, 1, 1), (1, 0, 1), (1, 1, 0), (1, 1, 2)] {
        assert!(InputSender::<()>::new(epoch, 0, capacity, limit).is_err());
    }
    assert!(InputReceiver::new(1, 0, 0, 0, 0).is_err());
    assert!(InputReceiver::new(0, 0, 1, 0, 0).is_err());
    let mut tx = InputSender::new(2, u64::MAX - 2, 2, 2)?;
    assert!(tx.record(0, ()).is_err());
    tx.record(u64::MAX, ())?;
    for ack in [
        InputAck {
            epoch: 1,
            sequence: u64::MAX - 1,
        },
        InputAck {
            epoch: 2,
            sequence: u64::MAX,
        },
    ] {
        assert!(tx.acknowledge(ack).is_err());
    }
    assert!(tx.packet().is_some());
    let mut rx = InputReceiver::new(2, u64::MAX - 2, 8, 0, 1)?;
    tx.record(u64::MAX, ())?;
    let result = rx.receive(u64::MAX, tx.packet().unwrap())?;
    assert_eq!(result.ack.sequence, u64::MAX);
    assert_eq!(result.accepted.len(), 2);
    tx.acknowledge(result.ack)?;
    assert!(tx.record(1, ()).is_err());
    assert!(tx.packet().is_none());
    Ok(())
}

#[test]
fn tick_estimate_matches_echo_and_subtracts_server_processing() -> io::Result<()> {
    let ms = Duration::from_millis;
    let period = ms(10);
    let probe = TickProbe {
        sequence: 1,
        client_sent_at: ms(1000),
    };
    let reply = TickResponse {
        probe,
        server_received_at: ms(20),
        server_sent_at: ms(25),
        server_tick: 42,
    };
    let estimate = reply.estimate(probe, ms(1030), period)?;
    assert_eq!(estimate.network_rtt, ms(25));
    assert_eq!(estimate.current_tick, 43);
    assert_eq!(estimate.target_tick, 45);
    assert!(
        reply
            .estimate(
                TickProbe {
                    sequence: 2,
                    ..probe
                },
                ms(1030),
                period
            )
            .is_err()
    );
    assert!(
        reply
            .estimate(
                TickProbe {
                    client_sent_at: ms(998),
                    ..probe
                },
                ms(1030),
                period
            )
            .is_err()
    );
    for (end, period) in [(ms(999), period), (ms(1004), period), (ms(1030), ms(0))] {
        assert!(reply.estimate(probe, end, period).is_err());
    }
    for bad in [
        TickResponse {
            server_sent_at: ms(19),
            ..reply
        },
        TickResponse {
            server_tick: u64::MAX,
            ..reply
        },
    ] {
        assert!(bad.estimate(probe, ms(1030), period).is_err());
    }
    assert!(
        reply
            .estimate(probe, Duration::MAX, Duration::from_nanos(1))
            .is_err()
    );
    Ok(())
}

#[test]
fn catch_up_preserves_fractional_time_and_limits_work() -> io::Result<()> {
    let ms = Duration::from_millis;
    assert!(FixedStepClock::new(0, ms(0), 1).is_err());
    assert!(FixedStepClock::new(0, ms(10), 0).is_err());
    let mut clock = FixedStepClock::new(7, ms(10), 2)?;
    let mut steps = vec![];
    assert_eq!(clock.advance(ms(45), |tick| steps.push(tick))?, 2);
    assert_eq!(clock.backlog(), ms(25));
    assert_eq!(clock.advance(ms(0), |tick| steps.push(tick))?, 2);
    assert_eq!(clock.backlog(), ms(5));
    assert_eq!(clock.advance(ms(2), |_| panic!())?, 0);
    assert_eq!(clock.advance(ms(3), |tick| steps.push(tick))?, 1);
    assert_eq!(steps, [8, 9, 10, 11, 12]);
    assert_eq!(clock.tick(), 12);
    assert_eq!(clock.backlog(), ms(0));

    let mut clock = FixedStepClock::new(u64::MAX - 1, ms(10), 2)?;
    assert_eq!(clock.advance(ms(4), |_| panic!())?, 0);
    for elapsed in [ms(16), Duration::MAX] {
        assert!(clock.advance(elapsed, |_| panic!()).is_err());
        assert_eq!(clock.tick(), u64::MAX - 1);
        assert_eq!(clock.backlog(), ms(4));
    }
    assert_eq!(clock.advance(ms(6), |tick| assert_eq!(tick, u64::MAX))?, 1);
    Ok(())
}
