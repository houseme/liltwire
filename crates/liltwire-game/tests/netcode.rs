use liltwire_game::netcode::{Apply, Frame, History, Prediction, Replica};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
};

#[test]
fn lost_packet_recovers_from_ack_and_mismatched_base_requests_full() -> io::Result<()> {
    let mut history = History::new(1, 4, 4, 10)?;
    let mut view = Replica::<i32>::new(1, 4)?;
    assert!(history.frame(None).is_none());
    history.record(0, BTreeMap::from([(1, 10), (2, 20), (3, 30), (4, 40)]))?;
    let initial = history.frame(None).unwrap();
    assert_eq!(view.apply(initial.clone())?, Apply::Applied);
    assert!(history.frame(view.tick()).is_none());
    history.record(1, BTreeMap::from([(1, 11), (2, 20), (3, 30), (4, 40)]))?;
    let lost = history.frame(view.tick()).unwrap();
    assert_eq!(lost.entries, [(1, Some(11))]);
    history.record(3, BTreeMap::from([(1, 12), (2, 20), (3, 30), (8, 80)]))?;
    let wrong_base = history.frame(Some(1)).unwrap();
    assert_eq!(view.apply(wrong_base)?, Apply::NeedFull);
    assert_eq!(view.tick(), Some(0));
    assert_eq!(view.state()[&1], 10);
    let update = history.frame(view.tick()).unwrap();
    assert_eq!(update.base, Some(0));
    assert_eq!(update.entries, [(1, Some(12)), (4, None), (8, Some(80))]);
    assert_eq!(view.apply(update.clone())?, Apply::Applied);
    for packet in [initial, lost, update] {
        assert_eq!(view.apply(packet)?, Apply::Stale);
    }
    assert_eq!(view.state(), history.at(3, 3).unwrap());
    history.record(4, view.state().clone())?;
    let unchanged = history.frame(view.tick()).unwrap();
    assert!(unchanged.entries.is_empty());
    assert_eq!(view.apply(unchanged)?, Apply::Applied);
    assert_eq!(view.tick(), Some(4));
    history.record(5, BTreeMap::new())?;
    let reset = history.frame(view.tick()).unwrap();
    assert!(reset.base.is_none());
    assert_eq!(view.apply(reset)?, Apply::Applied);
    assert!(view.state().is_empty());
    Ok(())
}

#[test]
fn invalid_frames_never_partially_change_replica() -> io::Result<()> {
    let mut view = Replica::new(9, 2)?;
    let state = BTreeMap::from([(2, 20), (3, 30)]);
    let full = Frame {
        epoch: 9,
        tick: 5,
        base: None,
        entries: vec![(2, Some(20)), (3, Some(30))],
    };
    let delta = Frame {
        epoch: 9,
        tick: 6,
        base: Some(5),
        entries: vec![(1, Some(10)), (3, None)],
    };
    assert_eq!(view.apply(delta.clone())?, Apply::NeedFull);
    view.apply(full)?;
    for frame in [
        Frame {
            epoch: 8,
            ..delta.clone()
        },
        Frame {
            tick: 6,
            base: Some(6),
            ..delta.clone()
        },
        Frame {
            base: None,
            ..delta.clone()
        },
        Frame {
            entries: vec![(1, Some(42))],
            ..delta.clone()
        },
        Frame {
            entries: vec![(0, Some(42))],
            ..delta.clone()
        },
        Frame {
            entries: vec![(1, None)],
            ..delta.clone()
        },
        Frame {
            entries: vec![(3, None), (2, None)],
            ..delta.clone()
        },
        Frame {
            entries: vec![(2, None), (2, None)],
            ..delta.clone()
        },
        Frame {
            entries: vec![(1, Some(1)), (2, None), (3, None)],
            ..delta.clone()
        },
    ] {
        assert_eq!(
            view.apply(frame).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(view.state(), &state);
        assert_eq!(view.tick(), Some(5));
    }
    view.apply(delta)?;
    assert_eq!(view.state(), &BTreeMap::from([(1, 10), (2, 20)]));
    Ok(())
}

#[test]
fn zero_rewind_window_requires_full_refresh_after_each_new_tick() -> io::Result<()> {
    let mut history = History::new(3, 8, 2, 0)?;
    let mut view = Replica::new(3, 2)?;
    history.record(5, BTreeMap::from([(1, 20)]))?;
    assert_eq!(view.apply(history.frame(None).unwrap())?, Apply::Applied);
    assert!(history.at(5, 5).is_some());
    assert!(history.at(6, 5).is_none());

    // Even an unchanged state needs a full frame when its base has expired.
    history.record(6, view.state().clone())?;
    let frame = history.frame(view.tick()).unwrap();
    assert_eq!(frame.base, None);
    assert_eq!(frame.entries, [(1, Some(20))]);
    assert_eq!(view.apply(frame)?, Apply::Applied);
    assert_eq!(view.tick(), Some(6));
    Ok(())
}

#[test]
fn bounded_history_falls_back_on_count_age_and_clock_extremes() -> io::Result<()> {
    assert!(History::<i32>::new(0, 1, 1, 5).is_err());
    assert!(History::<i32>::new(1, 0, 1, 5).is_err());
    assert!(History::<i32>::new(1, 1, 0, 5).is_err());
    assert!(Replica::<i32>::new(1, 0).is_err());
    let mut history = History::new(11, 2, 1, 5)?;
    for tick in [0, 1, 3] {
        history.record(tick, BTreeMap::from([(1, tick)]))?;
    }
    for (tick, state) in [
        (3, BTreeMap::new()),
        (2, BTreeMap::new()),
        (4, BTreeMap::from([(0, 1)])),
        (5, BTreeMap::from([(1, 1), (2, 2)])),
    ] {
        assert!(history.record(tick, state).is_err());
    }
    assert!(history.frame(Some(0)).unwrap().base.is_none());
    assert_eq!(history.frame(Some(1)).unwrap().base, Some(1));
    history.record(9, BTreeMap::from([(1, 9)]))?;
    assert!(history.frame(Some(3)).unwrap().base.is_none());
    history.record(u64::MAX, BTreeMap::new())?;
    assert!(history.at(u64::MAX, 9).is_none());
    assert!(history.at(u64::MAX, u64::MAX).is_some());
    assert!(history.record(0, BTreeMap::new()).is_err());
    Ok(())
}

#[test]
fn authoritative_rewind_never_clamps_future_missing_or_expired_steps() -> io::Result<()> {
    let mut history = History::new(42, 4, 2, 5)?;
    history.record(7, BTreeMap::from([(1, (0, 0)), (2, (3, 4))]))?;
    history.record(9, BTreeMap::from([(1, (7, 9)), (2, (0, 0))]))?;
    assert_eq!(history.in_range(12, 7, 1, 2, 5), Some(true));
    assert_eq!(history.in_range(12, 7, 1, 2, 4), Some(false));
    assert_eq!(history.in_range(12, 9, 1, 2, 5), Some(false));
    assert_eq!(history.in_range(12, 8, 1, 2, 5), None);
    assert_eq!(history.in_range(13, 7, 1, 2, 5), None);
    assert_eq!(history.in_range(8, 9, 1, 2, 5), None);
    assert_eq!(history.in_range(12, 9, 1, 99, 5), None);
    history.record(
        13,
        BTreeMap::from([(1, (i32::MIN, i32::MIN)), (2, (i32::MAX, i32::MAX))]),
    )?;
    assert_eq!(history.in_range(13, 13, 1, 2, u32::MAX), Some(false));
    history.record(14, BTreeMap::from([(1, (i32::MIN, 0)), (2, (i32::MAX, 0))]))?;
    assert_eq!(history.in_range(14, 14, 1, 2, u32::MAX), Some(true));
    Ok(())
}

#[test]
fn prediction_replays_inputs_in_order_and_rejects_regressions() -> io::Result<()> {
    let mut client = Prediction::new(7, 10, 5, 1, 3, |n: &mut u32, digit: &u32| {
        *n = *n * 10 + *digit
    })?;
    for (digit, seq) in [(2, 6), (3, 7), (4, 8)] {
        assert_eq!(client.predict(digit)?, seq);
    }
    assert_eq!(client.predict(5).unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(*client.state(), 1234);
    assert_eq!(client.reconcile(7, 11, 6, 9)?, 2);
    assert_eq!(*client.state(), 934);
    for (epoch, tick, seq) in [(7, 10, 6), (7, 11, 8), (6, 12, 8), (7, 12, 5), (7, 12, 9)] {
        assert!(client.reconcile(epoch, tick, seq, 99).is_err());
        assert_eq!(*client.state(), 934);
        assert_eq!(client.pending().collect::<Vec<_>>(), [(7, &3), (8, &4)]);
    }
    assert_eq!(client.reconcile(7, 12, 6, 8)?, 2);
    assert_eq!(*client.state(), 834);
    assert_eq!(client.predict(5)?, 9);
    assert_eq!(client.reconcile(7, 14, 9, 101)?, 0);
    assert_eq!(*client.state(), 101);
    assert_eq!(client.pending().len(), 0);
    Ok(())
}

#[test]
fn prediction_rejects_invalid_capacity_and_sequence_wrap() -> io::Result<()> {
    assert!(Prediction::new(1, 0, 0, (), 0, |_, _: &()| {}).is_err());
    let mut p = Prediction::new(1, 0, u64::MAX - 1, 0, 2, |x, v: &i32| *x += v)?;
    assert_eq!(p.predict(1)?, u64::MAX);
    assert!(p.predict(5).is_err());
    assert_eq!(*p.state(), 1);
    Ok(())
}

#[test]
fn postcard_round_trip_reconstructs_every_pair_of_small_rosters() -> io::Result<()> {
    // Every pair of five-entity bit masks exercises interleaved inserts,
    // changes, unchanged entries, tombstones and replacement at capacity.
    let roster = |mask: u64, tick: u64| -> BTreeMap<u64, u64> {
        (1..=5)
            .filter(|id| mask & (1 << (id - 1)) != 0)
            .map(|id| (id, id + tick * (id % 2)))
            .collect()
    };
    for previous in 0..32 {
        for current in 0..32 {
            let mut history = History::new(1, 2, 5, 1)?;
            let mut replica = Replica::new(1, 5)?;
            history.record(0, roster(previous, 0))?;
            replica.apply(history.frame(None).unwrap())?;
            let expected = roster(current, 1);
            history.record(1, expected.clone())?;
            let frame = history.frame(replica.tick()).unwrap();
            let bytes = postcard::to_allocvec(&frame).unwrap();
            assert_eq!(
                bytes,
                postcard::to_allocvec(&history.frame(replica.tick()).unwrap()).unwrap()
            );
            assert!(frame.entries.len() <= expected.len());
            assert_eq!(
                replica.apply(postcard::from_bytes(&bytes).unwrap())?,
                Apply::Applied
            );
            assert_eq!(replica.state(), &expected);
        }
    }
    Ok(())
}

fn update(tick: u64, base: Option<u64>) -> Frame<u64> {
    Frame {
        epoch: 1,
        tick,
        base,
        entries: vec![(1, Some(tick))],
    }
}

#[test]
fn buffered_chains_reconstruct_every_arrival_order() -> io::Result<()> {
    use liltwire_game::netcode::BufferedReplica;
    let frames = [
        update(0, None),
        update(2, Some(0)),
        update(4, Some(2)),
        update(9, Some(4)),
    ];
    for a in 0..4 {
        for b in (0..4).filter(|i| *i != a) {
            for c in (0..4).filter(|i| *i != a && *i != b) {
                let mut view = BufferedReplica::new(1, 2, 3)?;
                for i in [a, b, c, 6 - a - b - c] {
                    let old = view.replica().tick();
                    let result = view.push(frames[i].clone())?;
                    assert_ne!(result, Some(Apply::NeedFull));
                    if result.is_none() {
                        assert_eq!(view.replica().tick(), old);
                    }
                    let count = view.pending_len();
                    view.push(frames[i].clone())?;
                    assert_eq!(view.pending_len(), count);
                }
                assert_eq!(view.replica().tick(), Some(9));
                assert_eq!(view.stats().applied, 4);
                assert_eq!(view.stats().full, 1);
                assert_eq!(view.stats().resyncs, 0);
                assert_eq!(view.replica().state()[&1], 9);
                assert_eq!(view.pending_len(), 0);
            }
        }
    }
    Ok(())
}

#[test]
fn buffered_gaps_and_superseded_bases_recover_with_bounded_memory() -> io::Result<()> {
    use liltwire_game::netcode::BufferedReplica;
    assert!(BufferedReplica::<u64>::new(1, 1, 0).is_err());
    let mut view = BufferedReplica::new(1, 1, 1)?;
    assert_eq!(view.push(update(0, None))?, Some(Apply::Applied));
    assert_eq!(view.push(update(3, Some(2)))?, None);
    assert_eq!(view.push(update(4, Some(2)))?, None);
    assert_eq!(view.pending_len(), 1);
    assert_eq!(view.push(update(2, Some(0)))?, Some(Apply::Applied));
    assert_eq!(view.replica().tick(), Some(4));
    assert_eq!(view.push(update(8, Some(6)))?, None);
    assert_eq!(view.push(update(9, Some(8)))?, Some(Apply::NeedFull));
    assert_eq!(view.pending_len(), 0);
    assert_eq!(view.replica().tick(), Some(4));
    view.push(update(11, Some(10)))?;
    assert_eq!(view.push(update(12, None))?, Some(Apply::Applied));
    assert_eq!(view.pending_len(), 0);
    assert_eq!(view.push(update(11, Some(10)))?, Some(Apply::Stale));
    view.push(update(19, Some(14)))?;
    assert_eq!(view.push(update(15, Some(12)))?, Some(Apply::NeedFull));
    assert_eq!(view.replica().tick(), Some(15));
    assert_eq!(view.push(update(20, None))?, Some(Apply::Applied));
    view.push(update(22, Some(21)))?;
    view.discard_pending();
    view.push(update(21, None))?;
    assert_eq!(view.replica().tick(), Some(21));
    assert_eq!(view.stats().resyncs, 2);
    assert_eq!(view.stats().overflows, 1);
    Ok(())
}

#[test]
fn buffered_frames_are_validated_before_storage_and_again_at_their_base() -> io::Result<()> {
    use liltwire_game::netcode::BufferedReplica;
    let mut view = BufferedReplica::new(1, 2, 3)?;
    let delta = update(4, Some(3));
    for bad in [
        Frame {
            epoch: 2,
            ..delta.clone()
        },
        Frame {
            base: Some(4),
            ..delta.clone()
        },
        Frame {
            entries: vec![(0, None)],
            ..delta.clone()
        },
        Frame {
            entries: vec![(2, None), (2, None)],
            ..delta.clone()
        },
        Frame {
            entries: vec![(1, None), (2, None), (3, None)],
            ..delta.clone()
        },
    ] {
        assert_eq!(view.push(bad).unwrap_err().kind(), ErrorKind::InvalidData);
        assert_eq!(view.pending_len(), 0);
    }
    view.push(Frame {
        entries: vec![(1, Some(99)), (2, None)],
        ..delta
    })?;
    view.push(update(5, Some(4)))?;
    assert_eq!(
        view.push(update(3, None)).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(view.replica().state(), &BTreeMap::from([(1, 3)]));
    assert_eq!(view.replica().tick(), Some(3));
    assert_eq!(view.pending_len(), 0);
    Ok(())
}
