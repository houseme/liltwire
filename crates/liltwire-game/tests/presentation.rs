use liltwire_game::netcode::{Interpolation, PredictedEntities};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};

const PERIOD: Duration = Duration::from_millis(10);

#[test]
fn late_samples_fill_gaps_without_overwriting_or_extrapolating() -> io::Result<()> {
    let mut buffer = Interpolation::new(3, PERIOD, 1, 1)?;
    assert!(buffer.sample(0, 0.5)?.is_none());
    assert!(buffer.insert(10, String::from("a"), Duration::ZERO)?);
    assert!(buffer.insert(13, String::from("d"), PERIOD * 3)?);
    let sample = buffer.sample(12, 0.5)?.unwrap();
    assert_eq!(sample.alpha, 0.5);
    assert_eq!(sample.previous, "a");
    assert_eq!(sample.next, "d");
    assert!(buffer.insert(11, "b".into(), PERIOD * 4)?);
    assert!(!buffer.insert(11, "other".into(), PERIOD * 5)?);
    assert!(
        buffer
            .insert(12, "time regression".into(), PERIOD * 4)
            .is_err()
    );
    let sample = buffer.sample(12, 0.5)?.unwrap();
    assert_eq!(sample.previous, "b");
    assert_eq!(sample.next, "d");
    assert_eq!(sample.alpha, 0.25);
    assert!(buffer.insert(12, "c".into(), PERIOD * 6)?);
    assert!(!buffer.insert(10, "old".into(), PERIOD * 7)?);
    assert!(buffer.sample(11, 0.99)?.is_none());
    assert!(buffer.sample(14, 0.01)?.is_none());
    let exact = buffer.sample(14, 0.0)?.unwrap();
    assert_eq!(exact.previous, "d");
    assert!(std::ptr::eq(exact.previous, exact.next));
    assert_eq!(exact.alpha, 0.0);
    Ok(())
}

#[test]
fn delay_adapts_to_jitter_and_reordering_then_recovers() -> io::Result<()> {
    let mut buffer = Interpolation::new(5, PERIOD, 1, 4)?;
    buffer.insert(9, (), PERIOD)?;
    buffer.insert(10, (), PERIOD * 9)?;
    assert_eq!(buffer.delay_ticks(), 4);
    for (tick, arrival, delay) in [(11, 10, 3), (14, 13, 2), (15, 14, 1), (16, 15, 1)] {
        buffer.insert(tick, (), PERIOD * arrival)?;
        assert_eq!(buffer.delay_ticks(), delay);
    }
    buffer.insert(13, (), PERIOD * 16)?;
    assert_eq!(buffer.delay_ticks(), 4);
    assert!(buffer.insert(17, (), PERIOD * 15).is_err());
    assert!(buffer.insert(17, (), PERIOD * 16)?);
    assert_eq!(buffer.delay_ticks(), 3);
    Ok(())
}

#[test]
fn exact_tick_precision_near_exhaustion_and_bad_sample_arguments() -> io::Result<()> {
    for (capacity, period, min, max) in [
        (1, PERIOD, 0, 0),
        (2, Duration::ZERO, 0, 0),
        (3, PERIOD, 3, 1),
        (usize::MAX, PERIOD, 0, 1),
    ] {
        assert!(Interpolation::<u32>::new(capacity, period, min, max).is_err());
    }
    let mut buffer = Interpolation::new(2, Duration::from_nanos(1), 0, 0)?;
    buffer.insert(u64::MAX - 1, 1, Duration::ZERO)?;
    buffer.insert(u64::MAX, 2, Duration::MAX)?;
    for fraction in [-0.1, 1.0, f64::INFINITY, f64::NAN] {
        assert!(buffer.sample(u64::MAX - 1, fraction).is_err());
    }
    let sample = buffer.sample(u64::MAX - 1, 0.75)?.unwrap();
    assert_eq!((*sample.previous, *sample.next, sample.alpha), (1, 2, 0.75));
    Ok(())
}

#[test]
fn prediction_keys_match_once_and_expire_in_registration_order() -> io::Result<()> {
    let mut entities = PredictedEntities::new(1, 2, 3)?;
    entities.advance_to(10)?;
    let a = entities.register(-1)?;
    let b = entities.register(-2)?;
    assert_eq!(
        entities.register(-3).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    let foreign = PredictedEntities::new(2, 1, 3)?.register(-1)?;
    assert!(entities.resolve(foreign, 42)?.is_none());
    assert!(entities.resolve(a, 0).is_err());
    assert!(entities.advance_to(12)?.is_empty());
    assert!(entities.advance_to(11).is_err());
    let serialized = postcard::to_allocvec(&a).unwrap();
    let matched = entities
        .resolve(postcard::from_bytes(&serialized).unwrap(), 42)?
        .unwrap();
    assert_eq!(matched.temporary, -1);
    assert_eq!(matched.authoritative, 42);
    let c = entities.register(-3)?;
    assert_ne!(a, c);
    assert!(entities.resolve(a, 43)?.is_none());
    assert_eq!(entities.advance_to(13)?, [-2]);
    assert!(entities.resolve(b, 43)?.is_none());
    entities.register(-4)?;
    assert_eq!(entities.advance_to(16)?, [-3, -4]);
    assert!(entities.advance_to(16)?.is_empty());
    Ok(())
}

#[test]
fn prediction_bounds_and_deadlines_cannot_wrap() -> io::Result<()> {
    for (epoch, capacity, ttl) in [(0, 2, 3), (1, 0, 3), (1, 1, 0)] {
        assert!(PredictedEntities::<()>::new(epoch, capacity, ttl).is_err());
    }
    let mut entities = PredictedEntities::new(1, 2, 3)?;
    entities.advance_to(u64::MAX - 3)?;
    entities.register(42)?;
    entities.advance_to(u64::MAX - 2)?;
    assert!(entities.register(43).is_err());
    assert_eq!(entities.advance_to(u64::MAX)?, [42]);
    Ok(())
}
