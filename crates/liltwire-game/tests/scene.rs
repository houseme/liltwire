use liltwire_game::scene::{Phase, Presence, Scenes, Seat};
use std::io::{self, ErrorKind::*};

fn roster(scenes: &Scenes, id: u64) -> Vec<(Seat, Presence)> {
    scenes.members(id).unwrap().collect()
}

#[test]
fn capacities_include_reservations_and_duplicate_players_never_join_twice() -> io::Result<()> {
    for limits in [(0, 1, 1), (1, 0, 1), (1, 1, 0)] {
        assert!(Scenes::new(limits.0, limits.1, limits.2).is_err());
    }
    let mut s = Scenes::new(2, 2, 10)?;
    for (id, capacity, minimum) in [(0, 2, 1), (1, 0, 0), (1, 2, 0), (1, 2, 3), (1, 3, 1)] {
        assert_eq!(
            s.create(id, capacity, minimum).unwrap_err().kind(),
            InvalidInput
        );
    }
    s.create(1, 1, 1)?;
    s.create(2, 2, 1)?;
    assert_eq!(s.create(1, 1, 1).unwrap_err().kind(), AlreadyExists);
    assert_eq!(s.create(3, 1, 1).unwrap_err().kind(), WouldBlock);
    assert!(s.join(1, 0).is_err());
    let a = s.join(1, 7)?;
    assert_eq!(s.join(2, 7).unwrap_err().kind(), AlreadyExists);
    s.disconnect(a)?;
    assert_eq!(s.join(1, 8).unwrap_err().kind(), WouldBlock);
    let b = s.join(2, 8)?;
    assert_eq!(s.join(2, 9).unwrap_err().kind(), WouldBlock);
    assert_eq!(s.close(1)?, [a]);
    s.create(3, 1, 1)?;
    let again = s.join(3, 7)?;
    assert!(s.advance_to(10)?.is_empty());
    assert_eq!(s.seat(7), Some(again));
    assert_eq!(s.seat(8), Some(b));
    Ok(())
}

#[test]
fn start_requires_all_present_and_ready_and_finished_is_terminal() -> io::Result<()> {
    let mut s = Scenes::new(1, 4, 3)?;
    s.create(1, 4, 2)?;
    assert!(s.start(1).is_err());
    let a = s.join(1, 3)?;
    s.set_ready(a, true)?;
    assert!(s.start(1).is_err());
    let b = s.join(1, 2)?;
    let c = s.join(1, 1)?;
    s.set_ready(b, true)?;
    assert!(s.start(1).is_err());
    assert!(s.finish(1).is_err());
    s.set_ready(c, true)?;
    s.set_ready(c, false)?;
    assert!(s.start(1).is_err());
    s.set_ready(c, true)?;
    s.disconnect(c)?;
    assert!(s.start(1).is_err());
    let c = s.resume(c)?;
    assert!(s.start(1).is_err());
    s.set_ready(c, true)?;
    assert!(s.check(c).is_err());
    s.start(1)?;
    assert_eq!(s.phase(1), Some(Phase::Running));
    assert_eq!(
        roster(&s, 1),
        [
            (c, Presence::Online),
            (b, Presence::Online),
            (a, Presence::Online)
        ]
    );
    s.check(c)?;
    assert!(s.join(1, 4).is_err());
    assert!(s.start(1).is_err());
    assert!(s.set_ready(c, true).is_err());
    assert_eq!(s.close(1).unwrap_err().kind(), WouldBlock);
    s.finish(1)?;
    assert_eq!(s.phase(1), Some(Phase::Finished));
    assert!(s.start(1).is_err());
    assert!(s.finish(1).is_err());
    assert!(s.check(c).is_err());
    assert_eq!(s.close(1)?, [c, b, a]);
    assert_eq!(s.phase(1), None);
    Ok(())
}

#[test]
fn expiry_uses_exact_tick_and_cannot_be_extended_by_repeated_disconnect() -> io::Result<()> {
    let mut s = Scenes::new(1, 3, 5)?;
    s.create(1, 3, 1)?;
    let a = s.join(1, 3)?;
    let b = s.join(1, 2)?;
    let c = s.join(1, 1)?;
    s.disconnect(a)?;
    s.advance_to(1)?;
    s.disconnect(b)?;
    s.disconnect(c)?;
    s.advance_to(4)?;
    assert!(s.disconnect(a).is_err());
    assert!(s.leave(a).is_err());
    assert!(s.set_ready(a, true).is_err());
    assert_eq!(roster(&s, 1)[2], (a, Presence::Offline { until: 5 }));
    assert_eq!(s.advance_to(5)?, [a]);
    assert!(s.resume(a).is_err());
    assert!(s.advance_to(5)?.is_empty());
    assert!(s.advance_to(4).is_err());
    assert_eq!(s.advance_to(20)?, [c, b]);
    assert_eq!(s.phase(1), Some(Phase::Waiting));
    assert!(roster(&s, 1).is_empty());
    let d = s.join(1, 3)?;
    assert!(d.generation > a.generation);
    assert!(s.disconnect(a).is_err());
    s.advance_to(u64::MAX)?;
    assert_eq!(s.disconnect(d).unwrap_err().kind(), InvalidInput);
    assert_eq!(roster(&s, 1), [(d, Presence::Online)]);
    Ok(())
}

#[test]
fn resumed_generation_fences_old_disconnects_and_game_commands() -> io::Result<()> {
    let mut s = Scenes::new(2, 1, 2)?;
    s.create(1, 1, 1)?;
    s.create(2, 1, 1)?;
    let old = s.join(1, 7)?;
    s.set_ready(old, true)?;
    s.start(1)?;
    s.disconnect(old)?;
    assert!(s.transfer(old, 2).is_err());
    assert!(s.check(old).is_err());
    s.advance_to(1)?;
    let current = s.resume(old)?;
    assert!(current.generation > old.generation);
    assert!(s.resume(old).is_err());
    assert!(s.resume(current).is_err());
    assert!(s.leave(old).is_err());
    assert!(s.disconnect(old).is_err());
    assert!(s.transfer(old, 2).is_err());
    assert_eq!(s.check(old).unwrap_err().kind(), PermissionDenied);
    s.check(current)?;
    s.disconnect(current)?;
    assert!(s.advance_to(2)?.is_empty());
    assert_eq!(s.advance_to(3)?, [current]);
    s.finish(1)?;
    assert!(s.close(1)?.is_empty());
    Ok(())
}

#[test]
fn moving_the_last_player_does_not_finish_or_start_either_scene() -> io::Result<()> {
    let mut scenes = Scenes::new(2, 1, 3)?;
    scenes.create(1, 1, 1)?;
    scenes.create(2, 1, 1)?;
    let original = scenes.join(1, 42)?;
    scenes.set_ready(original, true)?;
    scenes.start(1)?;
    let moved = scenes.transfer(original, 2)?;
    assert_eq!(scenes.phase(1), Some(Phase::Running));
    assert_eq!(scenes.phase(2), Some(Phase::Waiting));
    assert_eq!(scenes.close(1).unwrap_err().kind(), WouldBlock);
    assert_eq!(scenes.check(moved).unwrap_err().kind(), WouldBlock);
    scenes.finish(1)?;
    assert!(scenes.close(1)?.is_empty());
    scenes.set_ready(moved, true)?;
    scenes.start(2)?;
    assert_eq!(scenes.check(original).unwrap_err().kind(), PermissionDenied);
    scenes.check(moved)
}

#[test]
fn transfer_is_atomic_under_capacity_pressure_and_fences_return_to_same_scene() -> io::Result<()> {
    let mut s = Scenes::new(2, 2, 4)?;
    s.create(1, 2, 1)?;
    s.create(2, 1, 1)?;
    let a = s.join(1, 10)?;
    s.set_ready(a, true)?;
    let b = s.join(2, 20)?;
    let before = roster(&s, 1);
    assert!(s.transfer(a, 1).is_err());
    assert!(s.transfer(a, 3).is_err());
    assert_eq!(s.transfer(a, 2).unwrap_err().kind(), WouldBlock);
    s.disconnect(b)?;
    assert!(s.transfer(a, 2).is_err());
    let b = s.resume(b)?;
    s.set_ready(b, true)?;
    s.start(2)?;
    s.leave(b)?;
    assert!(s.transfer(a, 2).is_err());
    s.finish(2)?;
    assert!(s.transfer(a, 2).is_err());
    assert_eq!(roster(&s, 1), before);
    s.close(2)?;
    s.create(2, 2, 1)?;
    let _b = s.join(2, 20)?;
    // At the global limit a move still reuses the existing seat.
    let moved = s.transfer(a, 2)?;
    assert_eq!(s.seat(10), Some(moved));
    assert_eq!(roster(&s, 2)[0], (moved, Presence::Online));
    assert!(roster(&s, 1).is_empty());
    assert!(s.set_ready(a, true).is_err());
    let returned = s.transfer(moved, 1)?;
    assert!(returned.generation > moved.generation);
    assert!(s.leave(a).is_err());
    s.leave(returned)?;
    assert!(s.seat(10).is_none());
    Ok(())
}
