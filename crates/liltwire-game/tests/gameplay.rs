use liltwire_game::{
    aoi::{Delta, Grid},
    lobby::Lobby,
    router::Router,
};
use std::{
    collections::BTreeSet,
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::time::advance;

#[test]
fn limits_reject_invalid_configs_and_player_ids() -> io::Result<()> {
    for limits in [(0, 2, 2), (1, 2, 0), (1, 2, 3)] {
        assert!(Lobby::new(limits.0, limits.1, limits.2).is_err());
    }
    assert!(Grid::new(0, 1).is_err());
    assert!(Grid::new(-1, 1).is_err());
    assert!(Grid::new(1, 0).is_err());
    assert!(Router::<()>::new(65536, 1).is_err());
    assert!(Router::<()>::new(0, 1).is_err());
    assert!(Router::<()>::new(1, 0).is_err());
    let mut lobby = Lobby::new(1, 2, 2)?;
    assert!(lobby.enqueue(0, 0).is_err());
    assert!(lobby.create(0).is_err());
    let room = lobby.create(7)?;
    assert!(lobby.join(room, 0).is_err());
    assert_eq!(lobby.members(room).unwrap(), [7]);
    assert_eq!(lobby.waiting_count(), 0);
    assert!(Grid::new(1, 1)?.upsert(0, 1, 1).is_err());
    Ok(())
}

#[test]
fn fifo_per_mode_preserves_tickets_on_capacity_failure() -> io::Result<()> {
    let mut lobby = Lobby::new(1, 4, 2)?;
    lobby.enqueue(21, 0)?;
    lobby.enqueue(13, 1)?;
    assert!(lobby.enqueue(13, 0).is_err());
    assert!(lobby.create(21).is_err());
    assert_eq!(lobby.match_room(0)?, None);
    lobby.enqueue(34, 0)?;
    assert!(lobby.cancel(21));
    assert!(!lobby.cancel(21));
    lobby.enqueue(21, 0)?;
    lobby.enqueue(11, 1)?;
    assert_eq!(
        lobby.enqueue(55, 2).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    let first = lobby.match_room(0)?.unwrap();
    assert_eq!(lobby.members(first).unwrap(), [34, 21]);
    assert_eq!(lobby.room_of(21), Some(first));
    assert!(!lobby.cancel(21));
    assert!(lobby.enqueue(21, 1).is_err());
    assert_eq!(
        lobby.match_room(1).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(lobby.waiting_count(), 2);
    assert_eq!(lobby.close(first)?, [34, 21]);
    assert_eq!(lobby.room_of(21), None);
    assert_eq!(lobby.room_of(34), None);
    let second = lobby.match_room(1)?.unwrap();
    assert_ne!(first, second);
    assert_eq!(lobby.members(second).unwrap(), [13, 11]);
    assert_eq!(lobby.waiting_count(), 0);
    assert_eq!(lobby.room_count(), 1);
    Ok(())
}

#[test]
fn stale_departures_and_joins_do_not_change_new_ownership() -> io::Result<()> {
    let mut lobby = Lobby::new(2, 2, 2)?;
    let a = lobby.create(1)?;
    let b = lobby.create(2)?;
    lobby.join(a, 3)?;
    assert!(lobby.join(b, 3).is_err());
    assert!(lobby.join(a, 4).is_err());
    assert_eq!(lobby.room_of(4), None);
    lobby.enqueue(4, 1)?;
    assert!(lobby.join(b, 4).is_err());
    lobby.leave(a, 3)?;
    lobby.join(b, 3)?;
    assert!(lobby.leave(a, 3).is_err());
    assert_eq!(lobby.room_of(3), Some(b));
    assert_eq!(lobby.members(b).unwrap(), [2, 3]);
    lobby.leave(a, 1)?;
    assert!(lobby.members(a).is_none());
    assert!(lobby.close(a).is_err());
    assert!(lobby.cancel(4));
    assert!(lobby.join(a, 4).is_err());
    assert_ne!(lobby.create(4)?, a);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn deadlines_expire_across_modes_without_disturbing_fifo() -> io::Result<()> {
    let mut lobby = Lobby::new(1, 5, 2)?;
    lobby.enqueue_with_timeout(9, 0, Duration::from_secs(5))?;
    lobby.enqueue_with_timeout(3, 0, Duration::from_secs(2))?;
    lobby.enqueue_with_timeout(7, 1, Duration::from_secs(2))?;
    lobby.enqueue(1, 0)?;
    lobby.enqueue(2, 1)?;

    advance(Duration::from_millis(1999)).await;
    assert_eq!(lobby.purge_expired(), 0);
    assert_eq!(lobby.waiting_count(), 5);
    advance(Duration::from_millis(1)).await;
    assert_eq!(lobby.waiting_count(), 3);
    assert_eq!(lobby.purge_expired(), 2);
    assert_eq!(lobby.purge_expired(), 0);
    assert_eq!(lobby.match_room(1)?, None);
    let room = lobby.match_room(0)?.unwrap();
    assert_eq!(lobby.members(room).unwrap(), [9, 1]);
    advance(Duration::from_secs(5)).await;
    assert_eq!(lobby.purge_expired(), 0);
    assert_eq!(lobby.room_of(9), Some(room));
    assert_eq!(lobby.waiting_count(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn expired_tickets_cannot_match_or_block_admission() -> io::Result<()> {
    let mut lobby = Lobby::new(1, 2, 2)?;
    let timeout = Duration::from_secs(1);
    let occupied = lobby.create(8)?;
    lobby.enqueue(1, 0)?;
    lobby.enqueue_with_timeout(2, 0, timeout)?;
    assert_eq!(
        lobby.match_room(0).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    advance(timeout).await;
    lobby.close(occupied)?;
    assert_eq!(lobby.match_room(0)?, None);

    lobby.enqueue_with_timeout(2, 1, timeout)?;
    advance(timeout).await;
    lobby.enqueue_with_timeout(3, 1, timeout)?;
    advance(timeout).await;
    let room = lobby.create(3)?;
    lobby.enqueue_with_timeout(2, 0, timeout)?;
    advance(timeout).await;
    lobby.join(room, 2)?;
    assert_eq!(lobby.members(room).unwrap(), [3, 2]);
    assert_eq!(lobby.waiting_count(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancellation_and_requeue_keep_deadlines_independent() -> io::Result<()> {
    let mut lobby = Lobby::new(1, 2, 2)?;
    for invalid in [Duration::ZERO, Duration::MAX] {
        assert_eq!(
            lobby
                .enqueue_with_timeout(7, 0, invalid)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }
    let timeout = Duration::from_secs(1);
    lobby.enqueue_with_timeout(7, 0, timeout)?;
    assert!(lobby.cancel(7));
    lobby.enqueue_with_timeout(7, 1, timeout * 2)?;
    advance(timeout).await;
    assert_eq!(lobby.purge_expired(), 0);
    assert_eq!(lobby.waiting_count(), 1);
    advance(timeout).await;
    assert!(!lobby.cancel(7));
    lobby.enqueue(7, 0)?;
    lobby.enqueue(8, 0)?;
    let room = lobby.match_room(0)?.unwrap();
    assert_eq!(lobby.members(room).unwrap(), [7, 8]);
    Ok(())
}

#[test]
fn router_preserves_decoders_and_rejects_invalid_frames() -> io::Result<()> {
    let mut router = Router::new(1, 2)?;
    assert!(router.register(0, |_, _| Ok(0)).is_err());
    router.register(0x0102, |player, payload| {
        let [offset] = payload else {
            return Err(ErrorKind::InvalidData.into());
        };
        Ok(player + u64::from(*offset))
    })?;
    assert_eq!(
        router.register(0x0102, |_, _| Ok(0)).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(
        router.register(1, |_, _| Ok(0)).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    for frame in [
        &[][..],
        &[1],
        &[0, 0],
        &[2, 1],
        &[2, 1, 3, 4],
        &[2, 1, 3, 4, 5],
    ] {
        assert_eq!(
            router.dispatch(7, frame).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    assert_eq!(
        router.dispatch(7, &[1, 2, 3]).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert!(router.dispatch(0, &[2, 1, 3]).is_err());
    assert_eq!(router.dispatch(7, &[2, 1, 3])?, 10);

    let mut bounded = Router::new(1, 2)?;
    bounded.register(1, |_, p| Ok(p.len()))?;
    assert_eq!(bounded.dispatch(7, &[1, 0, 1, 2])?, 2);
    assert!(bounded.dispatch(7, &[1, 0, 1, 2, 3]).is_err());
    Ok(())
}

#[test]
fn routed_positions_generate_incremental_visibility_for_matched_players() -> io::Result<()> {
    let mut lobby = Lobby::new(1, 3, 3)?;
    for id in [9, 7, 2] {
        lobby.enqueue(id, 1)?;
    }
    let room = lobby.match_room(1)?.unwrap();
    let mut router = Router::new(1, 2)?;
    router.register(1, |player, p| {
        let [x, y] = p else {
            return Err(ErrorKind::InvalidData.into());
        };
        Ok((player, i32::from(*x), i32::from(*y)))
    })?;
    let mut grid = Grid::new(10, 3)?;
    for &id in lobby.members(room).unwrap() {
        let (player, x, y) = router.dispatch(id, &[1, 0, 10, 10])?;
        grid.upsert(player, x, y)?;
    }
    let mut previous = BTreeSet::new();
    assert_eq!(grid.changes(9, 0, &mut previous)?.entered, [2, 7]);
    assert!(grid.upsert(8, 10, 10).is_err());
    grid.upsert(2, 13, 14)?;
    grid.upsert(7, 14, 14)?;
    assert_eq!(grid.changes(9, 5, &mut previous)?.left, [7]);
    assert_eq!(previous, BTreeSet::from([2]));
    grid.upsert(7, 7, 6)?;
    grid.upsert(2, -10, -10)?;
    assert_eq!(
        grid.changes(9, 5, &mut previous)?,
        Delta {
            entered: vec![7],
            left: vec![2]
        }
    );
    assert_eq!(grid.changes(9, 5, &mut previous)?, Delta::default());
    assert!(grid.remove(7));
    assert!(!grid.remove(7));
    assert_eq!(grid.changes(9, 5, &mut previous)?.left, [7]);
    grid.upsert(8, 10, 10)?;
    assert_eq!(grid.changes(9, 5, &mut previous)?.entered, [8]);
    grid.remove(9);
    assert!(grid.changes(9, 5, &mut previous).is_err());
    assert_eq!(previous, BTreeSet::from([8]));
    Ok(())
}

#[test]
fn sparse_aoi_matches_brute_force_across_world_boundaries() -> io::Result<()> {
    let points = [
        (i32::MIN, i32::MIN),
        (i32::MIN, i32::MAX),
        (i32::MAX, i32::MAX),
        (-2, 5),
        (0, 0),
        (-1, -1),
        (7, -7),
        (-2, 5),
    ];
    for size in [1, 7, i32::MAX] {
        let mut grid = Grid::new(size, points.len())?;
        for (i, &(x, y)) in points.iter().enumerate() {
            grid.upsert(i as u64 + 1, x, y)?;
        }
        for (i, &(x, y)) in points.iter().enumerate() {
            for radius in [0, 1, 5, 10, 1 << 31, u32::MAX] {
                let mut expected = BTreeSet::new();
                for (j, &(a, b)) in points.iter().enumerate() {
                    let dx = i128::from(a) - i128::from(x);
                    let dy = i128::from(b) - i128::from(y);
                    if i != j && dx * dx + dy * dy <= i128::from(radius).pow(2) {
                        expected.insert(j as u64 + 1);
                    }
                }
                assert_eq!(grid.visible(i as u64 + 1, radius)?, expected);
            }
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn selected_groups_preserve_other_tickets_and_expiry_on_failure() -> io::Result<()> {
    let mut lobby = Lobby::new(1, 6, 2)?;
    for player in 1..=4 {
        lobby.enqueue(player, 1)?;
    }
    lobby.enqueue(5, 2)?;
    lobby.enqueue_with_timeout(6, 1, Duration::from_secs(1))?;
    for invalid in [vec![1, 1], vec![2, 5], vec![6], vec![9, 1]] {
        assert_eq!(
            lobby.match_selected(1, invalid).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(lobby.waiting_count(), 6);
    }
    let room = lobby.match_selected(1, vec![4, 2])?;
    assert_eq!(lobby.members(room), Some([4, 2].as_slice()));
    assert_eq!(
        lobby.match_selected(1, vec![1, 6]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    advance(Duration::from_secs(1)).await;
    lobby.close(room)?;
    assert_eq!(
        lobby.match_selected(1, vec![1, 6]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let next = lobby.match_room(1)?.unwrap();
    assert_eq!(lobby.members(next), Some([1, 3].as_slice()));
    assert_eq!(lobby.waiting_count(), 1);
    Ok(())
}
