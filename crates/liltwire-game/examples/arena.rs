//! Run with `cargo run -p liltwire-game --example arena`.
//! Two matched players move one tile per input. Player 10 observes player 20.

use liltwire_game::{Game, Recorded, Room, RoomConfig, aoi::Grid, lobby::Lobby, router::Router};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

#[derive(Clone)]
struct Arena(BTreeMap<u64, (i32, i32)>);

impl Game for Arena {
    type Command = (u64, i32, i32);
    type Snapshot = BTreeMap<u64, (i32, i32)>;

    fn apply(&mut self, (player, dx, dy): Self::Command) {
        if let Some((x, y)) = self.0.get_mut(&player) {
            *x = x.saturating_add(dx);
            *y = y.saturating_add(dy);
        }
    }

    fn tick(&mut self, _: u64) {}

    fn snapshot(&self) -> Self::Snapshot {
        self.0.clone()
    }
}

// Virtual time drives the same room loop without waiting between moves.
#[tokio::main(flavor = "current_thread", start_paused = true)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut lobby = Lobby::new(1, 2, 2)?;
    lobby.enqueue(10, 1)?;
    lobby.enqueue(20, 1)?;
    let id = lobby.match_room(1)?.expect("two players waiting");
    let members = lobby.members(id).expect("matched room");
    let initial = Arena(BTreeMap::from([(members[0], (0, 0)), (members[1], (4, 0))]));

    // Opcode 1 followed by a signed unit vector. Player ID comes from the host.
    let mut router = Router::new(1, 2)?;
    router.register(1, |player, payload| {
        let [x, y] = *payload else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let (dx, dy) = (i32::from(x as i8), i32::from(y as i8));
        if dx.abs() + dy.abs() != 1 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok((player, dx, dy))
    })?;

    let game = Recorded::new(initial.clone(), 0, 8)?;
    let (room, owner) = Room::spawn(game, RoomConfig::default())?;
    let mut snapshots = room.subscribe();
    let mut grid = Grid::new(3, 2)?;
    let mut visible = BTreeSet::new();
    for (player, frame) in [(20, [1, 0, 255, 0]), (10, [1, 0, 0, 1])] {
        assert_eq!(lobby.room_of(player), Some(id));
        room.try_send(router.dispatch(player, &frame)?)?;
        let snapshot = snapshots.changed().await.expect("room running");
        for (&entity, &(x, y)) in &snapshot.state {
            grid.upsert(entity, x, y)?;
        }
        let delta = grid.changes(10, 3, &mut visible)?;
        println!("room={id} tick={} observer=10 {delta:?}", snapshot.tick);
        if player == 20 {
            assert_eq!(delta.entered, [20]);
        } else {
            assert_eq!(delta.left, [20]);
        }
    }

    room.shutdown();
    let (game, log) = owner.await?.into_parts();
    lobby.close(id)?;
    let replay = log.replay(initial, 0)?;
    assert_eq!(game.snapshot(), replay.snapshot());
    println!("replay verified across {} ticks", log.ticks.len());
    Ok(())
}
