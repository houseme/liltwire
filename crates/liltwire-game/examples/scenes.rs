//! Run with cargo run -p liltwire-game --example scenes.
//! The host resolves a trusted connection to a seat before enqueueing input.
//! This example keeps the complete roster for server-side observation only.

use liltwire_game::{
    Game, Room, RoomConfig,
    aoi::Grid,
    lobby::Lobby,
    scene::{Presence, Scenes, Seat},
};
use std::collections::BTreeSet;

struct Arena {
    id: u64,
    scenes: Scenes,
    grid: Grid,
}

enum Action {
    Move(Seat, i32),
    Disconnect(Seat),
    Resume(Seat),
}

impl Game for Arena {
    type Command = Action;
    type Snapshot = (Vec<(Seat, Presence)>, BTreeSet<u64>);

    fn apply(&mut self, action: Action) {
        match action {
            Action::Move(seat, x) if self.scenes.check(seat).is_ok() => {
                self.grid.upsert(seat.player, x, 0).unwrap();
            }
            Action::Move(..) => {} // Stale inputs cannot change visibility.
            Action::Disconnect(seat) => {
                if self.scenes.disconnect(seat).is_ok() {
                    self.grid.remove(seat.player);
                }
            }
            Action::Resume(seat) => {
                // Duplicate and expired reconnect messages leave the roster unchanged.
                let _ = self.scenes.resume(seat);
            }
        }
    }

    fn tick(&mut self, tick: u64) {
        for expired in self.scenes.advance_to(tick).unwrap() {
            println!("released player {}", expired.player);
        }
    }

    fn snapshot(&self) -> Self::Snapshot {
        let roster = self.scenes.members(self.id).unwrap().collect();
        (roster, self.grid.visible(10, 3).unwrap())
    }
}

#[tokio::main(flavor = "current_thread", start_paused = true)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut lobby = Lobby::new(1, 2, 2)?;
    lobby.enqueue(10, 1)?;
    lobby.enqueue(20, 1)?;
    let id = lobby.match_room(1)?.unwrap();

    let mut scenes = Scenes::new(1, 2, 5)?;
    scenes.create(id, 2, 2)?;
    let mut grid = Grid::new(3, 2)?;
    for &player in lobby.members(id).unwrap() {
        let seat = scenes.join(id, player)?;
        scenes.set_ready(seat, true)?;
        grid.upsert(player, 0, 0)?;
    }
    scenes.start(id)?;
    let old = scenes.seat(20).unwrap();
    let (room, owner) = Room::spawn(Arena { id, scenes, grid }, RoomConfig::default())?;
    let mut views = room.subscribe();
    assert_eq!(views.latest().state.1, BTreeSet::from([20]));

    room.try_send(Action::Disconnect(old))?;
    assert!(views.changed().await.unwrap().state.1.is_empty());
    room.try_send(Action::Resume(old))?;
    let view = views.changed().await.unwrap();
    let current = view
        .state
        .0
        .iter()
        .find(|(seat, _)| seat.player == 20)
        .unwrap()
        .0;
    assert!(current.generation > old.generation);

    room.try_send(Action::Move(current, 2))?;
    room.try_send(Action::Move(old, 100))?;
    room.try_send(Action::Disconnect(old))?;
    let visible = views.changed().await.unwrap();
    assert_eq!(visible.state.1, BTreeSet::from([20]));
    println!(
        "scene={id} tick={} visible={:?}",
        visible.tick, visible.state.1
    );

    room.shutdown();
    let mut arena = owner.await?;
    arena.scenes.finish(id)?;
    arena.scenes.close(id)?;
    lobby.close(id)?;
    Ok(())
}
