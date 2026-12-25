# liltwire-game

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [工作区中文首页](../../README.zh-CN.md) · [Apache-2.0](../../LICENSE)

Run an authoritative multiplayer room in one Tokio task. The game owns its rules, the room orders commands and advances the simulation, and observers read immutable snapshots at their own pace. You can use the lobby, scene directory, spatial index, replication and persistence modules independently.

## Run the examples

Run all commands from the workspace root with Rust stable (minimum 1.100.1, edition 2024). These examples need no gateway, database or external service.

```sh
cargo +stable run --locked -p liltwire-game --example arena
cargo +stable run --locked -p liltwire-game --example scenes
cargo +stable run --locked -p liltwire-game --example netcode
cargo +stable run --locked -p liltwire-game --example input_stream
cargo +stable run --locked -p liltwire-game --example weak_link
cargo +stable run --locked -p liltwire-game --example interpolation
```

| Example | What to check |
| --- | --- |
| [arena](examples/arena.rs) | Player 20 enters and leaves player 10's view. Replay verifies both ticks. |
| [scenes](examples/scenes.rs) | Player 20 reconnects. A move and disconnect from the previous seat cannot hide that player at tick 3. |
| [netcode](examples/netcode.rs) | A collision corrects the predicted position to `(2, 0)` after one input is replayed. A tick 0 hit is in range at tick 1 and expires by tick 5. |
| [input_stream](examples/input_stream.rs) | The second packet recovers a lost move. Two fixed steps produce `ack=2 tick=24 position=2`. |
| [weak_link](examples/weak_link.rs) | The simulated link drops tick 2. Tick 3 uses the last confirmed base, tick 1, and restores both players' positions. |
| [interpolation](examples/interpolation.rs) | Temporary handle `-1` maps to entity `42` once. The remote entity's interpolated position is `x=15`. |

## Start a room

In a workspace member, use `liltwire-game.workspace = true` under `[dependencies]` and enable the `rt`, `time` and `macros` features of the workspace Tokio dependency. The [crate manifest](Cargo.toml) defines no optional features. The crate name in Rust is `liltwire_game`.

```rust
use liltwire_game::{Game, Room, RoomConfig};

struct Score(u32);

impl Game for Score {
    type Command = u16;
    type Snapshot = u32;

    fn apply(&mut self, points: u16) {
        self.0 = self.0.saturating_add(u32::from(points));
    }

    fn tick(&mut self, _: u64) {}

    fn snapshot(&self) -> u32 {
        self.0
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (room, owner) = Room::spawn(Score(0), RoomConfig::default())?;
    let mut observer = room.subscribe();
    assert_eq!(observer.latest().state, 0);
    room.try_send(5)?;
    room.shutdown();
    assert_eq!(owner.await?.0, 5);
    assert_eq!(observer.latest().state, 5);
    Ok(())
}
```

[Room](src/lib.rs) publishes the starting state at tick 0. Each scheduled step takes the current FIFO prefix, calls `Game::apply` once per selected command, then calls `tick` and publishes `snapshot`, even for a step with no commands. Callbacks run synchronously. Bound input bytes and callback work separately.

| `RoomConfig` field | Default | Operational effect |
| --- | --- | --- |
| `tick_period` | 50 ms | Minimum 1 ms. Missed timer deadlines are skipped to avoid a burst of catch-up work. |
| `command_capacity` | 256 | Counts queued commands. `try_send` returns the original input on `Full` or `Closed`. |
| `max_commands_per_tick` | 64 | Limits each batch. Later commands wait for a subsequent step. |

A successful enqueue confirms admission only. `subscribe().latest()` reads the current view immediately. `changed().await` waits for a newer view and eventually returns `None` on closure. A slow observer can skip states. Use a separate delivery path for purchases and other events that require individual acknowledgement.

## From matchmaking to gameplay

1. Authenticate the player in the host. [Lobby](src/lobby.rs) allows one queue or room per nonzero player ID. `enqueue` waits indefinitely. `enqueue_with_timeout` takes a positive duration on Tokio's monotonic clock. Admission, cancellation and matchmaking reclaim expired tickets. During idle periods, `purge_expired` returns the number removed. `waiting_count` excludes expired entries.
2. `match_room(mode)` selects the oldest full group in that mode. Too few players yields `Ok(None)`. A full room directory returns `WouldBlock` and preserves live tickets. For private groups use `create` and `join`. Room IDs are local to this lobby. Call `close` to release the roster if simulation startup fails.
3. In [Scenes](src/scene.rs), `create` a waiting scene and `join` each member. Keep each returned `Seat` on the server. `start` requires the minimum roster and every member ready. Call `finish` before closing a running scene. Transferring the last player to a waiting scene leaves both phases unchanged.
4. [Router](src/router.rs) reads a nonzero little-endian `u16` opcode. Its payload bound excludes those two bytes. A registered decoder receives the host-supplied player ID and validates the payload. Attach the original seat to the queued command and call `Scenes::check` when applying it.
5. Drive `Scenes::advance_to` at a consistent simulation boundary. Offline seats occupy capacity until their expiry **tick**. Verify reconnect credentials before `resume`, which issues a new generation and clears readiness. Keep this generation separate from gateway sessions and room ownership epochs.

## Schedule inputs and reproduce packet loss

1. For a custom loop, initialize [FixedStepClock](src/simulation.rs) with the last completed tick, period and per-call step limit. Pass elapsed time to `advance`. It retains excess whole steps and fractional time. Call `advance(Duration::ZERO, step)` to drain accumulated work. `Room` already drives its own clock.
2. Match each [TickResponse](src/netcode/input.rs) to its outstanding `TickProbe`. `estimate` subtracts server processing time and assumes symmetric delay. The host decides which target ticks are valid.
3. Initialize `InputSender` and `InputReceiver` with the same nonzero epoch and sequence checkpoint. Keep sender capacity within the receiver window. `record` assigns a sequence. `packet` includes the oldest unacknowledged input and fills remaining slots with recent inputs. Set byte limits separately.
4. Pass the next tick and a zero past allowance to `receive` to exclude completed steps. Bound and stage accepted inputs by target tick and sequence. Return the cumulative `InputAck` even for duplicate packets. Feed it to `acknowledge` to release retransmission slots. **This receipt includes expired inputs.** Use the game's applied sequence for prediction.
5. Use a separate [SimulatedLink](src/net_sim.rs) and seed per direction. Call `receive(now)` before `send(now, encoded_len, packet)` to free due slots. Drive time monotonically with `next_delivery`. The default queue holds up to 1,024 packets and 4 MiB of declared bytes. Configure latency, jitter, loss, duplication, reordering and bandwidth through `NetSimConfig`. Repeat the seed and call order to reproduce a schedule without sockets or timers.

## Publish a player view

- [Grid](src/aoi.rs) indexes integer positions in sparse cells. `visible` excludes the observer, includes the radius boundary and sorts IDs. Keep a separate previous set per observer for `changes`. Filter private fields before publishing.
- Record one [History](src/netcode.rs) per visibility scope. `frame` uses the last **applied** tick acknowledged by the client. An unavailable base or a patch with more entries than a full frame yields a full view. On `Apply::NeedFull`, request `frame(None)`. Reset history, replica, prediction and acknowledgements when the epoch changes.
- To accept reordered deltas, use [BufferedReplica::new(epoch, max_entities, max_pending)](src/netcode/buffered.rs). `push` returns `None` for a missing future base or a superseded delta. Each distinct base holds only the newest delta. A matching base drains the chain. Acknowledge only `replica().tick()`. Request a full update on `Some(Apply::NeedFull)` after overflow or an unrecoverable gap. Bound bytes and wait time in the host. On timeout call `discard_pending()` and request a full view. Invalid patches leave the valid prefix installed.
- `Prediction::reconcile` accepts an authoritative state and the last applied input sequence, then replays outstanding inputs in order. A full prediction buffer returns `WouldBlock`. Keep a separate authoritative position history for `in_range`. Missing, future or expired samples yield `None`. The host validates shot timing and bounds serialized data.

Use one [Interpolation](src/netcode/presentation.rs) buffer per remote entity. Insert complete states with monotonic arrival times, for example from `Replica::state` after `Apply::Applied`. The buffer accepts out-of-order ticks, skips duplicates and retains the newest samples. Arrival jitter and late samples increase the delay within the configured tick bounds. Set both bounds equal for a fixed delay. `sample(tick, fraction)` subtracts that delay and returns two borrowed states and a blend fraction, or `None` outside the retained interval. Reset the buffer on teleport, despawn or stream change.

For local entity prediction, call `PredictedEntities::advance_to` each tick and remove expired handles. `register` issues a `PredictionKey` for a temporary handle or returns `WouldBlock` at capacity. Echo the key in the authorized player's view. `resolve` pairs it once with the validated server ID. The host still verifies ownership. Use a fresh epoch when recreating the table.

## Stop, replay and restore

`shutdown` seals input and drains admitted commands in bounded steps. Await the owner to observe completion or failure. For transfer, use `freeze(&mut owner)` and keep the stopped game until ownership is settled. Old handles stay closed. Only resume locally after confirming the source still owns the room. See [whole-room transfer](../liltwire-cluster/src/transfer.rs).

[Recorded](src/simulation.rs) retains a bounded window of inputs and snapshots, including empty steps. Start it at the same tick as `Room::spawn_at`. `ReplayLog::replay` verifies the base, consecutive ticks and each resulting snapshot. Fix the game version, seed and iteration order. Disable external side effects during replay. Unrecorded hidden fields cannot be verified.

[CheckpointStore](src/storage.rs) supports the local `SnapshotStore` and [database adapters](../liltwire-storage/src/lib.rs). Encode complete recovery state, including members, random state and applied input sequences. `storage::record` writes the first observed view, periodic updates and the final published state. Slow storage can skip intermediate ticks. Await both the recorder and owner before handoff.

The file store requires a trusted directory with locking, hard links, atomic replacement and directory sync. Epoch and tick must each be monotonic. An identical retry succeeds. Use `restore` to inspect `used_previous` and reconcile any fallback before accepting writes. A checksum detects corruption. Ownership validation and replay of missing inputs remain host responsibilities.

## Commit local business changes

Run [Ledger](src/transaction.rs) on a blocking worker. Read the business version and pass it with a strictly increasing positive operation ID to `commit`. Key changes, a receipt and an optional outbox event share one atomic checkpoint per ledger. Retry an ambiguous result with identical arguments. A version conflict returns `WouldBlock`. Skipped or evicted operation IDs cannot be reused.

Defaults allow 4 MiB per encoded request or ledger, 4,096 keys, 256 receipts and 1,024 pending events. Use identical limits across workers and restarts. `pending` reads the FIFO head repeatedly until `ack` succeeds. Consumers must deduplicate by ledger and event ID. The ledger provides no atomic commit across multiple ledgers, room checkpoints or external services.

## Verify

```sh
cargo +stable test --locked -p liltwire-game
cargo +stable test --locked -p liltwire-game --test input_stream --test net_sim --test presentation
cargo +stable fmt --check -p liltwire-game
cargo +stable clippy --locked -p liltwire-game --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D missing_docs -D warnings" cargo +stable doc --locked --no-deps -p liltwire-game
```

The Rust suites cover [room scheduling](tests/room.rs), [matchmaking and visibility](tests/gameplay.rs), [scene generations](tests/scene.rs), [replication](tests/netcode.rs), [freeze and replay](tests/simulation.rs), [checkpoint recovery](tests/storage.rs) and [transaction retries](tests/transaction.rs). Local filesystem and process-exit tests do not establish power-loss durability on a deployment filesystem.

## View load

Run `cargo +stable run --locked --release -p liltwire-game --example view_load -- buffered` and repeat with `plain`. Both receivers use the same seeded packet schedule at 0%, 2% and 10% simulated loss. The sender emits a full checkpoint every 32 steps. The `need_full` counter measures requests, not extra packets sent.
