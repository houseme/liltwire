# Liltwire quick development guide

[简体中文](../zh/quick-development.md) · [Documentation](README.md) · [User guide](user-guide.md) · [Developer guide](developer-guide.md)

Add an **enrage indicator** to the two-player encounter. The client should see `enraged=true` when the target has 1 to 50 health left. At full health or after defeat it should see `false`. The indicator leaves the existing attack and damage rules intact.

You will edit two Rust files in a generated game. Define and register a query in `src/lib.rs`, test four boundary values, then display the result before each attack in `src/bin/play.rs`. Check compatibility with the original client and try the change with two local players.

## 1. Create a standalone game

Use stable Rust (the [workspace](../../Cargo.toml) requires 1.100.1 or newer), Cargo, a native C toolchain, CMake and curl. The exercise runs on loopback without a database or a global CLI installation. The commands work in Bash or Zsh.

Start **terminal A at the framework repository root**. Choose a new or empty sibling directory named `phase-game`. Keep this terminal open so `$framework` remains available.

```sh
framework="$PWD"
game="$framework/../phase-game"
rustc +stable -V
cargo +stable run --locked -p liltwire-cli -- init all --dir "$game"
cd "$game"
cargo +stable test --lib
```

Two tests should pass. One covers duplicate attacks in a tick and rule updates. The other checks that two players share state. The first test run generates the game's own `Cargo.lock`, so subsequent commands use `--locked`. Stay in the game directory through step 5. The game depends on the framework by local path. Update the generated `Cargo.toml` if you move the checkout.

Find these two paths in the [game template](../../tools/liltwire-cli/templates/lib.rs).

| Goal | Code path | When the result is available |
| --- | --- | --- |
| Read state | `Inspect` → `Room::subscribe` → `latest` | Immediately from the published snapshot, even while attacks are queued |
| Change state | `Hit` → `Room::try_send` → `Encounter::apply` → `tick` | After the room resolves the batch and sends its final score over `oneshot` |

The indicator uses the first path. Register it in the existing `Combat` module to share its room. For a separate feature module, see the [CLI scaffolding guide](../../tools/liltwire-cli/README.md).

## 2. Add a read-only route

In the game's `src/lib.rs`, insert this code just after the closing brace of `impl Route for Hit`. The file already imports Serde and the application prelude.

```rust
/// Public state of the target at a single simulation step.
#[derive(Serialize, Deserialize)]
pub struct PhaseView {
    /// Step at which the room published this state.
    pub tick: u64,
    /// Remaining target health before the next attack.
    pub health: u16,
    /// True only while the target is alive at half health or below.
    pub enraged: bool,
}

/// Read the target's phase without queueing an attack.
pub struct Phase;

impl Route for Phase {
    const ID: u16 = 3;
    const NAME: &'static str = "encounter.phase";
    type Request = ();
    type Response = PhaseView;
}
```

`Inspect` and `Hit` keep IDs 1 and 2 and their original `Score` response. The new route gets its own nonzero `u16` ID and name. A `()` request needs no client-supplied health or player ID. For private views, identify the caller through `ctx.player` in the handler and filter the response accordingly.

In `impl Module for Combat`, insert this block **before** `routes.register::<Hit, _, _>`. Keep both existing registrations. Clone the room handle here because the final `Hit` closure takes ownership of `self.0`.

```rust
        let phase_room = self.0.clone();
        routes.register::<Phase, _, _>(move |_, ()| {
            let snapshot = phase_room.subscribe().latest();
            let health = snapshot.state.health;
            let view = PhaseView {
                tick: snapshot.tick,
                health,
                enraged: (1..=50).contains(&health),
            };
            async move { Ok(view) }
        })?;
```

Read one snapshot so that `tick`, `health` and `enraged` describe the same step. Cloning `Room` shares the simulation task. The handler needs neither mutable game state nor a wait for the next tick. Compare [route registration and dispatch](../../crates/liltwire-app/src/world.rs) with the [room loop](../../crates/liltwire-game/src/lib.rs).

## 3. Test the boundaries and check for unintended damage

Append this test to `src/lib.rs`. Keep it in that file to access the template's test-only `encounter()` function.

```rust
#[tokio::test]
async fn phase_reads_without_damage() -> io::Result<()> {
    for (health, expected) in [(51, false), (50, true), (1, true), (0, false)] {
        let mut target = encounter();
        target.score.health = health;
        let (room, owner) = Room::spawn(target, RoomConfig::default())?;
        let world = game(room.clone(), 2)?;
        let keys = keys()?;
        let mut player = world.local_client(&keys[..32]).await?;

        let view = player.call::<Phase>(()).await?;
        assert_eq!((view.health, view.enraged), (health, expected));
        assert_eq!(player.call::<Inspect>(()).await?.health, health);

        player.logout().await?;
        room.shutdown();
        let final_state = owner.await.map_err(io::Error::other)?;
        assert_eq!(final_state.score.health, health);
    }
    Ok(())
}
```

```sh
cargo +stable test --locked --lib phase_reads_without_damage
cargo +stable test --locked --lib
```

The first command should run one test. The second should pass all three. Each case starts a fresh room at a chosen health value, so the test needs no sleeps. `Inspect` checks the current snapshot. Checking health again after the room drains catches an accidental attack that was still queued when the snapshot was read.

[`World::local_client`](../../crates/liltwire-app/src/client.rs) exercises authentication, encoding, decoding and dispatch over an in-memory stream. Step 5 covers the TCP connection.

## 4. Update the client and check the original protocol

Use the [play client template](../../tools/liltwire-cli/templates/play.rs) for reference. In the generated `src/bin/play.rs`, replace the `use coop_game` line with the following import.

```rust
use coop_game::{Hit, Phase, keys};
```

Keep `Client::login`. Replace the lines from `let before` through `client.logout().await` inclusive with this block. Keep the final closing brace of `main`.

```rust
    let before = client.call::<Phase>(()).await?;
    let after = client.call::<Hit>(()).await?;
    println!(
        "player={} tick={} health={} enraged={} -> health={}",
        client.player(),
        before.tick,
        before.health,
        before.enraged,
        after.health
    );
    client.logout().await
```

The printed `tick` and enrage flag describe the **pre-attack** snapshot. Health after the arrow comes from the `Hit` reply. Other players may act between the calls, so use that reply to display the outcome.

In terminal A, compare the game against the [frozen v1 declarations](../../crates/liltwire-protocol/tests/fixtures/encounter_v1.rs) first, then generate the v2 client files.

```sh
cargo +stable run --locked --manifest-path "$framework/Cargo.toml" -p liltwire-cli -- \
  protocol check "$framework/crates/liltwire-protocol/tests/fixtures/encounter_v1.rs" src/lib.rs
cargo +stable run --locked --manifest-path "$framework/Cargo.toml" -p liltwire-cli -- \
  protocol src/lib.rs target/phase-sdk --version 2
cat target/phase-sdk/protocol.md
```

Expect `compatible with 2 routes and 0 events`. That count covers the two baseline routes. The generated `protocol.md` should list three, including `encounter.phase` at ID 3. The same directory contains `sdk.rs` and `sdk.ts`. The check compares declarations. Step 3 verifies that the World actually mounted the route. If a later protocol edit changes the output, use a fresh output directory.

## 5. Reload the rules and observe the transition

In terminal A, start the monolith from the game directory and leave it running.

```sh
cargo +stable run --locked --bin monolith
```

Start **terminal B at the framework repository root**. Enter the same game directory and check for `HTTP/1.1 204 No Content`. Wait to attack until the new rules are active.

```sh
cd ../phase-game
curl -i http://127.0.0.1:17001/readyz
```

Replace the entire contents of the game's `rules.toml` in your editor and save. The initial revision is 1. If you already edited the file, choose a revision higher than the active one.

```toml
revision = 2

[values]
damage = 50
```

The server checks the file once a second. When terminal A logs `applied rules revision 2`, run these commands in order in terminal B. Each client logs in, queries the phase, attacks once and logs out.

```sh
cargo +stable run --locked --bin play -- 1
cargo +stable run --locked --bin play -- 2
cargo +stable run --locked --bin play -- 1
```

For a fresh encounter with no other attacks, compare the results below. The `tick` varies with elapsed time.

| Player | `health` before | `enraged` | `health` after |
| --- | ---: | --- | ---: |
| 1 | 100 | false | 50 |
| 2 | 50 | true | 0 |
| 1 | 0 | false | 0 |

In terminal B, run `curl -fsS http://127.0.0.1:17001/metrics | grep liltwire_world_commands_total`. Expect `6` for three queries and three attacks. Press Ctrl+C in terminal A when done. A restart resets health and loads the saved rules from disk. To restore one point of damage per attack, publish `damage = 1` at a higher revision.

## 6. Troubleshoot and verify

| Symptom | First check |
| --- | --- |
| `UnknownRoute` | Confirm that `Combat::register` registers ID 3. Restart the old server process. The rules watcher only reloads TOML |
| First hit still deals 1 damage | Check the game directory and the publication log. The [config center](../../crates/liltwire-app/src/config.rs) rejects older revisions or different values at the same revision. The template accepts damage from 1 to 100. Failed reloads preserve the last valid rules |
| `Address already in use` | Stop the old instance or edit `game.toml` before startup and adjust the admin port in the curl commands |
| Missing `config/players.key` | From the game directory, run `cargo +stable run --locked --manifest-path "$framework/Cargo.toml" -p liltwire-cli -- dev-keys --dir .`. Keep these development credentials local and out of Git |
| Attack times out | Queued attacks can still take effect. The room deduplicates attacks per player within one tick. Check the outcome before retrying in a later tick, which may deal damage again |

In terminal A, run `cd "$framework"` to return to the **framework repository root**. Open the local API reference with `cargo +stable doc --locked -p liltwire-app -p liltwire-game --no-deps --open`. Search for `Client::call`, `Room::try_send` or `ConfigCenter` for error handling and examples. Run the documentation tests and a short reconnect simulation with these commands.

```sh
cargo +stable test --locked --doc -p liltwire-app -p liltwire-game
cargo +stable simulate local 10 10
```

The last simulation line should show `players=10`, `resumed=10`, positive `replies` and `failures=0`. It covers framework reconnection. Steps 3 and 5 cover the custom gameplay. Continue with [split deployment](user-guide.md), [system regression](regression.md) or the [production checklist](production-readiness.md).
