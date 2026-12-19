# Build your first game with Liltwire

[简体中文](../zh/user-guide.md) · [Implementation guide](README.md) · [Contributing](contributing.md)

Use this guide to make a game with the framework. You will create a standalone Cargo project, run two players against the same target, change damage while the game is running and add a command. The first match runs locally without a database, gateway cluster or telemetry service.

## 1. Generate a project from a checkout

Install Git, stable Rust and Cargo. The [workspace](../../Cargo.toml) requires Rust 1.100.1 or newer. TLS dependencies may require a native C toolchain and CMake. If you already have a checkout, start with the third command at its root.

```sh
git clone https://github.com/houseme/liltwire.git
cd liltwire
rustc +stable --version
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game --dry-run
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game
cd ../my-game
cargo +stable test
```

`--dry-run` lists the planned files. Choose a new or empty directory. `all` includes both layouts. Choose `monolith` or `split` for just one. The first test run creates the game's own `Cargo.lock`. Run subsequent commands in `my-game` unless stated otherwise.

| Generated file | Purpose |
| --- | --- |
| `Cargo.toml` | Local path dependency on the framework. Update the `liltwire-app` path if you move the checkout |
| [`src/lib.rs`](../../tools/liltwire-cli/templates/lib.rs) | `Combat` registers commands and `Encounter` owns state and resolves attacks |
| [`src/bin/play.rs`](../../tools/liltwire-cli/templates/play.rs) | Login, inspect, attack and logout |
| [`game.toml`](../../tools/liltwire-cli/templates/game.toml) | Listener addresses and capacity read at startup. Default capacity is 64 |
| [`rules.toml`](../../tools/liltwire-cli/templates/rules.toml) | Rules and revision that can change during play |
| `config/players.key` | Two local test identities, excluded from Git. Never print, commit or use them as production credentials |

## 2. Check that both players share a match

Start the service in terminal A and leave it running.

```sh
cargo +stable run --locked --bin monolith
```

In terminal B, enter the same game directory and run these commands in order.

```sh
curl -i http://127.0.0.1:17001/readyz
cargo +stable run --locked --bin play -- 1
cargo +stable run --locked --bin play -- 2
curl -fsS http://127.0.0.1:17001/metrics
```

Readiness returns HTTP 204. With default rules, the first player sees `health=100 -> 99` and the second sees `health=99 -> 98`. Tick numbers vary. Each client sends `Inspect` and then `Hit`, so `liltwire_world_commands_total` should be 4 after just these two runs. The match outlives each client and resets when you restart the simulation.

## 3. Change damage without restarting

While the service is running, replace the full contents of `rules.toml` with the configuration below. The initial revision is 1. If you have already edited it, choose a higher revision.

```toml
revision = 2

[values]
damage = 3
```

The server polls once per second. After `applied rules revision 2` appears, run `cargo +stable run --locked --bin play -- 1` again. Continuing the same match with no intervening attacks should take health from 98 to 95. Damage must be 1 through 100. Invalid or conflicting revisions leave the last valid rules active. The simulation ticks every 50 ms and counts each player's damage at most once per tick.

## 4. Add your own command

Stop the service with Ctrl+C. These commands assume sibling framework and game directories and use the checkout's CLI without a global installation.

```sh
cargo +stable run --locked --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- module inventory --dir .
cargo +stable run --locked --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- route inventory.list_items --id 100 --dir . --dry-run
cargo +stable run --locked --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- route inventory.list_items --id 100 --dir .
cargo +stable test --locked registered_command
```

The first route mounts the module. Open the generated `src/inventory/list_items.rs` and compare it with the [route template](../../tools/liltwire-cli/templates/route.rs). The generated test sends `value = 42` through an in-memory client and checks the returned player ID and value. Replace `Request` with query parameters and `Response` with the item list. Use `ctx.player` for identity and update the test. For shared mutations, follow `Hit` by enqueueing work and waiting for the room's reply.

Command IDs are unique nonzero `u16` values. The sample reserves 1 and 2. Preserve the scaffold markers. Coordinate Postcard schema changes between clients and servers. See the [CLI](../../tools/liltwire-cli/README.md) and [application](../../crates/liltwire-app/README.md) guides.

## 5. Switch layouts and troubleshoot

Stop the monolith. In separate terminals start `cargo run --bin world` and then `cargo run --bin gateway`. World uses 18000 and admin port 18001. Gateway uses 17000 and 17001. Repeat the client commands from step 2. If you kept the new rules, the first hit after restart takes health from 100 to 97.

| Symptom | Action |
| --- | --- |
| Address in use | Stop the old process or change `game.toml` and restart the affected services |
| `/healthz` returns 204 but `/readyz` returns 503 | Check that World is running, the gateway points at it and dependency probes pass |
| Missing credentials after cloning a game | In the game directory run `cargo run --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- dev-keys --dir .`. Existing files are preserved |
| Damage stays unchanged | Check the simulation console, file location, revision and allowed value range |
| File logs needed | Set `LILTWIRE_LOG_DIR` before startup. Console logging works without a remote collector |

The demo trusts local loopback. Before deployment, supply real authentication, protected transports and persistence, and exercise disconnect recovery. Continue with [session routing](README.md#session-routing-and-implementation-scope), [storage and pooling](README.md#databases-and-connection-pools) and [observability](README.md#logging-and-observability).
