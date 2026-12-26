# Build your first game with Liltwire

[简体中文](../zh/user-guide.md) · [Implementation guide](README.md) · [Contributing](contributing.md)

[Add an enrage indicator](quick-development.md) · [Developer guide](developer-guide.md) · [Small-instance Spot validation](spot-validation.md)

[Gateway TLS and mutual authentication](gateway-tls.md) · [Release checks, alerts and recovery](operations.md)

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

For a service driven by requests, follow the [reward actor](../../crates/liltwire-app/examples/reward.rs). Use `Routes::actor` to serialize updates from multiple players and `ask` to wait for the result. A timeout can follow a committed change. Keep an operation key in the ledger and check the receipt before retrying. See [backpressure, shutdown and load checks](../../crates/liltwire-actor/README.md).

For a native Tellus tree, run `cargo +stable test --features tellus` in a newly generated project. Older games can add `tellus = ["liltwire-app/tellus"]` to their own `[features]`. Mount the `Party` module from the [voting example](../../crates/liltwire-app/examples/tellus_party.rs) in the World. Call `world.start().await?` before local login and `world.stop().await?` after all clients log out in tests. The fixed-step encounter can run alongside the party service.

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

## 6. Connect a character to game services

Run the following commands from the **Liltwire workspace root**. The first three examples create independent memory stores. The fourth exercises shared services in one World.

```sh
cargo +stable run --locked -p liltwire-profile --example edit_character
cargo +stable run --locked -p liltwire-mailbox --example welcome_mail
cargo +stable run --locked -p liltwire-economy --example trade
cargo +stable test --locked -p liltwire-app --features api,moderation --test business
```

Expect `revision=2 stale_write=false` from the profile example. Reload and recompute after a version conflict. The mail and trade examples check the original receipt on replay. Reconcile ambiguous operations with the same key before issuing another grant.

1. In the generated project run `cargo +stable test --features profile`. The fixture creates a ticketed World, persists a character and reads it back. The default encounter still uses development credentials.
2. Scope data to verified region, realm and character IDs. With `api`, mount the same `Arc<Services>` in World and GameApi as in the [cross-channel tests](../../crates/liltwire-app/tests/business.rs). It registers profile, claim and leaderboard routes. Mounting the profile route twice fails.
3. Provide host session verification, revocation and protected transports before deployment. Use the one-time grant for long-lived connection admission. Initialize shared pools at startup and isolate independent economies by namespace.
4. Persist results and publication intents outside the simulation tick. Deduplicate on consumption. The [settlement test](../../crates/liltwire-app/tests/settlement.rs) reopens Fjall before and after grants to verify one task reward and one season reward.

### Exercise parties, seasons and purchases

Run this offline integration example at the framework root. It exits on completion and requires no player credentials, payment account or database.

```sh
cargo +stable run --locked -p liltwire-app --features social,commerce,leaderboard --example live_services
```

Expect `members=2 partitions=2 settled=1 purchases=1 notifications=1`. The example checks a two-player party, settlement across two partitions and a single notification for one purchase. In-memory state disappears on exit. Integrate services explicitly in your game and choose a backend for persistent data.

| Question | Action and expected result |
| --- | --- |
| Are Gateway and World ready? | Check the World on 18001, then the Gateway on 17001 and issue a real attack with play. Use an [operator certificate](gateway-tls.md) for mTLS diagnostics |
| Payment succeeded but delivery is missing | Keep the order ID and ask authorized staff to reconcile the original receipt. Avoid placing a duplicate order. [Disputed orders](production-readiness.md#disputes-before-delivery) pause automatic delivery |
| Scoring is temporarily blocked | Rankings remain readable during expansion. Preserve original results and revisions. Retry in order after publication without changing achievement times |
| Can I report after chat closes? | Report previously received messages by ID during retention. Blocking and leaving groups remain available. Reviews require staff authorization |
| How do I check a small host? | Prepare binaries on a build host, then verify and run them sequentially using the [Spot procedure](spot-validation.md). Measure concurrency separately |

## 7. Runnable examples

Use `cargo +stable run --locked -p liltwire-MODULE --example EXAMPLE`. Each program exits on completion without external databases. The HTTP example binds loopback and protocol generation uses a temporary directory.

| Module | Behavior | Example |
|---|---|---|
| [profile](../../crates/liltwire-profile/README.md) | [Compare profile revisions](../../crates/liltwire-profile/examples/edit_character.rs) | `edit_character` |
| [economy](../../crates/liltwire-economy/README.md) | [Replay a transfer](../../crates/liltwire-economy/examples/trade.rs) | `trade` |
| [matchmaking](../../crates/liltwire-matchmaking/README.md) | [Place a party and a solo player](../../crates/liltwire-matchmaking/examples/party.rs) | `party` |
| [leaderboard](../../crates/liltwire-leaderboard/README.md) | [Freeze and settle a season](../../crates/liltwire-leaderboard/examples/close_season.rs) | `close_season` |
| [mailbox](../../crates/liltwire-mailbox/README.md) | [Deliver and claim an attachment](../../crates/liltwire-mailbox/examples/welcome_mail.rs) | `welcome_mail` |
| [progression](../../crates/liltwire-progression/README.md) | [Advance a daily goal](../../crates/liltwire-progression/examples/daily_goal.rs) | `daily_goal` |
| [flags](../../crates/liltwire-flags/README.md) | [Pin rules across a rollout](../../crates/liltwire-flags/examples/rollout.rs) | `rollout` |
| [analytics](../../crates/liltwire-analytics/README.md) | [Drain sanitized JSON Lines](../../crates/liltwire-analytics/examples/export_session.rs) | `export_session` |
| [protocol](../../crates/liltwire-protocol/README.md) | [Generate a temporary SDK](../../crates/liltwire-protocol/examples/inspect_schema.rs) | `inspect_schema` |
| [eventbus](../../crates/liltwire-eventbus/README.md) | [Dispatch one score exactly once in this process](../../crates/liltwire-eventbus/examples/consume_score.rs) | `consume_score` |
| [trust](../../crates/liltwire-trust/README.md) | [Record a bounded observation](../../crates/liltwire-trust/examples/review_input.rs) | `review_input` |
| [moderation](../../crates/liltwire-moderation/README.md) | [Apply and release a restriction](../../crates/liltwire-moderation/examples/lift_ban.rs) | `lift_ban` |
| [scheduler](../../crates/liltwire-scheduler/README.md) | [Replay a daily window](../../crates/liltwire-scheduler/examples/daily_window.rs) | `daily_window` |
| [ops](../../crates/liltwire-ops/README.md) | [Preview and confirm an audited grant](../../crates/liltwire-ops/examples/preview_reward.rs) | `preview_reward` |
| [api](../../crates/liltwire-api/README.md) | [Serve a loopback profile request](../../crates/liltwire-api/examples/local_profile.rs) | `local_profile` |

## 8. Automated checks

```sh
cargo +stable test --locked --workspace
cargo +stable test --locked --workspace --all-features
cargo +stable test --locked -p liltwire-app --features api --example service_load
cargo +stable test --locked -p liltwire-analytics --example ingest_load
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall,matchmaking,flags --test settlement
cargo +stable test --locked -p liltwire-protocol --test generate -- --include-ignored
RUSTDOCFLAGS="-D missing-docs" cargo +stable doc --locked --workspace --all-features --no-deps
```

Select load program tests explicitly with `--example`. SDK interoperability requires Node.js, tsc and a populated Cargo cache. Run ignored database tests individually against disposable instances as described in the [implementation guide](README.md). Avoid enabling every ignored test across the workspace.

## 9. Load testing and interpretation

```sh
cargo +stable run --locked --release -p liltwire-app --features api --example service_load -- 32 200
cargo +stable run --locked --release -p liltwire-analytics --example ingest_load -- 4 50000 1024
```

**[Service requests](../../crates/liltwire-app/examples/service_load.rs)** take clients (1–256) and rounds per client (at least 2), capped at one million requests. Each client logs in, warms up, waits at a barrier and then reads its profile, queries the first page of scores and claims the same mail each round. Only the first claim credits the account. The program verifies stable receipts and exactly seven units per player, with a 120 second timeout. The reported P50, P95 and P99 pool the three call types. The in-process World measurement excludes login and logout. Measure public network capacity separately.

**[Analytics ingestion](../../crates/liltwire-analytics/examples/ingest_load.rs)** takes producers (1–64), events per producer (ten million total maximum) and capacity (1–65,536). The exporter encodes JSON Lines into a discard sink. Check that accepted plus dropped equals attempts and that every accepted event was exported. Compare capacities 64 and 65,536 and inspect drop percentage and time to drain after producers finish. Drop counts depend on scheduling.

Additional workloads cover matching and ledger operations, dispatch and tick timing, TCP Gateway, cluster placement, online sessions, temporary Fjall and configuration tables.

```sh
cargo +stable run --locked --release -p liltwire-app --features matchmaking,economy,eventbus --example business_perf
cargo +stable run --locked --release -p liltwire-app --example dispatch_perf
cargo +stable run --locked --release -p liltwire-gateway --example gateway_load -- 32 300 3000
cargo +stable run --locked --release -p liltwire-cluster --example directory_load
cargo +stable run --locked --release -p liltwire-adapters --example adapter_perf
cargo +stable run --locked --release -p liltwire-storage --features fjall --example player_store -- fjall 512 4 4 32
cargo +stable run --locked --release -p liltwire-tables --example table_perf
```

For comparisons, build the same driver with identical options in separate release directories. Use the same machine, warm both versions, alternate A1, B1, B2, A2 and record throughput, tail latency, failures and backlog. Check baseline drift first. Diagnose timeouts, listener permissions and failed invariants before interpreting rates. Discard failed runs.
