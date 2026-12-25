# Two-player cooperative game

[简体中文](README.zh-CN.md)

Two authenticated players attack one shared target. The room runs in memory, starts with 100 health and resets when the simulation restarts. The sample uses plaintext loopback connections and local development identities. Run the commands from this generated project root with stable Rust.

## Run a match

Keep the Liltwire checkout available. This project's `Cargo.toml` points to the local `liltwire-app` directory. Adjust that path after moving the framework. If you cloned the game without its ignored `config/players.key`, run `liltwire dev-keys --dir .` once before testing. Install the CLI in the framework checkout with `cargo install --locked --path tools/liltwire-cli` if needed.

Start with `cargo test`. The Rust tests use in-memory streams and do not open listeners. The first build creates `Cargo.lock`. Run the servers below in the foreground and use Ctrl+C to shut them down.

<!-- all -->
**Choose one layout.** Both use the same client port. Stop the current layout before switching. The included deployment manifests select the split layout.

<!-- end -->
<!-- monolith -->
### Single process

The simulation accepts clients directly. Keep this terminal open while you run the players.

```sh
cargo run --bin monolith
```

<!-- end -->
<!-- split -->
### Separate World and Gateway

Start the World first, then the Gateway in another terminal. The World listens on `127.0.0.1:18000` and exposes diagnostics on port `18001`. The Gateway forwards to the World in `game.toml`. Set `LILTWIRE_DISCOVERY` to a trusted TOML discovery snapshot only for interchangeable backends.

```sh
cargo run --bin world
cargo run --bin gateway
```

<!-- end -->
## Verify the result

The client connects to `127.0.0.1:17000`. In a new terminal, check for HTTP 204 and run the clients in sequence.

```sh
curl -i http://127.0.0.1:17001/readyz
cargo run --bin play -- 1
cargo run --bin play -- 2
```

With the default rules and no other attacks, expect `health=100 -> 99` and `health=99 -> 98`. Tick numbers vary. The client inspects the latest score, requests one attack and logs out. If a port is busy, adjust the addresses in `game.toml` and update the probes before restarting.

## TLS and mutual authentication

The default uses plain loopback. Set each variable per process to a standalone TOML file with top-level fields. PEM paths resolve against that file. Mount private keys read-only, put the leaf first in certificate chains and restart after changes.

- For listeners set `LILTWIRE_LISTENER_TLS=config/tls/edge.toml` with `cert` and `key` paths. Add `client_ca` to require a client certificate.
- For players set `LILTWIRE_CLIENT_TLS=config/tls/player.toml` with `ca` and the expected `server_name`. For mTLS provide both player `cert` and `key`. Game credentials are still required.
- For diagnostics set `LILTWIRE_ADMIN_TLS=config/tls/admin.toml` with `cert`, `key` and a dedicated `client_ca`. Replace the HTTP probe above with an HTTPS probe using an operator certificate.

<!-- split -->
In split mode first set `LILTWIRE_LISTENER_TLS=config/tls/world.toml` on the World with a `client_ca` trusting Gateway nodes. On the Gateway set both the frontend `LILTWIRE_LISTENER_TLS` and `LILTWIRE_BACKEND_TLS=config/tls/upstream.toml`. Use the client fields for the upstream, verifying the World service name and presenting the Gateway certificate and key.

<!-- end -->
## Change the game

- `src/lib.rs` defines `Encounter` and `Combat`. The client sends an empty `Hit` request. The server derives identity from the verified session and applies damage at most once per player per 50 ms tick. All requests in that tick receive the final score. `Inspect` reads the latest published view.
- The simulation polls `rules.toml` once a second. For a fresh game, change the top-level `revision` to 2 and `damage` under `[values]` to 3. Publish by atomic replacement. After the update log appears, each hit removes three health points. Accepted damage is 1 through 100. Invalid, stale or conflicting revisions keep the last working rules.
- `game.toml` supplies addresses and capacity at startup. The default capacity is 64. The sample has just two accounts. `config/players.key` contains two distinct 32-byte credentials and is excluded from Git. Keep the file private. Before exposing a service, add real account verification, protected transport and persistent game state.

## Add a module and route

Use the installed CLI from this directory. Review the preview before publishing edits.

```sh
liltwire module inventory --dir .
liltwire route inventory.list_items --id 100 --dir . --dry-run
liltwire route inventory.list_items --id 100 --dir .
cargo test
```

The first route mounts the module in `src/lib.rs`. Edit the request, response, handler and test in `src/inventory/list_items.rs`. Keep the Combat mount and `liltwire:routes` marker intact for subsequent changes. Use lowercase snake_case and a unique ID from 1 through 65535. IDs 1 and 2 are taken. The CLI checks literal `Route` declarations. World registration catches conflicts involving macros or computed constants.

## Diagnostics and deployment

On Unix, SIGTERM and Ctrl+C start normal shutdown for the monolith, World and Gateway. Budget time for sessions and modules to exit. Enable `adapters` and a storage feature for `liltwire_app::rollout::RolloutStore` with fixed routes. The host supplies trusted login and resume verification.

INFO logs go to stdout by default. Set `LILTWIRE_LOG_DIR` for UTC and size rotation and `LILTWIRE_LOG_STDOUT=false` for files only. Read `GET /metrics` and `GET /observability.pb` on the admin address. For remote export, enable `--features otlp` with `LILTWIRE_OTLP_ENDPOINT` or `--features profiling` with `LILTWIRE_PYROSCOPE_URL` on a supported target.

See `DEPLOY.md` in the generated project for Docker BuildKit, Compose and local Kubernetes instructions. The manifests keep traffic on loopback and mount the development key at runtime. Use one replica for this in-memory match.

## Check business modules and generate an SDK

For native Tellus trees, implement an actor using `liltwire_app::tellus` and register its root with `routes.tellus("parties", 64, root)?`. Test with `cargo +stable test --features tellus`. This feature defaults to off. Call `world.start().await?` before local login and `world.stop().await?` after sessions end. Server manages both.

In the generated project, run `cargo +stable test --features profile` to exercise ticket login and the profile route. With the installed CLI, run `liltwire protocol src ../game-sdk --version 1`. Keep output outside the input tree. Supply the static declarations for one application. Routes mounted from dependencies require their own source input.
