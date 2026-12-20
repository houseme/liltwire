# Liltwire

[简体中文](README.zh-CN.md) · [Implementation guide](docs/en/README.md) · [Apache-2.0](LICENSE)

Liltwire is a Rust framework for multiplayer game servers. Define typed commands in a World, let one room task update the simulation and send each player the state they may see. Start with one process, then run the same game behind a separate Gateway. The networking library, room runtime and cluster directory also work independently.

[Framework user guide](docs/en/user-guide.md) · [Contributor guide](docs/en/contributing.md)

## Play a local match

Use [stable Rust](rust-toolchain.toml) with Cargo. The [workspace](Cargo.toml) specifies Rust 1.100.1 and edition 2024. The TLS stack needs a native build toolchain. The Protobuf build uses `protox` and needs no system `protoc`. The examples require no account service, database or remote telemetry receiver.

From the repository root, generate an editable project in a new or empty directory. Append `--dry-run` to the first command to preview the file list. Running the server keeps this terminal occupied.

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game
cd ../my-game
cargo +stable test
cargo +stable run --bin monolith
```

In another terminal, enter the generated `my-game` directory. Check readiness and attack the shared target with each player in sequence.

```sh
curl -i http://127.0.0.1:17001/readyz
cargo +stable run --bin play -- 1
cargo +stable run --bin play -- 2
```

Expect HTTP 204, then `health=100 -> 99` and `health=99 -> 98` with the default rules. The server decides the damage. In [the template](tools/liltwire-cli/templates/lib.rs), `Combat` registers commands and `Encounter` applies hits once per player per tick. Increase the revision in `rules.toml` when changing damage. Restarting the demo resets the match.

Stop the monolith with Ctrl+C before switching modes. In two terminals in the game directory, run `cargo run --bin world` followed by `cargo run --bin gateway`. The client commands stay the same. Both modes use port 17000 for clients and 17001 for diagnostics. The split World uses 18000 and 18001. Edit `game.toml` before startup to change ports.

The project points to a local checkout of `liltwire-app`. Keep that path valid if you move either directory. The generated `config/players.key` contains two development credentials and is ignored by Git. After cloning a generated game, use `liltwire dev-keys --dir .` with the [installed CLI](tools/liltwire-cli/README.md) to recreate missing keys.

## Follow a ticket through the Gateway

Run the [standalone example](crates/liltwire-app/examples/adapter_gateway.rs) from the repository root. It starts a World and a Gateway on temporary loopback ports, using an in-memory directory and bus. No generated project or external service is needed.

```sh
cargo +stable run --locked -p liltwire-app --features adapters --example adapter_gateway
```

Expect `room=42 queued=1 players=1 sessions=1`. The client verifies the typed push and logs out. The example then checks that no session remains registered. For scoped placement and failure handling, see [session routing](docs/en/README.md#session-routing-and-implementation-scope).

## Workspace guide

| Package | Start here to… |
| --- | --- |
| [liltwire-app](crates/liltwire-app/README.md) | Define typed commands, middleware, lifecycle hooks and versioned rules in a World |
| [liltwire-cli](tools/liltwire-cli/README.md) | Generate a game, add modules and routes, pack or query data tables |
| [liltwire](crates/liltwire/README.md) | Select a transport, set framing and queue limits, or use the payload codec |
| [liltwire-game](crates/liltwire-game/README.md) | Run fixed-step simulations, match players, compute visibility and replay input |
| [liltwire-tables](crates/liltwire-tables/README.md) | Compile spreadsheets, build indexes and switch immutable data at tick boundaries |
| [liltwire-gateway](crates/liltwire-gateway/README.md) | Admit and resume sessions, route clients, inspect capacity and hand off connections |
| [liltwire-providers](crates/liltwire-providers/README.md) | Refresh routing from files, DNS or storage and integrate optional identity, notification and payment providers |
| [liltwire-adapters](crates/liltwire-adapters/README.md) | Choose admission, online presence, discovery, messaging and outbox implementations |
| [liltwire-cluster](crates/liltwire-cluster/README.md) | Assign rooms to nodes, renew leases, transfer whole rooms and deliver messages |
| [liltwire-storage](crates/liltwire-storage/README.md) | Share bounded database pools, persist checkpoints and conditionally update values |
| [liltwire-logging](crates/liltwire-logging/README.md) | Rotate asynchronous local logs and observe dropped records and I/O errors |
| [liltwire-observability](crates/liltwire-observability/README.md) | Initialize logs, metrics, OTLP traces and optional CPU profiling |

Follow the [application walkthrough](crates/liltwire-app/README.md) and [end-to-end tests](crates/liltwire-app/tests/framework.rs) to add gameplay. The [scaffolding code](tools/liltwire-cli/src/scaffold.rs) shows how the CLI updates modules. The [advanced guide](crates/liltwire-app/EVOLUTION.md) and [container deployment notes](tools/liltwire-cli/templates/deploy/DEPLOY.md) are in Chinese.

## Optional game services

Start with the [15 runnable examples](docs/en/user-guide.md#7-runnable-examples), then [exercise concurrent clients and telemetry backpressure](docs/en/user-guide.md#9-load-testing-and-interpretation).

Enable individual features by name in `liltwire-app` or a generated project. They are off by default. Protocol generation runs through the CLI. The host mounts services, verifies identity and selects storage. See the [shared World and HTTP routes](crates/liltwire-app/src/business.rs) and [settlement recovery test](crates/liltwire-app/tests/settlement.rs).

| Area | Modules |
| --- | --- |
| Player services | [profile](crates/liltwire-profile/README.md) · [economy](crates/liltwire-economy/README.md) · [matchmaking](crates/liltwire-matchmaking/README.md) · [leaderboard](crates/liltwire-leaderboard/README.md) |
| Governance | [trust](crates/liltwire-trust/README.md) · [moderation](crates/liltwire-moderation/README.md) · [ops](crates/liltwire-ops/README.md) |
| Live operations | [eventbus](crates/liltwire-eventbus/README.md) · [progression](crates/liltwire-progression/README.md) · [mailbox](crates/liltwire-mailbox/README.md) · [scheduler](crates/liltwire-scheduler/README.md) · [flags](crates/liltwire-flags/README.md) |
| Clients and data | [api](crates/liltwire-api/README.md) · [protocol](crates/liltwire-protocol/README.md) · [analytics](crates/liltwire-analytics/README.md) |

```sh
cargo +stable test --locked -p liltwire-app --features api,moderation --test business
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement
cargo +stable run --locked -p liltwire-cli -- protocol tools/liltwire-cli/templates/lib.rs target/encounter-sdk --version 1
```

## Compile game tables

Run from the repository root. The [table tools](crates/liltwire-tables/README.md) accept CSV, XLS, XLSX, XLSM, XLSB and ODS input. Choose an unused output filename. The sample preserves the text key `001`. The lookup example prints the health bonuses for `001` and `003`.

```sh
cargo +stable run --locked -p liltwire-cli -- table pack crates/liltwire-tables/examples/items.csv items.bin
cargo +stable run --locked -p liltwire-cli -- table get items.bin items id 001 name
cargo +stable run --locked -p liltwire-tables --example lookup -- items.bin
```

A game can build an in-memory index and adopt a new catalog revision at a tick boundary. The [optional application codec](crates/liltwire/src/codec.rs) uses CRC32C and can compress with LZMA2. Both peers must agree to use it inside an existing frame. The legacy path offers `simd` with `fearless_simd` or `simd-wide` with `wide`.

## Try a transport

Each example starts both peers on temporary loopback ports, verifies the reply and exits. TLS, QUIC and WebTransport generate temporary certificates in memory and verify the server identity. No gateway process is needed.

```sh
cargo +stable run --locked -p liltwire --no-default-features --features tcp --example tcp_echo
cargo +stable run --locked -p liltwire --no-default-features --features udp --example udp_echo
cargo +stable run --locked -p liltwire --no-default-features --features websocket --example websocket_echo
cargo +stable run --locked -p liltwire --no-default-features --features tls --example tls_echo
cargo +stable run --locked -p liltwire --no-default-features --features quic --example quic_echo
cargo +stable run --locked -p liltwire --no-default-features --features webtransport --example webtransport_echo
```

| Example | Behavior to inspect |
| --- | --- |
| [TCP](crates/liltwire/examples/tcp_echo.rs) | Length framing, FIFO drain and EOF |
| [UDP](crates/liltwire/examples/udp_echo.rs) | Fixed-peer client and replies to individual source addresses |
| [WebSocket](crates/liltwire/examples/websocket_echo.rs) | HTTP upgrade, binary messages and close frames |
| [TLS](crates/liltwire/examples/tls_echo.rs) | TLS 1.3, certificate chain and service name validation |
| [QUIC](crates/liltwire/examples/quic_echo.rs) | Reliable control stream and admission-gated datagrams |
| [WebTransport](crates/liltwire/examples/webtransport_echo.rs) | HTTP/3 session with a client-initiated bidirectional stream |

## Persistence and diagnostics

The [root manifest](Cargo.toml) owns dependency versions and shared features. Select `postgres`, `mysql`, `redis` or `fjall` on `liltwire-app` for storage. Share handles across players and budget the sum of all service pools. See [database setup and failure handling](docs/en/README.md#databases-and-connection-pools) and the [player score example](crates/liltwire-storage/examples/player_store.rs).

The gateway and generated services log to stdout by default. Set `LILTWIRE_LOG_DIR` to rotate files outside your source tree. The following command starts the development gateway. For a playable room, start the [room backend](crates/liltwire-gateway/examples/room_backend.rs) first in a separate terminal.

```sh
LILTWIRE_LOG_DIR="$HOME/liltwire-logs" cargo +stable run --locked -p liltwire-gateway -- serve room.toml
```

Read the [observability guide](docs/en/README.md#logging-and-observability) for retention, Prometheus, Protobuf diagnostics, OTLP and Pyroscope. Exporters require both a Cargo feature and a destination. Keep credentials and player payloads out of logs.

## Verify a checkout

Run these commands at the repository root. Integration tests use loopback listeners and temporary directories. External database tests are explicitly opt-in. Follow the [storage](crates/liltwire-storage/README.md), [discovery](crates/liltwire-providers/README.md) and [adapter](crates/liltwire-adapters/README.md) instructions with disposable databases.

```sh
cargo +stable test --locked --workspace --all-features
cargo +stable fmt --all --check
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable doc --locked --workspace --all-features --no-deps
cargo +stable run --locked -p liltwire-game --example arena
cargo +stable run --locked -p liltwire-cluster --example cluster_match
cargo +stable run --locked -p liltwire-gateway -- check gateway.toml
cargo +stable run --locked -p liltwire-gateway --example gateway_load -- 32 300 3000
```

The [arena](crates/liltwire-game/examples/arena.rs) verifies matchmaking, movement and replay. The [three-process example](crates/liltwire-cluster/examples/cluster_match.rs) transfers a room and acknowledges a mailbox delivery. The [gateway load example](crates/liltwire-gateway/examples/gateway_load.rs) checks response continuity across a backend drain with 32 clients, 300 requests per phase and a 3,000 ms request timeout.

## Deployment boundaries

The examples trust loopback. Supply real authentication, protected transports and persistent state before serving remote players. RC4 exists for legacy compatibility only. A session handoff can keep the frontend connection. A shared room moves as a unit, after which players reconnect and authenticate again. The coordinator stores its directory and mailboxes in memory. Plan authority recovery, fence external writes by owner epoch and validate cross-host failures before rollout.
