# Liltwire

[简体中文](README.zh-CN.md) · [Implementation guide](docs/en/README.md) · [Roadmap in Chinese](ROADMAP.md) · [Apache-2.0](LICENSE)

Liltwire is a Rust framework for multiplayer game servers. Define typed commands in a World, let one room task update the simulation and send each player the state they may see. Start with one process, then run the same game behind a separate Gateway. The networking library, room runtime and cluster directory also work independently.

[Quick development guide](docs/en/quick-development.md) · [Framework user guide](docs/en/user-guide.md) · [Contributor guide](docs/en/contributing.md) · [Developer guide](docs/en/developer-guide.md) · [Small-instance Spot validation](docs/en/spot-validation.md)

For [system regression](docs/en/regression.md), run `cargo +stable regression && cargo +stable simulate local 10 10` in the repository root. In Codex use [`$liltwire-regression`](.agents/skills/liltwire-regression/SKILL.md) to select additional checks for your change.

Review the [production readiness checklist](docs/en/production-readiness.md) for package gaps, shared rollouts, draining, delivery retries and the P0 checks relevant to your deployment.

Select [game services](#optional-game-services) for character profiles, party matching and season rewards. Generate Rust and TypeScript clients with the CLI. Use [local diagnostics and OTLP](#runtime-diagnostics-and-otlp) to inspect latency, in-flight work and logging pressure.

The [live services example](crates/liltwire-app/examples/live_services.rs) exercises party matching, guild chat, seasonal awards and a simulated purchase. Run `cargo +stable run --locked -p liltwire-app --features social,commerce,leaderboard --example live_services`. See [optional services and recovery](crates/liltwire-app/README.md#persistent-services-and-optional-domains).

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
| [liltwire-actor](crates/liltwire-actor/README.md) | Serialize service messages, bound queues and supervise recovery and shutdown in a World |
| [liltwire-cli](tools/liltwire-cli/README.md) | Generate a game, add modules and routes, pack or query data tables |
| [liltwire](crates/liltwire/README.md) | Select a transport, set framing and queue limits, or use the payload codec |
| [liltwire-game](crates/liltwire-game/README.md) | Run fixed-step simulations, match players, compute visibility and replay input |
| [liltwire-tables](crates/liltwire-tables/README.md) | Compile spreadsheets, build indexes and switch immutable data at tick boundaries |
| [liltwire-gateway](crates/liltwire-gateway/README.md) | Admit and resume sessions, [run canaries, blue-green cutovers and A/B tests](crates/liltwire-gateway/README.md#canary-releases-blue-green-cutover-and-ab-tests), inspect capacity and hand off connections |
| [liltwire-providers](crates/liltwire-providers/README.md) | Refresh routing from files, DNS or storage and integrate optional identity, notification and payment providers |
| [liltwire-adapters](crates/liltwire-adapters/README.md) | Choose admission, online presence, discovery, messaging and outbox implementations |
| [liltwire-cluster](crates/liltwire-cluster/README.md) | Assign rooms to nodes, renew leases, transfer whole rooms and deliver messages |
| [liltwire-storage](crates/liltwire-storage/README.md) | Share bounded database pools, persist checkpoints and conditionally update values |
| [liltwire-logging](crates/liltwire-logging/README.md) | Rotate asynchronous local logs and observe dropped records and I/O errors |
| [liltwire-observability](crates/liltwire-observability/README.md) | Initialize logs, metrics, OTLP traces and optional CPU profiling |

Follow the [application walkthrough](crates/liltwire-app/README.md) and [end-to-end tests](crates/liltwire-app/tests/framework.rs) to add gameplay. The [scaffolding code](tools/liltwire-cli/src/scaffold.rs) shows how the CLI updates modules. The [advanced guide](crates/liltwire-app/EVOLUTION.md) and [container deployment notes](tools/liltwire-cli/templates/deploy/DEPLOY.md) are in Chinese.

## Run a supervised service

Use a [local actor](crates/liltwire-actor/README.md) for shared state that changes on requests. The [first-win example](crates/liltwire-app/examples/reward.rs) registers a required actor with `Routes::actor` and checks that reopening the ledger and repeating the request produces just one grant. Keep fixed-step simulation in `Room`.

```sh
cargo +stable run --locked -p liltwire-app --example reward
cargo +stable test --locked -p liltwire-app --test framework supervised_actor
```

The second command exercises a split Gateway and World on loopback. During actor recovery the World rejects new sessions and reports 503 on `/readyz`. The Server exits with an error when the restart budget runs out. Automatic restart is disabled by default.

### Native Tellus trees

Enable `tellus` to run a [Tellus 0.6.0](https://crates.io/crates/tellus/0.6.0) `ActorSystem` directly under `Routes::tellus`. The independent async actor remains the default. Start with the [party voting example](crates/liltwire-app/examples/tellus_party.rs) for child entities and idle passivation. Keep handlers that await database or ledger work on `Routes::actor`. Review [delivery, timeout and shutdown behavior](crates/liltwire-actor/README.md#choose-a-runtime) before choosing.

```sh
cargo +stable run --locked -p liltwire-app --features tellus --example tellus_party
cargo +stable test --locked -p liltwire-app --features tellus --test tellus
```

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

### Gateway TLS and mTLS

In the [standalone configuration](gateway.toml), `[tls]` protects TCP, WSS, QUIC and WebTransport, `[backend_tls]` verifies the World and `[admin_tls]` secures loopback diagnostics. Set `client_ca` on the frontend to require mutual TLS. The default examples still use loopback. See [certificates and rotation](crates/liltwire-gateway/README.md#gateway-tls-and-mtls) and [application and template setup](crates/liltwire-app/README.md#tls-and-mtls).

## Persistence and diagnostics

The [root manifest](Cargo.toml) owns dependency versions and shared features. Select `postgres`, `mysql`, `redis` or `fjall` on `liltwire-app` for storage. Share handles across players and budget the sum of all service pools. See [database setup and failure handling](docs/en/README.md#databases-and-connection-pools) and the [player score example](crates/liltwire-storage/examples/player_store.rs).

The gateway and generated services log to stdout by default. Set `LILTWIRE_LOG_DIR` to rotate files outside your source tree. The following command starts the development gateway. For a playable room, start the [room backend](crates/liltwire-gateway/examples/room_backend.rs) first in a separate terminal.

```sh
LILTWIRE_LOG_DIR="$HOME/liltwire-logs" cargo +stable run --locked -p liltwire-gateway -- serve room.toml
```

Read the [observability guide](docs/en/README.md#logging-and-observability) for retention, Prometheus, Protobuf diagnostics, OTLP and Pyroscope. Exporters require both a Cargo feature and a destination. Keep credentials and player payloads out of logs.

## Runtime diagnostics and OTLP

Run the [ticketed World example](crates/liltwire-app/examples/telemetry.rs) from the repository root. With no export endpoint, the first command prints local diagnostics. The second decodes all three signals at a temporary loopback receiver. Neither requires an external collector.

```sh
cargo +stable run --locked -p liltwire-app --features otlp --example telemetry
cargo +stable test --locked -p liltwire-observability --features otlp --test otlp
```

The example issues two `party.ready` commands and deliberately rejects one. Expect `liltwire_operations_total{operation="command"} 2`, `liltwire_failures_total{operation="command"} 1` and zero in-flight commands at exit. A generated monolith serves `GET /metrics` and `GET /observability.pb` on its admin port.

For an existing OTLP/HTTP collector supply the base URL. Exporters append `/v1/traces`, `/v1/logs` and `/v1/metrics`. In a generated game, use the same environment with `cargo run --features otlp --bin monolith`.

```sh
LILTWIRE_OTLP_ENDPOINT=http://127.0.0.1:4318 \
LILTWIRE_METRICS_RECORDER=true \
LILTWIRE_TRACE_SAMPLE_RATIO=1 \
OTEL_METRIC_EXPORT_INTERVAL=10000 \
LILTWIRE_LOG_LEVEL=info \
  cargo +stable run --locked -p liltwire-app --features otlp --example telemetry
```

| Signal | What to check |
|---|---|
| Sessions and commands | Nested `liltwire.operation` spans in one process. Resolved routes record `route.name` and time before route execution in `dispatch.wait_us`. Failed commands record `error.type`. The game protocol does not propagate cross-process trace context |
| Game and framework metrics | `metrics` 0.25 macros use `metrics-opentelemetry` 0.25033.1 and the same OpenTelemetry 0.33 provider. The example increments `game.ready{mode="duo"}` once. Custom series stay separate from local scrape endpoints |
| Performance and log pressure | OTLP reports `liltwire.operation.duration` in milliseconds. Local duration totals use microseconds. Monitor `liltwire_operations_in_flight`, `liltwire_log_queued_bytes`, `liltwire_log_records_dropped_total` and `liltwire_log_io_errors_total` |

Set `LILTWIRE_METRICS_RECORDER=false` if the host owns a recorder. Business macros then use the host recorder while built-in metrics still reach the service collector. Root trace sampling accepts 0 through 1. Children inherit the parent decision. Logs and metrics are independent. See [configuration, lifecycle and naming](crates/liltwire-observability/README.md).

With the `otlp` feature, use `liltwire_app::observability::metrics` to access the matching facade. Bind handles after initialization. Hosts using `init` can also call `guard.meter("game")` to create native instruments on this provider without modifying OpenTelemetry globals. The SDK metric interval defaults to 60,000 ms. Await shutdown to flush short runs.

## Local load checks

Build once and compare the same 50,000 local dispatches with observability off and on. Start with remote endpoints unset. Repeat with an active collector to measure the cost of export separately.

```sh
cargo +stable build --locked --release -p liltwire-app --features otlp --example dispatch_perf
target/release/examples/dispatch_perf
target/release/examples/dispatch_perf --observe
```

For concurrent game clients and a separate telemetry queue workload, run the following examples.

```sh
cargo +stable run --locked --release -p liltwire-app --features api --example service_load -- 32 200
cargo +stable run --locked --release -p liltwire-analytics --example ingest_load -- 4 50000 1024
```

The first runs 200 rounds of profile reads, score queries and repeated claims for 32 clients. Check 19,200 requests, 32 grants and the P50/P95/P99 latencies. The second submits 50,000 events on each of four threads and reports drops and drain time. Both measure in-memory paths. The [load guide](docs/en/user-guide.md#9-load-testing-and-interpretation) also covers matchmaking, ledger, TCP gateway, directory and storage workloads.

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

The examples trust loopback. Supply real authentication, protected transports and persistent state before serving remote players. RC4 exists for legacy compatibility only. A session handoff can keep the frontend connection. A shared room moves as a unit, after which players reconnect and authenticate again. The default coordinator uses memory. For single-authority persistence, see [unplanned restart, payment settlement and revocation](docs/en/production-readiness.md#unplanned-coordinator-restart). Fence external writes by owner epoch and validate cross-host failures before rollout.
