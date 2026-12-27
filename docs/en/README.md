# Liltwire core implementation and integration guide

[中文](../zh/README.md) · [Repository home](../../README.md) · [System regression](regression.md)

[Developer guide](developer-guide.md) · [Small-instance Spot validation](spot-validation.md) · [Simulations and acceptance](simulation.md)

[Gateway TLS and mutual authentication](gateway-tls.md) · [Release checks, alerts and recovery](operations.md)

[Quick development guide](quick-development.md) · [Build a game](user-guide.md) · [Contribute to the framework](contributing.md)

Two players join the same match. How can each see different targets and only their own inventory? This guide follows the players from matchmaking through the gateway to a shared room and explains how ownership moves between servers. Run the commands from the repository root using [stable Rust](../../rust-toolchain.toml).

| Goal | Entry point | Observable result |
| --- | --- | --- |
| Limit time in the queue | [`Lobby::enqueue_with_timeout`](../../crates/liltwire-game/src/lobby.rs) | Expired players drop out of matchmaking and their slots become available immediately |
| Supervise an asynchronous service | [`Routes::actor`](../../crates/liltwire-app/src/world/actors.rs) and [actor operations](../../crates/liltwire-actor/README.md) | A recovering service rejects new work and changes World and Gateway readiness. Exhaustion stops the server |
| Manage a native Tellus tree | [`Routes::tellus`](../../crates/liltwire-app/src/world/actors.rs) and [party voting](../../crates/liltwire-app/examples/tellus_party.rs) | Enable `tellus` for child actors by trusted party ID. World awaits root initialization and subtree termination |
| Send a view to each player | [`authenticated::serve_with_view`](../../crates/liltwire-gateway/src/authenticated.rs) | One immutable room snapshot produces different visible entities and private fields for each player |
| Inspect backend capacity | [`backends [NAME]`](../../crates/liltwire-gateway/src/main.rs) and [`Gateway::backend_stats`](../../crates/liltwire-gateway/src/discovery.rs) | Distinguish free slots, admission eligibility, circuit state and retirement |
| Roll out by account | [Rollout policy](../../crates/liltwire-gateway/src/rollout.rs) and [two-World test](../../crates/liltwire-app/tests/scoped_gateway.rs) | Target accounts or ramp a percentage, then verify new logins, resume ownership and rollback |

## Session routing and implementation scope

These paths cover the tasks in Elura's [architecture](https://elura.rustyspottedcat.dev/zh/concepts/architecture), [sessions and routing](https://elura.rustyspottedcat.dev/zh/concepts/sessions-and-routing) and [guides](https://elura.rustyspottedcat.dev/zh/guides/). Liltwire uses its own framing, nonzero `u16` command IDs and Postcard payloads. Elura's ELR2, Protobuf commands and C++ and C# clients require protocol adaptation.

| Goal | Implementation | Integration requirements and remaining work |
| --- | --- | --- |
| Login and reconnect | The [ticket registry](../../crates/liltwire-gateway/src/identity/tickets.rs) binds an account, region, realm, character and account generation. Login, resume and renewal have distinct validation rules | Opt in with `World::ticketed`. The issuer stores digests of random grants. After restart, restore account floors from trusted storage and require fresh login. The host supplies HTTP access and refresh tokens |
| Presence, duplicate logins and pushes | [GatewayAdapters](../../crates/liltwire-app/src/infrastructure.rs) supports leases, capacity, replay protection, pushes and kicks. The [directory](../../crates/liltwire-adapters/src/online.rs) counts sessions and distinct characters separately | Share the directory, replay store and messaging across replicas. The directory can allow multiple sessions. One World keeps a single writer for each character. Reconcile close events with live generations |
| Routing and room ownership | A [route table](../../crates/liltwire-gateway/src/routing.rs) checks the exact group, then route 0 in the same region and realm only if that group is absent. [Authority](../../crates/liltwire-app/src/authority.rs) checks the room lease before dispatch | Each connection uses one upstream. Explicitly empty groups, unavailable instances and failed placements cannot redirect a session. Fence external commits by room epoch |
| Realtime simulation | Combine [input recovery](../../crates/liltwire-game/src/netcode/input.rs), [fixed steps](../../crates/liltwire-game/src/simulation.rs), [observer views](../../crates/liltwire-game/src/netcode.rs), [interpolation and predicted entities](../../crates/liltwire-game/src/netcode/presentation.rs) and [link simulation](../../crates/liltwire-game/src/net_sim.rs) | Input ACKs track receipt. Schedule by target tick and reconcile predictions against applied progress. A plain replica requests a full view on a missing base. [BufferedReplica](../../crates/liltwire-game/src/netcode/buffered.rs) can queue future deltas and drain a chain. The host sets a timeout for gaps |
| Operations | [Probes and metrics](../../crates/liltwire-app/src/server.rs), [registration and discovery](../../crates/liltwire-adapters/src/discovery.rs) and [deployment templates](../../tools/liltwire-cli/templates/deploy/DEPLOY.md) | Development runners bind to loopback. Protect the private link, isolate admin listeners and rehearse cross-host failure. The host provides application HTTP endpoints and audited administrative writes |

### Route the same character ID in two realms

1. Verify the account, character and room membership before calling `World::issue_login`. When using the cluster directory, `Authority::ticketed_world` rejects a policy for a different realm.
2. Enable `liltwire-app/adapters`. Bind a fixed snapshot, service route and verifier with `Server::gateway_with_routes`. The verifier can call the issuer's `World::verify_ticket` on the complete first frame. A separate process needs an authenticated lookup channel. Derive region and realm from the verified identity and keep backend names out of client input.
3. The gateway checks the route before reserving a replay key and checks availability again at admission. The World validates and spends the original ticket. Route process-local tickets to their unique issuer. A shared replay store cannot replicate tickets or game state to a second World.
4. Schedule client heartbeats and ticket renewals explicitly. The default ticketed World allows 90 seconds of inactivity. Login and reconnect tickets last 60 and 1,800 seconds respectively. Renewal preserves writer generation and input sequence. Resume requires the same player and room, a newer generation and a nondecreasing sequence. Changing rooms requires fresh login.

The [two-realm test](../../crates/liltwire-app/tests/scoped_gateway.rs) routes character 5 to rooms 101 and 102 across login, renewal and reconnect. The [migration test](../../crates/liltwire-app/tests/realm_world.rs) exercises an existing connection whose original World lost its lease.

```sh
cargo +stable test --locked -p liltwire-app --features adapters --test scoped_gateway --test session_transport --test session_events --test realm_world
cargo +stable test --locked -p liltwire-gateway --test tickets --test routing
cargo +stable run --locked -p liltwire-game --example input_stream
cargo +stable run --locked -p liltwire-game --example interpolation
cargo +stable run --locked -p liltwire-game --example weak_link
```

## Trace a slow player command

First run the [ticketed Gateway example](../../crates/liltwire-app/examples/adapter_gateway.rs). It checks login, typed push delivery and directory cleanup on logout. Then run the [dispatch isolation tests](../../crates/liltwire-app/tests/dispatch_isolation.rs) to distinguish a slow handler from shared capacity pressure.

```sh
cargo +stable run --locked -p liltwire-app --features adapters --example adapter_gateway
cargo +stable test --locked -p liltwire-app --test dispatch_isolation
```

A reconnect waits for any previous command by the same player. Different players use independent locks and share 64 execution permits per World. The five-second command budget includes both waits. Compare `liltwire_world_timeouts_total` with `liltwire_world_panics_total` before retrying. An admitted command may have changed external state even if the client received no reply.

To isolate other costs, measure [presence and outbox work](../../crates/liltwire-adapters/README.md#measure-local-performance), [directory checks during transfers](../../crates/liltwire-cluster/README.md#measure-local-performance) or [table indexing and decoding](../../crates/liltwire-tables/README.md#measure-local-performance). Compare repeated release runs on the same host with the same inputs. These local operations do not measure concurrent player capacity.

## From matchmaking to the client

```mermaid
flowchart LR
    Lobby["Lobby matchmaking"] --> Host["Host selects room"]
    Directory["Cluster directory"] -. "Look up owner" .-> Host
    Host -. "Pin Placement" .-> Gateway
    Client["Client"] --> Transport["liltwire transport"]
    Transport --> Gateway["Gateway"]
    Gateway -->|"Attach / Data"| Backend["Authenticate and decode"]
    Backend -->|"Input"| Room["Room owner"]
    Room -->|"Snapshot per tick"| View["Encode player view"]
    View -->|"Data"| Gateway
    Gateway -->|"Player view"| Client
    Room -. "Full checkpoint" .-> Store["SnapshotStore"]
```

Dotted lines show optional integrations supplied by the host. The lobby and cluster directory keep separate state. The host assigns globally unique room IDs, maps the node returned by the directory to a gateway backend and checks membership and ownership on that node. The default gateway leaves matchmaking and directory lookup to the host.

### 1. Set a matchmaking deadline

[`Lobby`](../../crates/liltwire-game/src/lobby.rs) keeps a FIFO queue for each mode. All modes share one waiting limit. A player can hold one ticket or belong to one room at a time. The following snippet fits inside a function returning `std::io::Result<()>`.

```rust
use liltwire_game::lobby::Lobby;
use std::time::Duration;

let mut lobby = Lobby::new(4, 64, 2)?;
lobby.enqueue_with_timeout(10, 7, Duration::from_secs(30))?;
lobby.enqueue(20, 7)?;
if let Some(room) = lobby.match_room(7)? {
    assert_eq!(lobby.members(room), Some([10, 20].as_slice()));
}
```

- `enqueue` waits indefinitely. `enqueue_with_timeout` uses Tokio's monotonic clock. Zero durations and deadlines that overflow return `InvalidInput`.
- Tickets expire at the deadline. The lobby indexes tickets by deadline and removes the index entry on cancellation or a successful match. A player who queues again gets a fresh deadline.
- Enqueueing, cancelling, matching, creating a room and joining one all reclaim expired tickets. `waiting_count()` counts live tickets. Call `purge_expired()` during idle periods to reclaim entries and get the count removed by that call. The host handles notifications. There is no background cleanup task.
- `match_room` returns `Ok(None)` if too few players are waiting. A full group with no available room gets `WouldBlock`. Live tickets retain their order and their deadlines keep running. After a match, the host starts the simulation and can call `close(room)` to release the roster if startup fails.

[Matchmaking tests](../../crates/liltwire-game/tests/gameplay.rs) use virtual time to cover the exact deadline, shared capacity across modes, cancellation followed by requeueing and exhausted room capacity.

### 2. Connect and select a backend

The [network crate](../../crates/liltwire/Cargo.toml) enables `legacy-rc4` and `udp` by default. The former includes `tcp`. The host supplies legacy keys. See the [transport examples](../../crates/liltwire/examples) for individual features. The [development gateway](../../crates/liltwire-gateway/src/frontends.rs) binds only to loopback addresses.

| Transport | Message boundaries between client and gateway |
| --- | --- |
| [TCP](../../crates/liltwire/src/tcp.rs) / [TLS](../../crates/liltwire/src/tls.rs) | A four-byte little-endian length includes the prefix itself. Development defaults to loopback TCP. Configure TLS 1.3 and client authentication independently on the [frontend, backend and diagnostics](../../crates/liltwire-gateway/README.md#gateway-tls-and-mtls) |
| [WebSocket](../../crates/liltwire/src/websocket.rs) | Each nonempty binary message carries one payload. A browser's Origin header must match the configured origin |
| [UDP](../../crates/liltwire/src/udp.rs) | The development gateway tracks peers by source address, accepts 1 to 1200 bytes, expires peers after 30 seconds without input and may drop packets under load |
| [QUIC](../../crates/liltwire/src/quic.rs) / [WebTransport](../../crates/liltwire/src/webtransport.rs) | The gateway uses length frames on a reliable bidirectional stream. Configure a certificate and key. The QUIC library also offers datagrams after explicit admission |

The [frame reader](../../crates/liltwire/src/frame.rs) retains partial progress across cancelled reads. Clones of `TcpConfig` share connection and byte budgets. Under pressure, `try_send` closes the connection for `Required` and returns `WouldBlock` for `Try`. `Broadcast` skips a message on shared byte pressure and closes the connection on per-connection pressure. `Queued` means the local write queue accepted the message.

The [gateway](../../crates/liltwire-gateway/src/lib.rs) dedicates one upstream connection to each session. Static routing uses `routes.target`. With [discovery](../../crates/liltwire-gateway/src/discovery.rs), the gateway selects interchangeable instances from the host's healthy set by occupancy ratio and rotates ties. To reach a specific room, pass `Placement { backend, revision }` to `serve_session_on` or `serve_messages_on`. A stale revision or unavailable target fails admission so players cannot land in another match.

### 3. Authenticate players and encode their views

The [backend protocol](../../crates/liltwire-gateway/src/wire.rs) starts with `Attach → Attached`. It then wraps application payloads in `Data`. Use `room::serve` for anonymous public broadcasts or `authenticated::serve` when every authenticated player can receive the same `Bytes`. To filter by player, call `authenticated::serve_with_view(stream, room_id, &room, &registry, &router, verify, view)` on the trusted backend.

| Stage | Layout inside `Data`, with little-endian integers |
| --- | --- |
| Login | `0x01` followed by 1 to 4096 credential bytes |
| Resume | `0x02`, player ID as `u64` and a 32-byte ticket |
| Success reply | `0x81`, player ID, room ID, session generation and last accepted sequence (four `u64` values), followed by a new 32-byte ticket |
| Subsequent input | Positive sequence as `u64`, nonzero opcode as `u16` and application payload |
| Subsequent output | The encoded player view in the game's own format |

Use confidential transports for credentials and tickets. On login, `verify` checks identity and room membership and returns a `VerifiedPlayer`. On resume, the [registry](../../crates/liltwire-gateway/src/identity.rs) checks the ticket and room, rotates the ticket and revokes the old session. The [`Router`](../../crates/liltwire-game/src/router.rs) decodes input before enqueueing it. Sequence numbers may skip ahead. Duplicates and older inputs are ignored. Admission advances the accepted sequence. The game must also store the sequence it has actually applied.

The [room task](../../crates/liltwire-game/src/lib.rs) owns all mutations. By default, every 50 ms it takes up to 64 commands in FIFO order from a queue of 256 and calls `apply` for each command, followed by `tick` and `snapshot`. Subscribers share immutable snapshots. Slow clients can skip intermediate versions. Events that must arrive individually, such as trade receipts, need a separate reliable channel.

Each connection supplies a synchronous `view` callback with signature `FnMut(u64, &Snapshot<G::Snapshot>) -> io::Result<Option<Bytes>>`. The backend sends the success reply first and produces views on subsequent room updates.

1. Look up private fields using the authenticated player ID. Use [`Grid::visible`](../../crates/liltwire-game/src/aoi.rs) to find nearby entities. The grid excludes the observer, includes entities exactly on the radius and sorts by entity ID. The host selects the fields each player may receive.
2. Return `Ok(Some(bytes))` for a complete, nonempty view. Return `Ok(None)` to skip this update. When the last target leaves, send a valid payload representing an empty set so the client clears the old target. `Err` ends this connection without sending a shared fallback snapshot.
3. Keep the callback fast. The adapter checks the session before projection and again before sending. If a reconnect takes over during projection, the old result is discarded. Bytes already in flight cannot be recalled. Rebuild per-observer caches on reconnect.

The [two-player test](../../crates/liltwire-gateway/tests/player_views.rs) encodes the coin balance in the first byte and visible entity IDs in the remaining bytes. When target 30 moves from left to right, the clients receive the following complete messages.

| Player | Before | After | Interpretation |
| --- | --- | --- | --- |
| Alice (10) | `[111, 30]` | `[111]` | Alice retains her 111 coins and loses sight of the target |
| Bob (20) | `[222]` | `[222, 30]` | Bob retains his 222 coins and sees the target enter range |

Pass this `view` function as the final argument to `serve_with_view`. It uses the one-byte fields from the test. An entity ID above 255 returns an error. Games with larger IDs can use `put_u64_le` and update their client decoder accordingly.

```rust
use bytes::{BufMut, Bytes, BytesMut};
use liltwire_game::{Snapshot, aoi::Grid};
use std::{collections::BTreeMap, io};

struct World {
    grid: Grid,
    coins: BTreeMap<u64, u8>,
}

fn view(player: u64, snapshot: &Snapshot<World>) -> io::Result<Option<Bytes>> {
    let world = &snapshot.state;
    let coins = world.coins.get(&player).ok_or(io::ErrorKind::PermissionDenied)?;
    let mut body = BytesMut::new();
    body.put_u8(*coins);
    for id in world.grid.visible(player, 2)? {
        body.put_u8(u8::try_from(id).map_err(|_| io::ErrorKind::InvalidData)?);
    }
    Ok(Some(body.freeze()))
}
```

## Inspect running backends

Using [`room.toml`](../../room.toml), run the following two commands in separate terminals, in order. To observe a slot being occupied, run `cargo +stable run --locked -p liltwire-gateway --example room_client` in a third terminal. This example uses an anonymous shared room. The two-player test above exercises private views.

```sh
cargo +stable run --locked -p liltwire-gateway --example room_backend
cargo +stable run --locked -p liltwire-gateway -- serve room.toml
```

In the **gateway terminal**, type `backends` to list all instances in name order or `backends arena` to select an exact name. With no clients, the [admin command](../../crates/liltwire-gateway/src/main.rs) prints the following line.

```text
backend="arena" revision=1 route=target capacity=64 occupied=0 free=64 eligible=true sealed=false uncertain=false circuit=disabled attach_failures_total=0 circuit_trips_total=0
```

| Fields | Interpretation |
| --- | --- |
| `revision`, `route` | Static routes show `target` or `standby`. In discovery mode, `healthy` or `unhealthy` describes membership in the healthy set. The query reads local state and never opens a connection to the backend |
| `capacity`, `occupied`, `free` | Occupancy includes pending attachments and migration reservations. A move can occupy slots on both source and target |
| `eligible` | Whether an ordinary new session can select this instance. Even with free slots, the gateway limit, closed admissions, retirement, uncertain ownership or a circuit breaker can prevent allocation |
| `sealed`, `uncertain` | The former means retirement has begun. The latter requires reconciling ownership or cleanup. Free slots alone cannot establish that shutdown is safe |
| `circuit` | Static routing reports `disabled`. In discovery, `closed` allows ordinary attachments, `open` indicates cooldown, `half_open` permits one trial and `probing` indicates a trial in progress |
| `attach_failures_total`, `circuit_trips_total` | Cumulative transient Attach failures and circuit trips in discovery mode. An explicit application rejection does not count as a transport failure |

Library callers use `Gateway::backend_stats(None)` or `backend_stats(Some("arena"))`. An unknown name returns an empty list in the library and `unknown backend` in the CLI. The optional [`GET /metrics`](../../crates/liltwire-gateway/src/metrics.rs) endpoint uses the same sampling logic. Its `circuit_half_open` metric covers both waiting for a trial and running one.

- `stats` shows totals. `status` shows session bindings. Registrations include pending attachments and message counts reflect admission to the next queue. Optional per-session message and byte limits retain their budgets during handoff.
- `reload` requires a higher `routes.revision` and can update routes and existing discovery settings. Keep existing backend names, addresses and capacities unchanged. Restart to change listeners, limits or discovery mode. Ctrl+C closes admissions. Set `shutdown_timeout_secs` to bound the wait.

## Migration and recovery

| Scenario | Order of operations | Failure handling |
| --- | --- | --- |
| [Independent session](../../crates/liltwire-gateway/src/session.rs) | `move ID EPOCH TARGET` reserves the target, freezes the source, restores the snapshot, commits a new epoch, activates the target and releases the source. A successful move preserves the frontend connection | Before commit, the gateway can attempt `Resume`. Losing `Active` after commit closes the affected session and isolates uncertain backends. If only `Released` is lost, the target can continue serving while the operator reconciles source cleanup |
| [Whole room](../../crates/liltwire-cluster/src/transfer.rs) | Shared rooms reject a single-player `Freeze`. Stop input and drain the mailbox. Call `Room::freeze` to flush commands and wait for checkpointing. After `prepare`, run `send / receive` concurrently. The target validates and saves before `ready`. The source calls `commit` and the target checks ownership in `Staged::start`. Players reconnect and authenticate again | On failure before commit, call `abort` and check the old owner before `FrozenRoom::resume`. If the commit result is unknown, query the directory on an independent connection. Old room handles stay closed |

The `watch` mapping in [`gateway.toml`](../../gateway.toml) uses a separate shutdown handshake. Manual `drain SOURCE TARGET` seals the source and moves sessions in batches. Only a completed `SafeToStop → StopAccepted` exchange on the watch connection confirms that the backend accepted permission to stop.

- [Checkpoint storage](../../crates/liltwire-game/src/storage.rs) retains the current and previous full states, checking room ID, epoch, tick and contents. `record` may skip intermediate ticks. A `used_previous` flag from `restore` calls for reconciliation. Transfer recovery refuses to activate a fallback copy directly. Include members, applied sequences and random state in the checkpoint. A player view usually lacks enough data to recover a room.
- [Replay](../../crates/liltwire-game/src/simulation.rs) retains a window of ordered commands and snapshots, including empty steps. `ReplayLog::replay` checks the base and each result. Fix the random seed, game version and iteration order, and disable external side effects during replay.
- The [coordinator](../../crates/liltwire-cluster/src/lib.rs) defaults to a 30-second node lease and a 10-second transfer reservation. Only `heartbeat` renews the lease. Stop writing on lease loss and check the room epoch at each external commit. For a [planned restart](../../crates/liltwire-cluster/README.md#planned-restart), drain and seal the directory. After a crash, fence old writers and restore ownership from trusted records.
- [Cross-server delivery](../../crates/liltwire-cluster/src/directory.rs) deduplicates by sender lease and destination room epoch. `poll` can return the same head until `ack`. Pending messages block normal transfer. Defaults allow 64 messages per room and 8 MiB of payload globally, with a 16 KiB limit per message. Memory-only recovery discards unacknowledged messages. [Persistent mode](../../crates/liltwire-cluster/README.md#persistent-directory) retains them across recovery. Consumers must deduplicate by business ID.

## Databases and connection pools

The [root Cargo.toml](../../Cargo.toml) defines workspace dependency versions, paths, defaults and shared features in `[workspace.dependencies]`. Members inherit them with `workspace = true`, selecting their own features and dependency kinds. The [project generator](../../tools/liltwire-cli/src/main.rs) copies the template's third-party specifications into the new project's workspace manifest. Each generated game can then evolve independently. `--framework` still selects the local framework path.

The default build retains file checkpoints. Enable one or more features below on the application's `liltwire-app` dependency. In a generated game, add `features = ["postgres", "redis"]` alongside the existing path to enable both. The standalone [`liltwire-storage` crate](../../crates/liltwire-storage/Cargo.toml) accepts the same features.

| Backend and feature | Constructor | Use and constraints |
| --- | --- | --- |
| PostgreSQL · `postgres` | `Database::postgres` | Shared player progress and room checkpoints. Uses a BYTEA primary key and conditional writes. SQLx opens connections on demand |
| MySQL · `mysql` | `Database::mysql` | Binary InnoDB records. Size the packet limit to accommodate both old and new values for large checkpoint updates |
| Redis · `redis` | `Database::redis` | Multiplexed connections and atomic single-key comparison and replacement in Lua. For authoritative checkpoints, verify persistence, prevent eviction and rehearse recovery |
| Embedded KV · `fjall` | `Database::fjall` | Local directory, single-writer transactions and `SyncAll`. Bounded blocking workers isolate disk I/O for standalone or node-local storage |

### Share connections across players

Open [`Database`](../../crates/liltwire-storage/src/lib.rs) once at startup and clone the handle into asynchronous handlers. Avoid creating a pool per login or waiting for I/O in synchronous `Game::apply` or `tick` calls. This example adds one point to an authenticated player's score. The caller supplies the player ID from trusted context and obtains the URL from the host's secret configuration.

```rust
use liltwire_app::storage::{Database, PoolConfig};
use std::io;

async fn award(db: &Database, player: u64) -> io::Result<bool> {
    let key = format!("player:{player}:score");
    let old = db.get(&key).await?;
    let score = match old.as_deref() {
        None => 0,
        Some(bytes) => u64::from_le_bytes(
            bytes.try_into().map_err(|_| io::ErrorKind::InvalidData)?
        ),
    };
    let next = score.checked_add(1).ok_or(io::ErrorKind::InvalidData)?;
    db.compare_exchange(&key, old.as_deref(), &next.to_le_bytes()).await
}

async fn open(url: &str) -> io::Result<Database> {
    Database::postgres(url, "world_1", PoolConfig::default()).await
}
```

For `compare_exchange`, `None` means create only if absent. `Ok(false)` indicates that the stored value did not match. Read again before deciding whether to retry. If values can return to an earlier state, encode a monotonic revision with the data. A timed-out or cancelled write may have committed. Persist operation IDs and reconcile results for payments and rewards. The API guarantees atomic replacement of a single key. Cross-account transfers need a separate transaction design.

The [drivers](../../crates/liltwire-storage/src/backend.rs) separate business and room keys. A namespace contains 1 to 64 ASCII letters, digits, underscores or hyphens. Business keys are 1 to 128 bytes long. SQL creates the `liltwire_kv` table by default. Set `create_table: false` for pre-provisioned schemas or read-only accounts. Verify server identities, restrict account permissions and keep connection URLs out of source code and logs.

### Checkpoints and room transfer

[`CheckpointStore`](../../crates/liltwire-game/src/storage.rs) supports both file and database storage. Use `storage::record(db.clone(), room_id, epoch, room.subscribe(), every_ticks, encode)` to capture the initial, periodic and final complete states. Supervise its result. Call `save_checkpoint` and `load_checkpoint` for individual operations. Both epoch and tick must remain monotonic. Only identical retries are accepted at the same position. Replacement atomically retains the previous version. If corruption causes fallback, `used_previous` is true and the host must reconcile progress before resuming writes. Deleting or evicting a key may lose both versions.

[Room transfer](../../crates/liltwire-cluster/src/transfer.rs) accepts the same stores. **Give source and target distinct namespaces or separate stores** so a staged target epoch cannot block rollback at the source. The host remains responsible for directory confirmation, lease renewal and ownership checks on external writes. Transfer recovery rejects fallback copies, mismatched epochs and stale ticks.

### Capacity and overload

| `PoolConfig` field | Default | Tuning guidance |
| --- | --- | --- |
| `max_connections` | 4 | Limit per SQL pool, number of multiplexed Redis connections or Fjall blocking workers. Reserve SQL capacity across all instances for administration, migrations and failover |
| `max_in_flight` | 64 | Total running and waiting operations across clones. Excess requests immediately return `WouldBlock`. Rate-limit or defer noncritical work at the host |
| `acquire_timeout` | 1 s | Deadline for SQL checkout, Redis connection establishment or waiting for an embedded worker |
| `operation_timeout` | 5 s | Whole operation including waits. Keep it below the caller's deadline. Running disk jobs retain their permits until completion |
| `max_payload` | 4 MiB | Maximum business value or serialized room payload. Budget memory for concurrency, older versions and encoding buffers. Limit concurrent large checkpoints separately |

Monitor `connections`, `in_flight`, `peak_in_flight`, `rejected` and `timed_out` via `db.stats()`. Estimate concurrency from player actions per second multiplied by database accesses per action and mean access time in seconds. Then measure tail latency and database load. If large checkpoints interfere with logins, allocate separate budgets within the overall connection limit.

### Reproduce the workload

The [player score example](../../crates/liltwire-storage/examples/player_store.rs) accepts a backend, player count, round count, connections or workers, and task concurrency. Fjall uses a temporary directory. For servers, set `LILTWIRE_DATABASE_URL`. To select another driver, replace both occurrences of `postgres` with `mysql` or `redis`. The [external tests](../../crates/liltwire-storage/tests/storage.rs) use `LILTWIRE_TEST_POSTGRES`, `LILTWIRE_TEST_MYSQL` and `LILTWIRE_TEST_REDIS`. Both the tests and example write to separate namespaces. Use disposable test databases only.

```sh
cargo +stable run --locked --release -p liltwire-storage --features fjall --example player_store -- fjall 512 4 4 32
cargo +stable run --locked --release -p liltwire-storage --features postgres --example player_store -- postgres 512 4 4 32
cargo +stable test --locked -p liltwire-storage --all-features -- --include-ignored
```

The local release run used 512 logical players and 32 concurrent tasks. Each player performed a read and conditional write per round for 2,048 updates over four rounds. Each backend ran with 1, 4, 4 and 1 connections or workers, in that order. Each range covers two observations. P95 includes one read and one conditional write.

| Backend | 1 slot, updates/s | 4 slots, updates/s | 4 slots, P95 in ms |
| --- | ---: | ---: | ---: |
| PostgreSQL | 504–536 | 1,537–1,640 | 22.41–29.87 |
| MySQL | 128–189 | 679–691 | 52.95–58.12 |
| Redis | 110,406–141,452 | 139,673–155,484 | 0.31–0.34 |
| Fjall | 269–286 | 290–299 | 120.04–127.91 |

All 16 runs completed without rejections or timeouts. SQL ran in local containers. Redis used a local Unix socket with persistence disabled. Fjall synced each write. The single-connection MySQL and Redis results varied considerably. Transports, durability and test duration differed across backends. Use these observations to reproduce and tune a workload. Estimating online capacity requires representative player behavior, network traffic, sustained load and fault injection.

## Logging and observability

The [gateway](../../crates/liltwire-gateway/src/main.rs) `serve` command and newly generated `monolith`, `world` and `gateway` executables call [`liltwire_observability::run`](../../crates/liltwire-observability/src/lib.rs) at process startup. **Without remote telemetry, INFO and higher levels still go to stdout by default.** Set the log directory to enable rotating files.

```sh
LILTWIRE_LOG_DIR="$HOME/liltwire-logs" LILTWIRE_LOG_MAX_FILE_BYTES=1048576 \
  cargo run --locked -p liltwire-gateway -- serve room.toml
```

| Environment variable | Default | Behavior |
| --- | --- | --- |
| `LILTWIRE_LOG_LEVEL` | `info` | Sets the tracing level filter |
| `LILTWIRE_LOG_DIR` | Unset | Uses a trusted directory and the service name as the file prefix |
| `LILTWIRE_LOG_STDOUT` | `true` | Mirrors file output to stdout. Set to `false` for files only |
| `LILTWIRE_LOG_MAX_FILE_BYTES` | 67,108,864 | Limits a segment to 64 MiB. The worker checks that the entire next record fits |
| `LILTWIRE_LOG_MAX_FILES` | 64 | Limits files for one prefix, including the current segment |
| `LILTWIRE_LOG_RETENTION_DAYS` | 7 | Counts UTC calendar days, including today |
| `LILTWIRE_LOG_QUEUE_RECORDS` | 8,192 | Limits the number of queued records |
| `LILTWIRE_LOG_QUEUE_BYTES` | 8,388,608 | Limits total queued bytes independently |

### Use file logging independently

[`liltwire-logging`](../../crates/liltwire-logging/src/lib.rs) works with an existing tracing subscriber. This example runs on a synchronous main thread. When constructing `Settings::new` directly, `mirror_stdout` defaults to off and `flush_interval` defaults to one second.

```rust
use liltwire_logging::{Settings, start};

fn main() -> std::io::Result<()> {
    let mut settings = Settings::new("logs", "world");
    settings.max_file_bytes = 16 * 1024 * 1024;
    settings.max_files = 12;
    settings.mirror_stdout = true;
    let (writer, guard) = start(settings)?;
    let subscriber = tracing_subscriber::fmt().with_writer(writer.clone()).finish();
    tracing::subscriber::with_default(subscriber, || tracing::info!("world ready"));
    guard.shutdown()?;
    println!("{:?}", writer.stats());
    Ok(())
}
```

- A file lock protects each directory and prefix pair. All `LogWriter` clones share a queue and one background thread. The lock file can remain after shutdown. Leave it in place while running. Use distinct prefixes for processes sharing a directory.
- The [rotation worker](../../crates/liltwire-logging/src/files.rs) opens a new segment when the UTC date changes or the next record would exceed the size limit. An example is `world.2026-12-19.0000000000.log`. Restarts continue with the next sequence for that date. Each rotation prunes only files matching this prefix and naming scheme.
- Full queues, exhausted byte budgets, oversized records and closed writers drop entire records. `LogWriter::stats()` reports `dropped`, `io_errors` and `queued_bytes`. Flushing transfers buffered bytes to the operating system. Power-loss durability needs additional guarantees.
- After application work and exporters stop, call `LogGuard::shutdown` on a blocking thread. It drains and flushes accepted records even if the subscriber holds a writer clone. Hosts using `liltwire_observability::init` can await `guard.shutdown().await`. Install the global subscriber only once per process.

### Metrics, tracing and CPU profiling

Set the gateway's top-level `metrics` option to a dedicated loopback address. Generated services use their respective admin addresses. `GET /metrics` retains existing service metrics and adds `liltwire_log_records_dropped_total`, `liltwire_log_io_errors_total` and completion, failure and elapsed time totals for `session` and `command`. `GET /observability.pb` returns a [Protobuf snapshot](../../crates/liltwire-observability/proto/runtime.proto) of the runtime counters. The [build script](../../crates/liltwire-observability/build.rs) compiles descriptors with `protox 0.10.0` and feeds them to `prost-build` to generate Rust types without a system `protoc`.

The following example assumes both local receivers are running. Each exporter requires its Cargo feature and runtime address. Requesting an unavailable feature via the environment returns an initialization error. To use just one exporter, omit the other feature and address.

```sh
LILTWIRE_OTLP_ENDPOINT=http://127.0.0.1:4318 \
LILTWIRE_PYROSCOPE_URL=http://127.0.0.1:4040 \
  cargo run --locked -p liltwire-gateway --features otlp,profiling -- serve room.toml
```

- [`otlp`](../../crates/liltwire-observability/src/otlp.rs) uses HTTP/Protobuf and appends `/v1/metrics`, `/v1/logs` and `/v1/traces` to `LILTWIRE_OTLP_ENDPOINT`. It batches logs and spans, and periodically exports operation counts, failures and duration histograms. Commands within a session can share a trace in one process. The game protocol does not propagate trace context across processes.
- [`profiling`](../../crates/liltwire-observability/src/profiling.rs) uses `pyroscope 2.2.0` with `backend-pprof-rs`. Set `LILTWIRE_PYROSCOPE_URL` to the upload address. `LILTWIRE_PYROSCOPE_HZ` defaults to 99 and accepts 1 to 1,000. Supported targets are Linux and macOS on x86_64 and aarch64. CPU sampling occupies process-wide `SIGPROF` and `ITIMER_PROF`. Avoid simultaneous profilers using those resources. Shutdown attempts a final upload. Confirm ingestion at the receiver.
- Configure HTTP or HTTPS base URLs without credentials at startup. Keep login credentials, tickets and player payloads out of logs and spans. On exit the service stops CPU sampling, flushes telemetry and drains logging in that order.

```sh
cargo test --locked -p liltwire-logging
cargo test --locked -p liltwire-observability --test local
cargo test --locked -p liltwire-observability --all-features
cargo test --locked -p liltwire-gateway --test observability
```

## Local verification

```sh
cargo +stable test --locked -p liltwire-game --test gameplay
cargo +stable test --locked -p liltwire-gateway --test player_views --test authenticated
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway --test discovery --test handoff
cargo +stable run --locked -p liltwire-game --example arena
cargo +stable run --locked -p liltwire-cluster --example cluster_match
cargo +stable test --locked --workspace --all-features
```

The [arena example](../../crates/liltwire-game/examples/arena.rs) checks visibility changes and replay. The [three-process example](../../crates/liltwire-cluster/examples/cluster_match.rs) transfers a room and acknowledges a mailbox delivery on loopback. Verify real identity services, cross-host partitions, power-loss recovery and production capacity separately in the deployment environment.

## From match result to reward

Select [game services](../../README.md#optional-game-services) as app features. Keep storage off the simulation tick. Scope players by region, realm and character.

1. Own a queue per realm and reserve globally unique room IDs. Resolve an ambiguous placement by looking up the original room before retrying.
2. Persist the authoritative result and its stable event ID before publication. Append to the outbox in the same SQL transaction or store a recoverable intent with the single-key result. Use one queue per required subscription and deduplicate when applying effects.
3. [Progression](../../crates/liltwire-progression/README.md) uses event time and pinned rules. Drain accepted scores before closing a season. [Scheduled jobs](../../crates/liltwire-scheduler/README.md) prepare pure data. Act only on a committed window and reuse its ID downstream.
4. Credit the [ledger](../../crates/liltwire-economy/README.md) with a stable business key. Reconcile timeouts before retrying and retain unfinished claims. Recover the ledger before restarting dispatch. Use a new audited operation for compensation. Transfers across independent databases require host coordination.
5. Exercise [restart and replay](../../crates/liltwire-app/tests/settlement.rs). Rehearse recovery, cross-host loss, revocation propagation, clock changes and capacity exhaustion before deployment.
