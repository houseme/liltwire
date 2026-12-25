# liltwire-adapters

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [API entry point](src/lib.rs)

Choose infrastructure separately for admission, player presence, service discovery, messaging and event delivery. The host supplies verified identities, binds each adapter to the intended application and realm, runs background futures and handles failures. The default build runs in memory without external services.

## Select capabilities

| [Cargo feature](Cargo.toml) | Available implementations |
| --- | --- |
| Default | In-memory policies, account state, ticket and challenge stores, online directory, World registry, bus and outbox. DNS discovery is available on demand |
| `redis` | Shared state, admission, online directory, World registration, messaging, outbox, receipts and readiness. Use Redis 6.2+ for ticket expiry and stream reclamation |
| `postgres` or `mysql` | Account version floors and a transactional outbox using application-supplied SQLx pools |
| `sql` | Both SQL drivers |
| `kubernetes` | EndpointSlice discovery, Lease election and partition assignments through the Kubernetes API |

Enable only the backends you use. For example, a workspace member can declare `liltwire-adapters = { workspace = true, features = ["postgres", "redis"] }`. Compiling a feature starts no connections. Share the chosen stores across all handlers in the same scope. Independent in-memory instances forget their state on restart.

## Run the Gateway and World

Run the [complete example](../liltwire-app/examples/adapter_gateway.rs) at the workspace root. It binds the Gateway and World on ephemeral loopback ports, authenticates with a one-use ticket, pushes the room number to the player and checks that presence returns to zero after logout.

```sh
cargo +stable run --locked -p liltwire-app --features adapters --example adapter_gateway
```

Expect `room=42 queued=1 players=1 sessions=1`. The two services share a process-local ticket issuer in this example. In separate processes, use a trusted verifier for both login and reconnect frames and route to the World holding the relevant state.

| Application API | Behavior |
| --- | --- |
| [`GatewayAdapters`](../liltwire-app/src/infrastructure.rs) and `Server::with_gateway_adapters` | Inject admission, version checks, replay protection, presence, push and control independently. Call `subscribe_sessions` for connection, authentication and close events |
| [`Server::with_registrar` and `Server::gateway_with_discovery`](../liltwire-app/src/server.rs) | Register a standalone World, renew its lease, refresh interchangeable targets and unregister on clean shutdown |
| [`WorldBuilder::push_transport` and `Context::push_to`](../liltwire-app/src/world.rs) | Send a typed event to an authorized session, player, list of players or group |
| `Server::readiness_probe` | Add a fast check to `/readyz`. For Redis, supervise `RedisHealth::run` separately and read `ready()` in the probe |

Each capability accepts custom implementations. The [Elura adapter catalog](https://elura.rustyspottedcat.dev/zh/adapters/) informed the division of responsibilities. The Gateway and World retain Liltwire framing.

## Try a local session

This [executable example](src/lib.rs) acquires a 30-second lease, tracks one party membership and releases the session. Use claims supplied by your login service in a real gateway. Run it with `cargo +stable test --locked -p liltwire-adapters --doc` from the repository root.

```rust
use liltwire_adapters::{
    Identity, SessionId,
    online::{MemoryOnlineDirectory, OnlineAdmission, OnlineAdmissionPolicy, OnlineDirectory},
};
use std::{io, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let directory = MemoryOnlineDirectory::new();
    let claims = Identity {
        region_id: 1, realm_id: 12, user_id: 7, account_id: 18, generation: 1,
    };
    let result = directory.acquire(
        SessionId::new_v4(), "gateway-a", claims,
        Duration::from_secs(30), OnlineAdmissionPolicy::default(),
    ).await?;
    let OnlineAdmission::Accepted { lease, .. } = result else {
        return Err(io::Error::other("admission denied"));
    };
    assert!(directory.track_group(&lease, "party-8").await?);
    assert_eq!(directory.group_sessions(1, 12, "party-8").await?.len(), 1);
    assert!(directory.unregister(&lease).await?);
    Ok(())
}
```

## Admit and renew a player

1. At connection time, call [`AdmissionController::check`](src/admission.rs) with `AdmissionStage::Connect` and a trusted peer address. After verifying the credential and player membership, check `Authenticated` with the verified `Identity`. Check each stage once per attempt. `RealmAdmission` restricts region and realm pairs. Fixed-window limits, bans and maintenance controls are separate policies.
2. Query the [account generation floor](src/state.rs) and reject older claims. Use `ReplayStore` for verified one-time tickets with a trusted expiry up to one day ahead. `OtpStore` separates a challenge's lifetime from its resend cooldown. Five unsuccessful verifications exhaust a challenge. The host generates and verifies the credential material. Administrative writes belong on protected paths.
3. Allocate a new UUID for each login and call [`OnlineDirectory::acquire`](src/online.rs). The directory checks the optional realm session cap together with the duplicate policy. `RejectNew` is the default. `AllowMultiple` counts each device. `KickExisting` returns the displaced leases for the caller to disconnect. Treat `RealmFull.retry_after` as an estimate. Handle backend errors separately from policy denials.
4. Renew before expiry and **replace the local lease with the returned value**. A stale lease cannot remove newer group membership. A session can belong to 64 groups. Use `OnlineStatsReader` to monitor sessions and distinct users, and rely on atomic admission for capacity decisions. Unregister the current lease on disconnect.

`KickExisting` requires both the directory and session control. Only the same account at an equal or higher generation can replace an active session. The Gateway uses `ReplayStore::reserve_for` before replacing a lease so a replay cannot displace a live connection. Explicit duplicate or capacity rejection releases the reservation by connection ID and expiry. A timeout leaves the reservation intact because admission may have succeeded. Unreleased leases expire by TTL after a crash.

## Discover Worlds and refresh the gateway

A [`WorldSource`](src/discovery.rs) turns complete lists of interchangeable Worlds into [gateway discovery snapshots](../liltwire-providers/README.md). Retain one source per service, region and realm. Clones share local revision history. Use `load_checked` to enforce host address policies before accepting a new definition. Feed the first snapshot to `gateway(limits)` and install newer revisions with `Gateway::reload_discovery`.

- An empty initial response returns `NotFound`. A successful empty set later pauses new admissions. A failed lookup must leave the last accepted routes in place. A stable World ID retains its address and capacity. The source remembers up to 64 definitions including retired instances.
- `run_registration` registers and renews one World with a unique fence. Use a TTL of 1 ms to one day in whole milliseconds, and a renewal interval of at least 1 ms and at most half the TTL. Cancel and await it for cleanup. Stop serving on renewal failure. Registration and discovery do not transfer a live game room.
- For [Kubernetes](src/kubernetes.rs), use `KubernetesClient::in_cluster` with a mounted service account or `local_proxy` with a trusted loopback proxy. Grant EndpointSlice list/watch to discovery, Lease get to observers and Lease get/create/update to coordinators. An interrupted watch triggers a fresh list. Incomplete lists cannot replace the last successful snapshot.
- Allocate a dedicated Lease per scope and a unique process identity. Default election renews every 5 seconds with a 15-second term. The coordinator assigns 1–1,024 fixed partitions in sorted World ID order, cycling through the list. An empty set withdraws assignments. On lease loss stop leader work promptly. Check ownership epochs again at durable write boundaries.

## Choose delivery semantics

[`MemoryBus`](src/messaging.rs) separates push and control queues per gateway. Start a subscriber before sending and recheck the exact session at delivery. Resolve a session, user, batch of up to 1,024 users or a group with `OnlineDirectoryTargetResolver`. Push payloads are limited to 32 KiB. A successful send acknowledges enqueueing. A fan-out failure may follow partial delivery. Cache invalidations are hints and can be lost.

[`RedisBackend`](src/redis.rs) supports standalone and cluster connections. Reuse one handle per namespace. Clones share a 256-command budget with a five-second command deadline. Use one hash tag per atomic script scope. Blocking stream reads use separate connections. Use unique consumer IDs and monitor reclaimed and malformed messages. Stream trimming can discard pending entries. Redis Pub/Sub invalidation subscriptions require standalone Redis. Supervise `RedisHealth::run` and use its readiness for dependency checks.

Use the [outbox](src/outbox.rs) for work that needs retries. Preserve the event UUID across ambiguous writes. Each claim gets a fresh token. Acknowledge only a live claim. The default dispatcher processes one event at a time, renews a 30-second lease every third of its duration, waits 200 ms when idle and delays retries by one second. The fifth retry decision moves the event to dead letters. Cancellation stops new work and waits for the active handler.

Set `with_handler_timeout(Duration::from_secs(10))?` to bound each cooperative handler attempt. Renewals do not extend this deadline. Timeout follows the retry policy and increments `handler_timeouts()`. The default has no handler deadline. Store calls have independent deadlines. External effects can outlive a cancelled future, so deduplicate at the consumer.

The in-memory outbox holds 1,024 events by default, including dead letters. A replay resets the attempt count. **Deduplicate at the recipient** because an expired worker can still complete an external effect. Keep receipts beyond the retry window. For [SQL](src/outbox/sql.rs), run `ensure_schema` during migration, use the writable primary, and append with `append_postgres_tx` or `append_mysql_tx` inside the same transaction as the business write. Roll back on failure. Use MySQL 8+ with InnoDB and `SKIP LOCKED`. Schedule `prune_receipts` for expired receipts.

## Measure local performance

[adapter_perf](examples/adapter_perf.rs) For 1,000 and 4,000 users, compare total login time, per-user session lookups and an outbox cycle (append, claim and acknowledge). Each event carries 64 bytes. Timings include allocation and UUID generation.

```sh
cargo +stable run --locked --release -p liltwire-adapters --example adapter_perf
```

## Verify

Run from the workspace root. [Lease boundary tests](tests/lease_boundaries.rs) use Tokio's virtual clock. [Kubernetes tests](tests/kubernetes.rs) bind a local mock HTTP server. Live store tests are ignored unless explicitly requested.

```sh
cargo +stable test --locked -p liltwire-adapters --no-default-features
cargo +stable test --locked -p liltwire-adapters --test lease_boundaries
cargo +stable test --locked -p liltwire-adapters --all-features
cargo +stable doc --locked -p liltwire-adapters --all-features --no-deps
```

Use disposable services only. The [SQL outbox tests](tests/outbox_sql.rs) require an empty, exclusive database. Supply `LILTWIRE_TEST_POSTGRES` or `LILTWIRE_TEST_MYSQL` as appropriate. Redis tests use `LILTWIRE_TEST_REDIS` for standalone and a comma-separated list of seed URLs in `LILTWIRE_TEST_REDIS_CLUSTER` for cluster tests. Run only the checks matching your environment.

```sh
cargo +stable test --locked -p liltwire-adapters --features redis --test online -- --ignored --exact redis_contract
cargo +stable test --locked -p liltwire-adapters --features redis --test redis -- --ignored --exact cluster_readiness_and_reservations
cargo +stable test --locked -p liltwire-app --features redis --test adapters -- --ignored --exact redis_cluster_kicks_and_pushes_across_gateways
cargo +stable test --locked -p liltwire-adapters --features postgres --test outbox_sql -- --ignored --exact postgres
cargo +stable test --locked -p liltwire-adapters --features mysql --test outbox_sql -- --ignored --exact mysql
```
