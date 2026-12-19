# liltwire-storage

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [Source](src/lib.rs) · [Apache-2.0](../../LICENSE)

Use one bounded pool across many player sessions. This crate provides byte-oriented business keys and a [room checkpoint backend](../liltwire-game/src/storage.rs) for PostgreSQL, MySQL, Redis and local Fjall storage. Drivers are optional. Select at least one feature to expose `Database`. A game that only uses file checkpoints can use `liltwire_game::storage::SnapshotStore` directly.

## Start without a server

Run from the workspace root with stable Rust. The example creates a temporary Fjall directory, reads and conditionally updates each player's score, verifies the expected revision and reports throughput, latency and pool counters.

```sh
cargo +stable test --locked -p liltwire-storage --features fjall
cargo +stable run --locked -p liltwire-storage --features fjall --example player_store -- fjall 32 4 2 8
```

The example above performs 128 updates for 32 players with eight workers sharing two blocking slots. The [example source](examples/player_store.rs) documents the parameters. Use the [workspace manifest](../../Cargo.toml) and [crate features](Cargo.toml) to select your backend. The next snippet also uses Tokio macros and `tempfile` for a disposable directory.

```rust
use liltwire_storage::{Database, PoolConfig};
use std::io;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::fjall(dir.path(), "arena_1", PoolConfig::default()).await?;
    let key = "player:10:score";
    assert!(db.compare_exchange(key, None, b"10").await?);
    assert!(db.compare_exchange(key, Some(b"10"), b"11").await?);
    assert!(!db.compare_exchange(key, Some(b"10"), b"12").await?);
    assert_eq!(db.get(key).await?.as_deref(), Some(b"11".as_slice()));
    assert_eq!(db.stats().in_flight, 0);
    Ok(())
}
```

## Select a backend

| Feature | Constructor | Storage and concurrency |
| --- | --- | --- |
| `postgres` | `Database::postgres(url, namespace, config)` | SQLx pool and byte-exact PostgreSQL keys. Insert-once uses a unique primary key |
| `mysql` | `Database::mysql(url, namespace, config)` | SQLx pool with InnoDB, VARBINARY keys and LONGBLOB values. Allow enough packet space for both versions |
| `redis` | `Database::redis(url, namespace, config)` | Round-robin multiplexed connections with reconnection support. A Lua script compares and replaces a single hash atomically |
| `fjall` | `Database::fjall(path, namespace, config)` | Embedded keyspace, single-writer transactions, `SyncAll` commits and bounded blocking workers |

The [backend implementation](src/backend.rs) keeps the current and preceding values during replacement. SQL uses `liltwire_kv(k, val, prev)`. When managing the schema separately, provision the matching binary column types and set `create_table: false`. Obtain server URLs from protected configuration and verify server identity. Before treating Redis as authoritative, choose a persistence and eviction policy and test recovery. Fjall workers share an open directory. Drop all clones before reopening it.

## Business data and conflicts

- Namespace length is 1–64 ASCII letters, digits, underscores or hyphens. Keys are 1–128 UTF-8 **bytes**. Business records use `lw:<namespace>:data:<key>`. Room snapshots use `lw:<namespace>:room:<room_id>`.
- `get` distinguishes an absent key (`None`) from a present empty value. `compare_exchange` with `None` creates an absent key. With `Some(bytes)` it compares the entire previous value. Even a no-op replacement requires a match.
- `Ok(false)` means the comparison failed. Read the latest value and decide whether the original operation still applies. Encode a monotonic revision when values can change and return to an earlier state.
- One update covers one key. Use a separate transaction design for transfers involving multiple accounts. A timeout or cancellation may leave a write committed. Reconcile the operation ID before retrying rewards or payments.

## Record and restore rooms

Capture all authoritative state, including members, pending effects, random state and applied input sequences. The example assumes a single writer and a fresh namespace. It compares the exact checkpoint on readback.

```rust
use liltwire_game::storage::{CheckpointStore, RoomSnapshot};
use liltwire_storage::Database;
use std::io;

async fn checkpoint(db: &Database, payload: Vec<u8>) -> io::Result<()> {
    let saved = db.save_checkpoint(RoomSnapshot {
        room_id: 42, epoch: 3, tick: 80, payload,
    }).await?;
    let restored = db.load_checkpoint(42).await?.ok_or(io::ErrorKind::NotFound)?;
    if restored.used_previous || restored.snapshot != saved {
        return Err(io::Error::other("checkpoint needs reconciliation"));
    }
    Ok(())
}
```

Room IDs and epochs are nonzero. Neither epoch nor tick may decrease. Identical retries are accepted. Different bytes at the same epoch and tick are rejected. On contention the writer rereads the head and checks progress again. A damaged head may yield a previous snapshot flagged with `used_previous`. A policy mismatch or unsupported format cannot silently roll back a newer state. A missing key returns `None`.

For periodic recording, pass a clone to `liltwire_game::storage::record` with the room subscription and a deterministic encoder. Supervise the writer and wait for its final flush before [whole-room transfer](../liltwire-cluster/README.md). Use separate source and target namespaces so an uncommitted target checkpoint cannot supersede the source. Checkpoints do not confer an ownership lease. Validate the assignment at each external write boundary.

## Size a shared pool

Open the handle once at startup and clone it into asynchronous handlers. Keep database waits outside synchronous game ticks. All clones share the following `PoolConfig` limits.

| Setting | Default | Effect |
| --- | ---: | --- |
| `max_connections` | 4 | Maximum SQL connections, number of Redis managers or Fjall blocking workers. Allowed range 1–1,024 |
| `max_in_flight` | 64 | Bound on active and waiting operations. Excess work immediately receives `WouldBlock` |
| `acquire_timeout` | 1 s | SQL checkout, Redis connection establishment or local worker wait |
| `operation_timeout` | 5 s | Complete operation budget, including acquisition. Must cover the positive acquisition timeout |
| `max_payload` | 4 MiB | Maximum value or checkpoint payload. Configurable from 1 byte through 256 MiB |
| `create_table` | `true` | Create missing SQL schema on connection. Disable on read-only or pre-provisioned deployments |

`stats()` reports connections, current and peak in-flight calls, rejections and timeouts. Embedded stores report zero network connections. Watch the rate of rejection and timeout counters alongside tail latency. Allow for every replica and the memory held by large snapshots. A timed-out blocking disk job can keep its admission slot until it actually exits.

## Test and measure

The first command runs local cases. For the second, explicitly provide disposable `LILTWIRE_TEST_POSTGRES`, `LILTWIRE_TEST_MYSQL` and `LILTWIRE_TEST_REDIS` URLs. The last command reads `LILTWIRE_DATABASE_URL` and writes test data in a separate namespace. Never use production databases for these commands.

```sh
cargo +stable test --locked -p liltwire-storage --all-features
cargo +stable test --locked -p liltwire-storage --all-features -- --include-ignored
cargo +stable run --locked --release -p liltwire-storage --features postgres --example player_store -- postgres 512 4 4 32
```

[Contract tests](tests/storage.rs) cover byte comparisons, competing writers, recording, reopening under a lower size limit, key isolation and transfer recovery. The [pool tests](src/lib.rs) exercise overload, cancellation and corrupt-head handling. Interpret the example as a closed-loop read/write measurement. For workload assumptions see the [capacity guide](../../docs/en/README.md#databases-and-connection-pools).
