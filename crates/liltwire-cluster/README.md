# liltwire-cluster

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [项目首页](../../README.zh-CN.md)

Schedule multiplayer rooms across World nodes, move a complete match between servers and deliver bounded messages to its current owner. Each directory has a single authority with optional local persistence. The host runs the game, authenticates peers, renews leases and checks ownership when writing to external systems.

## Run the examples

Run all commands from the workspace root with stable Rust. The first two examples allocate their own loopback ports, perform assertions and exit. Neither needs a running coordinator or database.

```sh
cargo +stable run --locked -p liltwire-cluster --example realms
cargo +stable run --locked -p liltwire-cluster --example cluster_match
```

- [realms](examples/realms.rs) registers three Worlds in two realms. Local room 42 resolves to `east-a` and `west-a` independently. The example acknowledges one delivery, rejects foreign and stale routes, and reuses the local room number with a newer epoch.
- [cluster_match](examples/cluster_match.rs) starts a coordinator and launches two child processes. The source freezes the scores at `[1, 1]`. The destination resumes the match, processes a message, verifies `[1, 2]` and prints `mailbox=acknowledged`. Each process uses its own temporary checkpoint directory.

To run the [standalone coordinator](examples/coordinator.rs), leave the following command running in a separate terminal. It accepts plain loopback sessions with self-declared IDs. Press Ctrl+C to stop and discard its in-memory state.

```sh
cargo +stable run --locked -p liltwire-cluster --example coordinator -- 127.0.0.1:7200
```

## Choose a directory

| Requirement | Server and client | Identifier rules |
| --- | --- | --- |
| Single trusted pool | [`Coordinator::serve_as` and `Client::register`](src/lib.rs) | The host binds a verified nonzero `u64` node ID. The client declares a positive `u32` capacity in rooms |
| Independent pools and fixed backend names | [`Realm::serve_as` and `WorldClient::register`](src/realm.rs) | Authenticate the realm and node together. Each realm, local node and local room uses a nonzero `u32` |

Create one coordinator per pool or one `Realm` per realm ID. Clone the same authority for all accepted links and bound concurrent connections at the listener. Authenticate and protect the transport before calling `serve_as`. The simpler `Coordinator::serve` trusts the registration and belongs on a controlled test network.

`Realm::new` validates an immutable roster of `WorldNode { id, capacity, backend }`. IDs and backend names must be unique within the roster. The entire roster travels in one `LWR1` greeting. The server enforces the configured capacity. `WorldClient::lookup` returns a `Route`, including the trusted backend name. Use that name and the Gateway's current routing revision to construct a [`Placement`](../liltwire-gateway/src/lib.rs). The room epoch and player authorization require separate checks.

`Route::owner()` packs each global key as `(realm as u64) << 32 | local as u64`. Use the resulting room key for checkpoints. Mailbox sender IDs include the realm bits too. Pass `WorldClient::client_mut()` to low-level transfer methods and look up the route again after commit.

## Registration, placement and limits

[Directory transitions](src/directory.rs) run under one mutex. No network I/O occurs while the mutex is held. Each connection carries one RPC at a time. Protocol version 1 uses Postcard over length-framed `TcpSession` messages. The directory packet budget is 16 KiB plus 128 bytes of metadata allowance, excluding the outer frame prefix.

| Setting | Default | Effect |
| --- | --- | --- |
| `max_nodes` / `max_rooms` | 64 / 4,096 | Live registrations and directory entries. Expired rooms still count until reconciled |
| `lease_duration` | 30 s | Only `heartbeat` renews a registration. For this default, schedule renewal every 10 s on a monotonic clock |
| `transfer_timeout` | 10 s | Reservations consume a destination slot alongside the existing source slot. Expiry is processed on incoming requests |
| `messages_per_room` / `max_queued_bytes` | 64 / 8 MiB | Per-room pending messages and aggregate queued payload bytes. Individual payloads range from 1 byte to 16 KiB |
| `first_epoch..=last_epoch` | `1..=u64::MAX` | Inclusive allocation range for one authority lifetime. Aborted transfers also consume epochs |

1. Register once per connection. The initial request and each client reply have a five-second deadline. Ordinary traffic leaves lease expiry unchanged. A disconnect can leave the node registered until its deadline.
2. Call `assign(room)` for a new room or `lookup(room)` to find an existing one. Among nodes with free slots the smallest occupied fraction wins, counting reservations. Ties go to the lowest node ID. Another node can receive the assignment.
3. The selected node calls `check(owner)` before activation. Check the complete assignment and lease again at external commit boundaries. Stop writes on heartbeat failure. `inspect(room)` provides diagnostic information even while routing is suspended.
4. After handling outstanding deliveries and stopping the room, call `release(owner)`. Reusing the room number allocates a new epoch.

## Mailbox delivery

`send(owner, sequence, payload)` tracks a positive increasing sequence per sender lease and destination room epoch. A successful enqueue returns `true`. A duplicate or older sequence returns `false`, even after acknowledgment. Gaps retire all skipped numbers. A full queue returns `WouldBlock` without advancing the watermark. A new sender lease starts a new sequence space. Already queued deliveries retain their original `sender_lease`.

Only the owning node can read and acknowledge the FIFO head. The same item remains visible until the matching receipt is acknowledged. Put a stable application operation ID in the payload and apply it idempotently. The following callback may see a retry if processing succeeds but the reply to `ack` is lost.

```rust
use liltwire_cluster::{Client, Owner};
use std::io;

async fn consume_one(
    receiver: &mut Client,
    owner: Owner,
    apply_once: impl AsyncFnOnce(&[u8]) -> io::Result<()>,
) -> io::Result<bool> {
    let Some(delivery) = receiver.poll(owner).await? else {
        return Ok(false);
    };
    apply_once(&delivery.payload).await?;
    receiver.ack(owner, delivery.receipt).await?;
    Ok(true)
}
```

Unacknowledged mail blocks normal transfer and release. An abort preserves sequence history. A commit creates a new destination epoch with an empty mailbox. Memory-only recovery discards unacknowledged deliveries. Persistent recovery retains them. Deduplicate by business ID across leases.

## Transfer and recovery

Use [`transfer`](src/transfer.rs) with a dedicated authenticated, ordered peer stream and a [`CheckpointStore`](../liltwire-game/src/storage.rs) per node. File-backed `SnapshotStore` and the optional [database adapters](../liltwire-storage/src/lib.rs) implement this contract. Give source and target **different directories or database namespaces**. Staging a newer epoch in the source store could prevent rollback.

| Phase | Required action | Write authority |
| --- | --- | --- |
| Freeze | Stop inputs, drain mail, call [`Room::freeze`](../liltwire-game/src/lib.rs) and await any periodic recorder. Retain the frozen game | Old handles stay closed |
| Prepare | Source calls `prepare(owner, target)`. Keep both leases live and budget time for both storage writes | `lookup` and normal room operations return `WouldBlock` |
| Stage | Run `transfer::send` and `transfer::receive` concurrently. Store the source state, verify the reservation, decode and save the target, then mark it `ready` and return a receipt | The target holds a `Staged` value without permission to run |
| Commit | After a successful receipt the source calls `commit`. The target verifies the new assignment in `Staged::start` and rebinds all players | Only the new owner can pass `check` |

The game codec must include members, applied input sequences, pending actions and random state. The transfer sends a versioned manifest and 32 KiB chunks. The BLAKE3 digest covers both assignments, the tick and the payload. The target checks its payload limit before allocating. Stream I/O deadlines and the reservation lifetime are separate. A receipt alone cannot activate a room.

- **Pre-commit failure.** Abort a pending reservation, verify the original owner and then use `FrozenRoom::resume`. A staged checkpoint may remain on the destination.
- **Lost commit response.** Query ownership on another registered link. If committed state was lost in memory, call `transfer::restore` with a trusted minimum tick and verify the returned stage before resuming. Fallback copies, wrong epochs and stale ticks are rejected.
- **Expired owner.** Fence the old writer and reconcile the authoritative checkpoint first. `recover_expired` validates the head before claiming a fresh epoch and saving it. If that save fails, reconcile the directory and storage before retrying. A bare `Client::recover` changes ownership only.

## Measure local performance

[directory_load](examples/directory_load.rs) The same owner is checked 20,000 times with 64 registered nodes. Compare the runs with 0 and 2,048 pending transfers for other rooms. The single-threaded timer includes framing, RPC and scheduling over in-memory streams. It excludes network latency.

```sh
cargo +stable run --locked --release -p liltwire-cluster --example directory_load
```

## Failure handling and verification

| Error kind | How to respond |
| --- | --- |
| `InvalidInput` / `InvalidData` / `FileTooLarge` | Check limits, IDs, codec version, payload size and checkpoint integrity |
| `AlreadyExists` / `NotFound` | Resolve a duplicate registration or room, or look up a missing or expired reservation |
| `WouldBlock` | Check capacity, pending deliveries and transfer status before retrying |
| `PermissionDenied` / `NotConnected` | Stop using stale identities, assignments or receipts. Revalidate through a live authorized link |
| `TimedOut` / unexpected disconnect | A cancelled or timed-out RPC invalidates the client. Reconcile the result before issuing another mutation |
| `StorageFull` | Stop allocating when the epoch range or serial space is exhausted. Never wrap identifiers |

### Persistent directory

Open [Coordinator::persistent](src/directory/journal.rs) or `Realm::persistent` on a blocking thread with a dedicated trusted directory. Use `OpenMode::Create` once and `OpenMode::Resume(min_revision)` with an independent trusted revision floor on restart. Persistent directories reject `seal`. Stop on a missing, stale or damaged head.

The original persistent format syncs the entire bounded directory before replying. Uncommitted transfers abort on reopen and their allocated epochs stay consumed. All leases expire. Register, compare `owners()` with `inspect`, then recover. Use `write_value(owner, expected, bytes)` for one lease-fenced value of up to 16 KiB per room. Release deletes this value. For larger snapshots reserve it for [RoomArchive](../liltwire-app/src/recovery.rs). Fence unrelated external effects separately. Validate disk durability and throughput in the deployment environment. The local lock grants no cross-host quorum.

### PostgreSQL coordinator takeover

Enable `postgres`. Every candidate must use the same writable primary, directory name, realm configuration and limits. [Conditional updates to a single row](https://www.postgresql.org/docs/17/transaction-iso.html) arbitrate the coordinator term. The deployment must prevent dual primaries, loss of acknowledged transactions and database rollback. Never use a read replica to check a lease or let a separate file directory serve the same rooms.

1. Run `Coordinator::ensure_postgres_schema(&pool).await?` with a migration role. Use `Coordinator::postgres(pool, name, limits, OpenMode::Create, ttl)` only for initial provisioning. Resuming needs SELECT and UPDATE. Names are 1–128 ASCII letters, digits, dots, underscores or hyphens. Leases last one second to one hour.
2. A standby calls `Coordinator::standby_postgres(pool, name, limits, min_revision, ttl, poll)` with a positive polling interval at most the lease duration. For a scoped pool, call `Realm::postgres(id, limits, nodes, pool, name, OpenMode::Resume(min_revision), ttl)` and retry only `WouldBlock` with backoff. Keep historical owners on the roster. Retain a trusted independent minimum revision. Stop and reconcile on missing data, checksum failures or ambiguous acquisition. Never fall back to Create.
3. Recover rooms as above. Supervise `maintain_leadership()` alongside admission. On renewal failure withdraw readiness, stop accepting traffic and shut down existing connections. The host owns discovery, World registration, external write fencing and readiness after recovery. Every successful directory RPC checks the term, revision and [database clock](https://www.postgresql.org/docs/17/functions-datetime.html) on the primary. Local stats, owners and term numbers are diagnostic only.
4. Each durable change rewrites the entire directory, up to 64 MiB encoded. Bound rooms, mailbox load, value sizes and concurrent connections per pool. Measure database latency, write amplification and renewal headroom. Storage failures, oversized heads and cancellation during SQL disable every local handle. Resolve ambiguous commits from the acquired head before repeating business effects.

The [takeover tests](tests/postgres.rs) expire leases and corrupt test records. Point `LILTWIRE_TEST_POSTGRES` only at a disposable empty database and run from the repository root.

```sh
cargo +stable test --locked -p liltwire-cluster --features postgres --test postgres -- --ignored --test-threads=1
```

### Optional incremental mode

Use `Coordinator::incremental` or `Realm::incremental` with a fresh dedicated directory. Reopen through the same API with `OpenMode::Resume(min_revision)`. Full and incremental formats are distinct. Keep existing deployments on the original API until an offline migration has been reconciled.

Room value writes, sends and acknowledgements replace a single overlay containing the rooms changed since the last full checkpoint. A 33rd dirty room or an ownership or registration change publishes a new full checkpoint. An older overlay becomes obsolete. Both heads must exist, with valid checksums and a matching base for newer deltas. Retain an independent trusted minimum revision and back up the complete quiesced directory.

Run `cargo +stable run --locked --release -p liltwire-cluster --example durable_load -- incremental`, then repeat with `full`. The [benchmark](examples/durable_load.rs) measures 100 writes after warmup and verifies reopen. The reported file length excludes filesystem write amplification.

### Planned restart

1. Stop admissions, sends and migrations. Drain deliveries, resolve transfers, freeze rooms and save their authoritative state, minimum tick and owner. Keep old writers quiescent.
2. Call `Coordinator::seal()` or `Realm::seal()`. Unacknowledged mail or live reservations return `WouldBlock`. Success permanently fences all clones and existing connections at the directory. Repeating the call returns the same snapshot.
3. Atomically publish [DirectorySnapshot::encode](src/snapshot.rs) bytes and the matching checkpoint versions in trusted storage. Stay offline and retry on write failure. The snapshot carries only the realm, owners, epoch and serial watermarks. The checksum detects damage. The host must detect rollback.
4. Isolate the old authority, verify freshness, bound the read and call `DirectorySnapshot::decode(&bytes, limits.max_rooms)`. Allocate a fresh disjoint range with `first_epoch` above `snapshot.last_epoch()`. Aborted migrations consume epochs too. Allow at least one epoch per restored room and finish recovery before scheduling new rooms.
5. Call `Coordinator::restore(limits, &snapshot)` or `Realm::restore(id, limits, nodes, &snapshot)`. Keep the same realm and previous owner IDs. Register new nodes and compare `snapshot.owners()` with `inspect`. All old leases have expired. Use `recover_expired` and `Staged::start` as in the [checkpoint test](tests/transfer.rs) before opening traffic.

A crash loses unsealed state and mailboxes. Earlier snapshots cannot establish the latest owner. Memory mode provides no automatic takeover or cross-lease deduplication.

The [directory](tests/directory.rs), [realm](tests/realm.rs) and [transfer](tests/transfer.rs) tests use Rust, loopback sockets, virtual time and temporary stores. Run the full suite or select an individual test target.

```sh
cargo +stable test --locked -p liltwire-cluster
cargo +stable test --locked -p liltwire-cluster --test directory
cargo +stable test --locked -p liltwire-cluster --test realm
cargo +stable test --locked -p liltwire-cluster --test transfer
cargo +stable fmt -p liltwire-cluster --check
cargo +stable clippy --locked -p liltwire-cluster --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings -D missing_docs" cargo +stable doc --locked -p liltwire-cluster --no-deps
```

## Independent revision floor

For full or incremental storage call `Coordinator::with_revision_floor` or `Realm::with_revision_floor` during blocking startup, before cloning or serving. Use `OpenMode::Create` only for explicit provisioning. Independently verify existing state before bootstrapping a floor. Reattach the guard on every restart with host-supplied paths, limits and trusted minimum.

```rust,ignore
let mode = OpenMode::Resume(minimum);
let directory = Coordinator::incremental(data_path, limits, mode)?
    .with_revision_floor(floor_path, mode)?;
```

Durable mutations sync the directory and then the floor before replying. A sync failure seals the directory. Resume rejects missing, corrupt or fallback markers and revisions below the minimum. A head ahead of its marker advances the floor before serving. Reconcile lost replies by business ID.

Assign a dedicated protected path to each authority. Keep its realm binding and prevent simultaneous rollback of both volumes. Revision checks cannot distinguish different contents at equal revisions or arbitrate writers across hosts. Never retry failed recovery with Create. Measure the extra file reads, writes and syncs separately.
