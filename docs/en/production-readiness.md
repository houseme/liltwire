# Liltwire production readiness and acceptance checks

[简体中文](../zh/production-readiness.md) · [Workspace](../../README.md) · [Integration guide](README.md) · [Verification](contributing.md)

[Developer guide](developer-guide.md) · [Small-instance Spot validation](spot-validation.md)

[Gateway TLS and mutual authentication](gateway-tls.md) · [Release checks, alerts and recovery](operations.md)

[Two-host drill, merchant exports and supervised services](resident-operations.md)

This review covers 27 library or service packages and the CLI. Loopback examples support integration testing. Before a multi-host launch with paying players, verify the applicable P0 items below.

## 1. Release priorities

| Priority | Missing capability | Acceptance check |
| --- | --- | --- |
| P0 | Authoritative recovery after an unplanned outage | Choose PostgreSQL takeover or deploy the file [independent revision floor](../../crates/liltwire-cluster/README.md#independent-revision-floor) on protected storage. Rehearse cross-host fencing, storage loss and late writes |
| P0 | Multi-node admission and account revocation | Shared floors, persistent notification retries and idle checks are available. Verify that all endpoints read the same primary. Exercise partitions, issuer restarts and partial control delivery |
| P0 | Orders and fulfillment reconciliation | Reservations, authenticated callbacks, order-total queries, SQL bindings and pending delivery recovery are available. Verify real providers, refunds, chargebacks, audited corrections and archival |
| P0 | Rollout authorization and incident handling | Use two-person approval, linked history and a revision-bound failure threshold. Confirm application on every replica. Isolate one reader and verify admission stops on expiry while other replicas can accept a higher rollback revision |
| P0 | Capacity and recovery drills | Agree on latency, error, restoration and data loss budgets. Run sustained representative workloads, rolling restarts, network isolation and backup restoration. Retain inputs and results |
| P1 | Business worker recovery | Use DurableQueue, inspect the next expected event sequence and queue age, then use ReplayBook for controlled repairs. Resume a paused consumer without duplicating effects |
| P1 | Compatibility and incident diagnosis | Test old SDKs against new servers, real browsers and coordinated schema/config changes. Correlate failures across gateway, World, revision and backend |
| P2 | Game-specific services | Enable [social and commerce](../../crates/liltwire-app/README.md#persistent-services-and-optional-domains) for relationships, chat reports, durable groups, catalog and inventory. Evaluate trade and content distribution separately. Establish ownership, retention, quotas and audit rules first |

### Delivery order for a multi-World deployment

For games with real payments and multiple gateways, integrate the first three workflows with process startup and shutdown before release, restore and capacity drills. Enabling a Cargo feature exposes an API. The game host owns scheduling, authorization and deployment policy.

| Priority | Existing implementation and gap | Deliverable and acceptance test |
| --- | --- | --- |
| P0 Coordinator takeover | The [PostgreSQL directory](../../crates/liltwire-cluster/src/directory/postgres.rs) arbitrates terms and [room archives](../../crates/liltwire-app/src/recovery.rs) reject obsolete publication. The host coordinates discovery, readiness and room recovery | Connect renewal failure to readiness withdrawal, World registration, per-room validation and traffic restoration. Isolate the former leader on another host, then reconnect it. Reject all old-term writes, preserve acknowledged revisions and ticks, and replay unacknowledged mail. Measure time to the first successful request and the loss window |
| P0 Payment reconciliation | [Order queries](../../crates/liltwire-app/src/commerce/lookup.rs), [delivery recovery](../../crates/liltwire-app/src/commerce.rs) and [reversals](../../crates/liltwire-app/src/commerce/reversal.rs) now have a [resident worker](#resident-services) for individual orders. [Statement imports](resident-operations.md#merchant-exports) need validation with the actual merchant export | Rate-limit reservation queries per channel and sweep pending deliveries separately. Match merchant ID, provider transaction and ledger receipt. Send unmatched settlements, amount differences and incomplete proofs to review. Interleave repeated callbacks, queries and restarts. Verify a single balance increment, one receipt mail and deduplicable events |
| P0 Distributed sessions | [Revocation requests](../../crates/liltwire-app/src/infrastructure/revocations.rs) survive restarts. [Tickets](../../crates/liltwire-gateway/src/identity/tickets.rs) remain local to the issuer | Retry at startup and periodically. Measure oldest request, failed targets and actual closure latency. Rejoin an offline issuer across two gateways and two Worlds. Older generations cannot resume, renew or receive successful replies. Current generations remain usable. Test fresh login and progress recovery after permanent issuer loss |
| P0 Rollout and cutover | [Shared policy](../../crates/liltwire-app/src/rollout.rs) binds a revision to a base topology. Receipts attest installation. Account routing and gameplay experiments use distinct assignment inputs | Integrate approval identities, the live instance roster, health, exposure and business failure rates. Verify topology changes before draining existing owners. Isolate a replica, check admission closure after expiry and roll back healthy replicas at a higher revision. Check both selected accounts and controls |
| P0 Disaster recovery | [Revision floors](../../crates/liltwire-cluster/src/directory/journal.rs), room pointers, ledger, merchant records and event cursors live separately | Produce a recovery manifest and consistency checker. Restore into an empty environment and verify ownership, referenced objects, purchase receipts and cursors. Missing referenced data or a stale backup must block admission. File recency cannot establish committed state |

### Measure before optimizing

| Area | Evidence and decision |
| --- | --- |
| P1 Directory write amplification | Each durable PostgreSQL change writes the complete directory, capped at 64 MiB encoded. Measure incremental files separately. Hold room count, mailbox depth and mutation mix fixed. Record bytes per commit, P99, database wait and renewal headroom. Consider separate pools or incremental publication after profiling, then rerun takeover tests |
| P1 Merchant and queue capacity | The [merchant journal](../../crates/liltwire-app/src/commerce/archive.rs) holds 1,024 active orders. Each revocation group tracks 512 pending accounts and 64 gateways per account. Monitor free slots, oldest work, conditional-write conflicts and scan duration. Exercise archival, grouping and retry limits while retaining transaction bindings |
| P1 Operations | [Capacity alerts](../../crates/liltwire-app/src/capacity.rs) cover freshness, leases and the outbox. Recovery tasks expose last success and consecutive failures. Add backlog thresholds for the deployment. Correlate [replay audit](../../crates/liltwire-app/src/repair.rs) with business receipts. Test deduplication and delivery of both alerts and recoveries after an outage |
| P1 Client releases | Retain old compressed frames, configuration tables and snapshots alongside released SDKs. Compare decoded results across upgrades and build an independent game with a new route. Exercise suspend, network changes and ticket expiry on actual mobile devices |
| P2 Optional domains | [Friends, guilds, chat and reports](../../crates/liltwire-app/src/social.rs) already exist. Scope cross-realm trading, item instances, inventory and asset patching per game. Define ownership, capacity, compensation and audit before enabling trades |

Agree on recovery time, acceptable data loss, latency and error budgets before each drill. Check business outcomes independently. Stop rollout on a successful old-term write, duplicate credit or admission of a revoked generation. Retain the relevant revisions and receipts. See [verification](#4-verification).

## 2. Coverage by package

| Packages | Available | Next work |
| --- | --- | --- |
| [Network](../../crates/liltwire/src/lib.rs) · [Gateway](../../crates/liltwire-gateway/src/lib.rs) | Six transports, limits, circuits, cohorts and handoff | Production endpoints, certificate rotation, slow readers, external probes and network drills |
| [World](../../crates/liltwire-app/src/server.rs) · [Actors](../../crates/liltwire-actor/src/lib.rs) | Authenticated dispatch, generations, drain, async actors and optional Tellus | Restore domain state, cap child cardinality and reconcile late effects and child restarts |
| [Game](../../crates/liltwire-game/src/lib.rs) · [Cluster](../../crates/liltwire-cluster/src/lib.rs) | Fixed steps, visibility, prediction, replay, leases, handoff, inbox, file journals and PostgreSQL takeover | Integrate recovery readiness and external write fencing. Measure tick work, full-state fallbacks and freeze latency |
| [Storage](../../crates/liltwire-storage/src/lib.rs) · [Adapters](../../crates/liltwire-adapters/src/lib.rs) | Bounded pools, conditional writes, checkpoints, presence, discovery and outbox | Schema migration, archival, restore tools, pool wait and lease expiry monitoring |
| [Providers](../../crates/liltwire-providers/src/lib.rs) · [HTTP API](../../crates/liltwire-api/src/lib.rs) | Identity, OTP, payment channels, HTTP routing and authorization hooks. The app supplies merchant orders and fulfillment | Host-managed HTTP session issuance and expiry, credential rotation, statement reconciliation, proxy boundaries and provider sandbox tests |
| [Profile](../../crates/liltwire-profile/src/lib.rs) · [Economy](../../crates/liltwire-economy/src/lib.rs) | Conditional updates, migration, receipts, transfers and recovery | Measure independent players, hot accounts and transfers against the serial write point before partitioning |
| [Matchmaking](../../crates/liltwire-matchmaking/src/lib.rs) · [Leaderboard](../../crates/liltwire-leaderboard/src/lib.rs) | Party queues, rating ranges, frozen seasons and settlement | Use DurableQueue and League for recoverable placement and global settlement. Each partition holds up to 16,384 members and updates process the whole partition |
| [Progression](../../crates/liltwire-progression/src/lib.rs) · [Mailbox](../../crates/liltwire-mailbox/src/lib.rs) | Deduplication, progress, claims and attachments | Reconcile unfinished claims, monitor expiry and retain tombstones and receipts past retry windows |
| [Events](../../crates/liltwire-eventbus/src/lib.rs) · [Scheduler](../../crates/liltwire-scheduler/src/lib.rs) | Watermarks, retries, dead letters, leases and time windows | Scan pending intent, repair gaps and test lease loss and old job definitions |
| [Trust](../../crates/liltwire-trust/src/lib.rs) · [Moderation](../../crates/liltwire-moderation/src/lib.rs) · [Ops](../../crates/liltwire-ops/src/lib.rs) | Budgets, evidence, penalties, preview and audit | Calibrate on labelled replay, monitor skipped checks, review appeals, track enforcement acknowledgements and compensate failures |
| [Tables](../../crates/liltwire-tables/src/lib.rs) · [Flags](../../crates/liltwire-flags/src/lib.rs) | Indexed tables, tick changes and experiments | Coordinate configuration and protocol versions. Gateway cohorts use account IDs, while gameplay experiments use scoped player IDs and a secret. Record both assignments |
| [Protocol](../../crates/liltwire-protocol/src/lib.rs) · [CLI](../../tools/liltwire-cli/src/main.rs) | Rust and TypeScript generation, games and deployment templates | Old client fixtures, compatibility gates and template upgrades. Replace loopback-only examples and development credentials in deployed services |
| [Logging](../../crates/liltwire-logging/src/lib.rs) · [Observability](../../crates/liltwire-observability/src/lib.rs) · [Analytics](../../crates/liltwire-analytics/src/lib.rs) | Rotation, local metrics, OTLP and bounded analytics | Cross-process correlation, alerts, retention and privacy reviews. Use authoritative ledgers for reconciliation |

## 3. Operational changes

### Resident services

Start and supervise these futures explicitly. Deploy them separately by scope or bind them to a leadership term as in the [two-process example](../../crates/liltwire-app/examples/resident.rs). Use one database writer per directory and one active scanner per merchant journal and revocation group. Overlapping scanners rely on idempotency and can increase queries and notices.

| Entry point and feature | Operation | Acceptance |
| --- | --- | --- |
| [TakeoverController](../../crates/liltwire-cluster/src/takeover.rs) · `postgres` | Call `new(pool, name, limits, minimum, policy)`, then `subscribe()` and `run` or `run_realm`. Elections only resume existing state. The recovery callback receives the term handle and previous owners and returns a future owning listeners and tasks | Admit players only in `Serving`. Recovery permits registration, heartbeats, inspection, takeover and reading room values. Recover every room and check its checkpoint and minimum tick. Missing or damaged state and incomplete ownership stop activation. Renewal loss, recovery timeout or interrupted service retire handles and connections before a new attempt |
| [PaymentReconciler](../../crates/liltwire-app/src/commerce/reconciler.rs) · `commerce` | Use the same shop, registry, ledger, mailbox and outbox as callbacks. Each allowlisted channel has its own scan. Delivery and terminal audit run independently even with an empty allowlist | Allow at most 16 trusted order-total channels. Query all their unarchived orders. Bind reservations through normal validation and compare existing charges by status, transaction, amount and payer. Report refunds, charges after cancellation and ledger discrepancies for review. Never automatically reverse, grant or restock on a discrepancy. [Statement comparison](resident-operations.md#merchant-exports) covers archived orders and orphan charges |
| [AccountFloors::run_revocation_retries](../../crates/liltwire-app/src/infrastructure/revocations.rs) · `adapters,profile` | Share durable storage with `revoke_and_notify`. Supply current local issuers and the control bus. Restart the scanner when the issuer roster changes | Reopen at the beginning, retry unconfirmed targets at the current floor and preserve newer requests. Verify actual disconnects through shared generation and idle checks |

[Scans](../../crates/liltwire-app/src/maintenance.rs) start immediately. Defaults are 16 IDs per page, a separate 30-second timeout for each read and item, and five seconds between pages. Failed pages back off exponentially to 60 seconds. Longer provider retry hints take precedence. Budget for consecutive queries within each page. Cursors and backoff reset on restart, so enforce shared quotas in the provider adapter. Keep observers nonblocking. Export aggregate counters and send failed identifiers only to restricted operations systems.

Cancel the token and await the task. A cancelled operation may already have committed. Retry with its original business key. Losing a term drops its service future. Keep connection tasks owned by that future and fence external writes at commit time. For graceful maintenance close admission and drain first, then cancel the controller.

**Local drill** requires a disposable empty PostgreSQL database in `LILTWIRE_TEST_POSTGRES`. The example uses an offline charge and a memory control bus. Run `seed` once and replace 4 with the reported `minimum_revision`.

```sh
cargo +stable build --locked -p liltwire-app --example resident --features commerce,postgres
target/debug/examples/resident seed
target/debug/examples/resident run 4
```

Run the same `run` command in another terminal. The first candidate reports `Serving`, `revocation_received`, `revocation_confirmed` and `receipt_verified`. The second waits. Stop the first with Ctrl+C or SIGTERM. The second acquires a higher term and reports `receipt_verified` again. Stop the second process. Deploy authenticated node links, real providers and a shared transport for live traffic.

The first suite uses controlled time. The second deliberately expires a lease and requires a dedicated empty database.

```sh
cargo +stable test --locked -p liltwire-app --features commerce --test resident
cargo +stable test --locked -p liltwire-app --features commerce,postgres,fjall --test resident -- --ignored --test-threads=1 postgres
```

### Ingress, nodes and diagnostics

1. Configure the [standalone Gateway](../../crates/liltwire-gateway/README.md#gateway-tls-and-mtls) or [application server](../../crates/liltwire-app/README.md#tls-and-mtls). Separate player, node and operator roots. Require Gateway client certificates at each World and dedicated mTLS for probes. Retain account revocation and ticket checks.
2. For cluster RPC use `TlsListener::accept_authenticated` to map the verified leaf to a trusted roster. Pass only the resulting node ID to `Coordinator::serve_as`. Bind the realm too for `Realm::serve_as`. For rotation allow both certificates for the same node until old streams drain. See the [registration mismatch test](../../crates/liltwire-gateway/tests/tls.rs).
3. [Split deployments](../../crates/liltwire-app/tests/tls.rs) should verify 503 for an invalid upstream identity, authorized reconnects and rejection of anonymous diagnostics. After rotation check the frontend, upstream, control connections and probes separately. Drain old streams and rehearse multi-host failure recovery in the target environment.
4. With `adapters`, configure [`CapacityLimits`](../../crates/liltwire-app/src/capacity.rs) for the sampling interval and call `CapacityMetrics::alerts`. Missing or stale samples only report data quality. Fresh samples count leases down and use the last observed lag and dead letter count. The host decides which alerts affect readiness.

### Unplanned coordinator restart

Create a single authority with `Coordinator::persistent(path, limits, OpenMode::Create)` on a trusted local filesystem. Open it off the async executor. Retain an independent lower bound on directory revisions and game ticks. For [RoomArchive](../../crates/liltwire-app/src/recovery.rs), enable one database feature and dedicate the coordinator's per-room value to the archive head. All nodes must share durable, non-evicting blob storage.

1. Save a complete checkpoint with expected room revision zero initially and the last returned revision thereafter. Keep this number distinct from the owner epoch and global directory revision. The archive uploads immutable bytes first. Publication rechecks the writer's lease, epoch and expected revision at the coordinator. Interrupted uploads can leave unreferenced blobs. Retain them until a safe collection window.
2. Fence the prior authority. Reopen the original directory with `OpenMode::Resume(min_revision)`. Register the node, inspect the room and fence external writers before calling `client.recover(expired)`. Load or start from the committed pointer with the new owner and the minimum acceptable tick. The snapshot epoch records its original writer. Only the new owner may publish the next tick.
3. Stop on missing, damaged, rolled-back or conflicting state. Deduplicate pending deliveries. Do not release the room before recovery because release removes the pointer. A second failure during takeover still leaves the last committed pointer available.

The [process-loss test](../../crates/liltwire-app/tests/crash_recovery.rs) exits two children without graceful cleanup, recovers a 90 KB checkpoint and an unacknowledged delivery and verifies continued simulation. The directory has one authority. Its file lock provides no cross-host quorum. Only committed checkpoints are recoverable.

### Standby coordinator takeover

Enable `postgres` and follow the [takeover procedure](../../crates/liltwire-cluster/README.md#postgresql-coordinator-takeover). When managing the lifecycle directly, a standby uses `standby_postgres` to wait for expiry. The new leader runs `maintain_leadership` while the database rejects new operations from the former term. Withdraw old readiness and account for in-flight operations. Reconnect Worlds and reconcile checkpoints and unacknowledged deliveries before directing traffic to the replacement. Never provision an empty replacement directory. Use a single writable database that retains acknowledged transactions. Rehearse database promotion, split-brain prevention, external effects and cross-host recovery time separately.

### Fenced publication of room records

Use [RoomArchive](../../crates/liltwire-app/src/recovery.rs) to publish complete room-scoped values such as inventory replicas, scores and round state together with an optional simulation checkpoint. Reserve one directory value per room. Every writer must use the protocol and readers must follow the published index. Direct SQL updates, ledger operations and provider calls still need their own transactions or idempotency.

```rust
async fn update_room(
    archive: &liltwire_app::recovery::RoomArchive,
    client: &mut liltwire_app::cluster::Client,
    owner: liltwire_app::cluster::Owner,
    expected: u64,
    tick: u64,
    snapshot: Vec<u8>,
    inventory: &[u8],
    score: &[u8],
) -> std::io::Result<u64> {
    let pending = archive.stage(
        client, owner, expected, Some((tick, snapshot)),
        &[("inventory", inventory), ("score", score)],
    ).await?;
    pending.publish(client).await
}
```

1. Read `read_record(client, owner, "score")` for the shared revision and optional bytes. Missing names return `None`, empty values return `Some(vec![])`. Combine reads only when their revisions match. New rooms start at revision zero. Separate room revisions, owner epochs, ticks and global directory revisions.
2. `stage` uploads immutable data without changing the published version. Update 1–64 names per batch with at most 64 distinct names per room. Use 1–64 ASCII letters, digits, dots, underscores or hyphens per name. Values and the encoded checkpoint share the database max_payload budget. Omitted names and an omitted checkpoint retain previous values. A supplied checkpoint must advance the tick.
3. `publish` checks the original writer, live lease, epoch and expected revision in one durable directory write. A reservation returns WouldBlock. After transfer, the previous owner loses access. On AlreadyExists re-read before merging. Retrying the same staged object confirms success only when the identical index is still current at exactly the next revision.
4. After lost replies or process exit, recover under the actual owner and reconcile revision and application operation ID before retrying. Stop on data loss or digest conflicts. Keep backups and pending uploads. Never infer publication from upload time. Check references across rooms before collecting shared content.
5. Checkpoint-only writes retain LWA1. First publication of named records switches to LWA2. Subsequent saves preserve these records. Upgrade all readers, writers and recovery tools first. Older versions cannot read LWA2. Maintain heartbeats and use the new owner on takeover. Room release removes the index.

Run `cargo +stable test --locked -p liltwire-app --features fjall --test crash_recovery`. For a disposable database set the matching LILTWIRE_TEST_POSTGRES, LILTWIRE_TEST_MYSQL or LILTWIRE_TEST_REDIS variable. Run `cargo +stable test --locked -p liltwire-app --features fjall,postgres --test crash_recovery postgres -- --ignored`, replacing both occurrences of postgres for another backend. Never use production databases.

### Payment settlement

Enable `commerce`, the required payment channel and persistent storage. [Shop](../../crates/liltwire-app/src/commerce.rs) holds up to 256 products and 1,024 active orders per merchant journal. Reserve inventory against a trusted player, product revision, quantity, provider, payer and environment. Cancel only after the provider confirms that the checkout cannot settle.

1. Pass the original HTTP bytes and headers to `Shop::accept_notification`. The server selects the channel and `NotificationScope`. Product notifications must match SKU and quantity. Order-total notifications must carry the signed merchant order and total, with no SKU and protocol quantity one. Providers without a signed merchant order need a separate verified binding. Never deserialize a player request into `accept_verified`.
2. Only a matching successful payment moves the order to `Paid`. After a duplicate or lost reply, reconcile the original order. Call `fulfill` or page through `recover_pending` with a limit of 1–64. Inspect every result, advance with the last ID and restart future sweeps from zero. Apply backoff and alert on persistent failures.
3. SqlBank commits the merchant reference, channel transaction, first notification binding, credit, ledger and `economy.fulfilled` event in one SQL transaction. Query `purchase_receipt(order)` when a commit response is lost. The merchant journal, receipt mail and `shop.delivered` notification recover in separate steps using stable keys. Deduplicate both event streams independently. KV banks rely on the merchant journal for channel uniqueness.

See the [callback and recovery tests](../../crates/liltwire-app/tests/checkout.rs) and [native SQL conflict tests](../../crates/liltwire-economy/tests/payment_atomic.rs). Callback tests use an offline provider. Run each SQL suite on its own disposable empty database.

### Recover a missing payment callback

1. Enable [merchant queries](../../crates/liltwire-app/src/commerce/lookup.rs) only for trusted order-total channels. Start each sweep at `shop.reserved_orders(channel, 0, 64)`, then page after the last ID. Rate-limit per channel, back off and alert on repeated failures. Keep provider and verification policy under server control.
2. Call `shop.reconcile_order_total(&registry, channel, id, now).await` for each reservation. The registered provider must support merchant-order lookup. The query has a five-second timeout. A successful charge must match the exact merchant ID, currency, amount and payer and include a transaction ID. The first lookup binding uses a local receipt prefixed with `lookup:v1:` because a query has no notification ID. A late callback for the same transaction is replayable.
3. On `Confirmed`, respect disputes and run `recover_pending` even for a duplicate. Unconfirmed results, timeouts and mismatches never trigger delivery or inventory release. The generic lookup cannot prove SKU, quantity or environment. Exclude SKU-bound channels. Orders requiring environment proof return `Unsupported` and need independent verification.

### Distributed session revocation

Use `WorldBuilder::account_versions` and `GatewayAdapters::versions` with the same authoritative, non-evicting store on all replicas. Use `issue_checked` for grants. Synchronous issuance returns `Unsupported` on a guarded World. The [revocation report](../../crates/liltwire-app/src/infrastructure.rs) records the effective floor and failed target indexes. Persist the floor first, then send up to 16 notices concurrently within one five-second budget. Retry missing targets with the same minimum. Queue acceptance alone does not prove disconnection.

World checks login, resume, commands, heartbeat, renewal, pushes and successful replies. Quiet sessions recheck every 15 seconds by default. Set `account_recheck_interval` to tune this against storage capacity. Failed idle checks close the session. Account for active handler and storage latency in the eviction budget. Call `ctx.revalidate().await?` after queueing and still fence durable commits separately. See [missed notifications and in-flight revocation](../../crates/liltwire-app/tests/session_governance.rs) and [two-gateway coverage](../../crates/liltwire-app/tests/scoped_gateway.rs).

### Persistent revocation retries

With `adapters,profile`, share one protected non-evicting store per control group. [AccountFloors::revoke_and_notify](../../crates/liltwire-app/src/infrastructure/revocations.rs) records the request before raising the floor and notifying local Worlds and gateway queues. Concurrent requests merge outstanding destinations at the highest requested minimum. The store tracks up to 512 pending accounts with 64 gateways each. A queue failure still attempts the floor write and returns an error. Check the effective floor, alert and resubmit all targets.

On startup and periodically, page from `pending_revocations(0, 64)` using the last account as the next cursor. Call `retry_revocation(account, worlds, bus)` with every current local World. Confirmed gateway names drop out of that request. Lost acknowledgements can duplicate notices. Inspect failed World indexes and gateway names. Pending work can include a floor write that has yet to run. Keep shared generation checks on every replica and measure actual session closure separately.

### Disputes before delivery

The [dispute workflow](../../crates/liltwire-app/src/commerce/dispute.rs) requires commerce and ops for holds and decisions. Every commerce worker enforces the hold. The host authenticates staff and binds a verified ticket to the original order, merchant, payment transaction and environment. One dispute is supported before the first delivery attempt.

**Upgrade before enabling**. Pause intake and recovery, drain old writers and reconcile legacy Paid orders against the original ledger. Upgrade all readers and writers together. Normal fulfillment now writes Delivering, which old readers cannot decode. Avoid mixed binaries or a direct downgrade.

1. For a Paid order, operations staff or an administrator call `hold_dispute(actor, order, ticket, at, &bank)`. The original ledger must show no credit. A journal CAS selects either Disputed or Delivering. A failed hold cannot establish non-delivery. Reconcile the original order before further action.
2. Page through `disputed_orders(after, limit)` with a limit of 1–64. Inspect status for the original ticket. Disputed orders stay out of pending recovery. Direct fulfillment returns WouldBlock without a credit, receipt or Outbox event.
3. A different administrator calls `decide_dispute(actor, order, ticket, outcome, at)` with the matching ticket. An identical retry returns false. A conflicting decision fails.
4. Release moves to Cleared. Resume with fulfill or recover_pending. The release decision is preserved before credit. Back up `shop:dispute:v1:{order}` alongside the journal and archive.
5. Withhold permanently prevents delivery and preserves charge bindings. Inventory and external payments remain unchanged. Read the disposition through `dispute_decision` before or after archival. Reconcile waiting refunds using `reconcile_reversal`. A withheld order with no ledger credit ends in NoDelivery without a debit.

Once fulfillment has claimed the order, use reconciliation or reversals based on verified external outcomes.

### Order archival and reversals

Check `Shop::stats`, page through `terminal_orders` and use `settlement` to recover a ledger operation by its original request. A delivering order can resume with the original ID. Investigate conflicting or rejected credits. Upgrade all writers and readers before the first `archive` call. Only cancelled, withheld or fulfilled orders may retire. The archived copy, first operator and time, and charge bindings precede removal from the active journal. An interrupted copy can be retried. The archive counter extends the original encoding and blocks legacy readers. Retain and restore the active and archived records, bindings and ledger together.

With `commerce,ops`, trusted operations staff can submit a verified full refund, partial item refund or final chargeback against a fulfilled order using `open_reversal`. Require a separate administrator and a ticket for `approve_reversal`. Only then call `apply_reversal` to collect the corresponding in-game units once. Retain the original payment and stock history. Scan `unresolved_reversals` across 64 shards, up to 64 cases per page and 4,096 retained cases per shard. Retry only approved cases with the original ID. Insufficient balances retain the refused operation for manual reconciliation. Use `resolve_reversal` with a separate ticket to close an unresolved submission or refusal. Reconcile ambiguous approved debits before attempting manual closure.

For `ReversalKind::PartialRefund { quantity }`, use a positive item count below the original quantity. Supply the confirmed refund amount in `ReversalNotice.amount`. Both the original price and the granted units must divide exactly by the purchase quantity. For two items costing 200 minor units and granting 14 game units, refunding one requires 100 minor units in the same currency and recovers 7 game units. Retry ambiguous results with the original request ID.

### Multiple refunds and pending fulfillment

Upgrade all readers, writers and staff tools before using new variants. Existing enum discriminants are preserved. Old binaries cannot read a shard containing an unknown variant. Retain compatible readers during rollback. The host verifies the provider decision and staff identity. No provider refund is initiated here.

1. Give each confirmed provider refund a distinct reference. Supply its individual amount in the original currency through both `ReversalKind::AmountRefund { minor_units }` and `ReversalNotice.amount`. Never submit a cumulative amount.
2. Call `shop.open_reversal_case(actor, &notice, now)`. The result is the case ID and a creation flag. An identical retry returns the same ID and false. Conflicting evidence, short ID collisions and over-refunds fail. The reference is bound first. Reconcile failures with the same evidence and never infer a case ID.
3. Use the returned ID for all subsequent operations. Legacy IDs equal order IDs. New IDs use the upper half of u64. Preserve them exactly, for example with decimal strings. Read one decision with `reversal(case_id)` or all cases with `order_reversals(order, after, limit)`. Page using the last `case_id()`, up to 64 per page. IDs are unordered in time. Restart each sweep at zero.
4. Amount refunds for Paid or Credited orders enter `AwaitingFulfillment`. Continue original delivery including mail and Outbox. Call `reconcile_reversal(case_id, &bank)` to verify the completed ledger credit and advance to Submitted. An incomplete order returns WouldBlock. Investigate credit mismatches. Reconciliation never posts a debit or blocks original delivery.
5. Approve each case independently and call `apply_reversal(case_id, &bank)`. Retries use `shop:reversal:{case_id}`. For 20 units bought at 200 minor units, refunds of 50 and 150 collect 5 and 15 units. A refund of 1 cannot convert exactly and is rejected.
6. One shard CAS reserves the cumulative amount and inserts the case. Legacy refunds, pending deliveries, unapproved cases, insufficient funds and manual closures all consume the cap. Back up case shards, reference indexes, order history and ledger together.

Handle inexact conversions, prepayment cancellation, cancellation after a delivery claim, external dispute adjudication and cross-currency refunds separately.

### Shared account rollout for fixed pools

To require installation receipts, assign a unique trusted boot ID per replica. Use `watch_replica` or `refresh_and_ack` and grant write access only to the instance receipt. Read `missing_replicas(expected, instances)` with 1–64 distinct active instances. Verify health and use that same revision for the following CAS. Receipts attest past installation. They do not prove current liveness.

Enable `adapters` and one of `postgres`, `mysql`, `redis` or `fjall` on `liltwire-app`. Use shared storage with reliable compare-and-swap for replicas. Fjall supports local reopen tests. Reserve a dedicated, non-evicting key in a protected namespace per rollout group.

1. Construct `RolloutStore::new(db, key, base)` with the same initial Gateway configuration on each replica. An authorized publisher initializes the head at the base revision with `publish(None, policy)`. Never initialize defaults on a failed gateway read.
2. Call `store.bind(server).await?` on a fixed-route server with verified adapters before accepting traffic. Missing, damaged or mismatched records fail startup. Use the returned gateway for routing. Give the store sole authority over revisions.
3. Read `let (rev, mut p) = store.load().await?;`, edit `p.candidate_bps` and publish with `store.publish(Some(rev), p).await?`. Concurrent conflicting edits cannot both commit. An identical retry of the current head succeeds. Reconcile ambiguous writes by reading. Clear both account lists for a complete switch. Retain prior values for rollback at a higher revision.
4. Replicas poll independently and can skip versions. Check `liltwire_gateway_route_revision`, `liltwire_gateway_rollout_candidate_bps` and per-backend registration counts on every replica. During a rollout the application gateway needs a responding eligible instance per active version in every nonempty served scope, within one probe cycle. Overrides can activate a zero-share version. Probes never carry over across revisions.
5. The example below tolerates transient failures for up to 30 seconds since the last valid read. On expiry the follower permanently closes admissions and returns a timeout. Passing this error to Server cancels connections. Reconcile the head before restarting.

```rust
use std::time::Duration;
use liltwire_app::gateway::shutdown_signal;

let (server, gateway) = store.bind(server).await?;
server.run_until(async {
    tokio::select! {
        result = shutdown_signal() => result,
        result = store.watch(&gateway, Duration::from_secs(1), Duration::from_secs(30)) => result,
    }
}).await?;
```

The [store](../../crates/liltwire-app/src/rollout.rs) retains one full policy up to 1 MiB with a checksum bound to the key and base configuration. Use a new key when changing the topology or base revision. Upgrade all readers before using `ops` and `publish_approved`. Two distinct operators authorize the change. `history` follows up to 64 linked revisions. `rollback_if_unhealthy` requires the original revision, enough samples and an inclusive failure threshold. The host owns authentication, independent audit, storage rollback detection and preflight validation. Publication is eventually consistent across replicas.

### Shutdown and delivery

- For an embedded World, call `close_admissions()` to stop issuing tickets, reject logins and resumes and wake pending handshakes. Existing sessions can finish and log out. Then call `stop().await`. The World cannot reopen. Inspect `liltwire_world_admissions_closed`.
- Generated binaries and the standalone gateway handle Unix SIGTERM and Ctrl+C. An application Server lowers readiness and gives connections five seconds before reversing module startup. Adapter gateways also cancel and unregister sessions. Budget extra time for hooks and checkpoints. The standalone gateway uses `shutdown_timeout_secs`.
- Set `with_handler_timeout(Duration::from_secs(10))?` on [OutboxDispatcher](../../crates/liltwire-adapters/src/outbox.rs) and inspect `handler_timeouts()`. Renewals do not reset the attempt deadline. Timeout retries the same event ID and exhaustion sends it to dead letters. Deduplicate effects at the consumer. Remote operations and blocking work can outlive the handler. Store deadlines remain separate. The event bus applies its supplied deadline automatically.

## 4. Verification

```sh
cargo +stable test --locked -p liltwire-app --features adapters,commerce,fjall --test crash_recovery --test checkout --test commerce --test session_governance --test scoped_gateway
cargo +stable test --locked -p liltwire-cluster --test directory persistent_directory_survives_an_abrupt_exit
cargo +stable test --locked -p liltwire-app --features adapters --test framework
cargo +stable test --locked -p liltwire-app --features adapters,fjall --test rollout_store
cargo +stable test --locked -p liltwire-gateway --test rollout --test routing
cargo +stable test --locked -p liltwire-adapters --test outbox
cargo +stable test --locked -p liltwire-app --features tellus --test tellus
cargo +stable test --locked --workspace --all-features
```

[CI](../../.github/workflows/ci.yml) covers default, focused and full builds, documentation and a generated game. Run `cargo +stable test --locked -p liltwire-app --all-features --test rollout_store -- --ignored` with three [disposable database URLs](../../crates/liltwire-storage/README.md), or filter by backend. Cross-host incidents and production recovery require separate drills.

### PostgreSQL replica drills

Set `LILTWIRE_TEST_POSTGRES` only for a disposable empty database. Tests deliberately expire leases and corrupt test state. They exercise competing pools, cancellation and connection loss, obsolete publication, 90 KB checkpoint recovery, concurrent fulfillment and revocation retries. Payment and notification transports are test doubles. Persistence runs against PostgreSQL. Verify provider sandboxes, network partitions and database promotion separately before release.

```sh
cargo +stable test --locked -p liltwire-cluster --features postgres --test postgres -- --ignored --test-threads=1
cargo +stable test --locked -p liltwire-app --features commerce,postgres,fjall --test crash_recovery --test commerce --test session_governance -- --ignored --test-threads=1 postgres
```

### Recovery, settlement and revocation checks on 2026-12-25

With the concurrent workspace changes, 579 tests passed on Rust stable 1.101.0. The 47 opt-in tests passed separately, including 44 storage and business checks, two SDK checks and one headless Chrome reconnect exercise. Counts overlap with the earlier baseline.

- Two abrupt exits preserved a 90 KB snapshot and pending delivery. Recovery rejected stale ownership, an excessive minimum tick, corrupted data and orphan uploads.
- PostgreSQL and MySQL allowed one of two orders competing for one charge. Overflow left no payment receipt or new outbox entry. Reopening after credit and retrying concurrently delivered one receipt mail and one event of each kind.
- PostgreSQL, MySQL and Redis covered idle revocation. Fjall retained the floor across restarts. Partial notifications identified failed targets. A revocation during command execution suppressed a stale successful reply.

Use fresh disposable databases for each of `payment_atomic`, `checkout` and `session_governance`. The payment provider was an offline fixture. Live charges, cross-host partitions and power loss remain unverified.

### Earlier isolated baseline on 2026-12-25

An isolated copy of the stated baseline ran on Rust stable 1.101.0. The default suite passed 452 tests. The full suite passed 542 tests, including tests shared with the default suite. The other 39 opt-in tests passed separately against disposable PostgreSQL, MySQL, standalone and three-node Redis, and the Rust and TypeScript SDK checks. Local Fjall tests covered reopening storage.

- [Loopback tests](../../crates/liltwire-app/tests/framework.rs) confirmed that an unreachable account-only canary changes readiness to 503 despite a healthy control. Recovery returns 204. Pending logins close while authenticated players can finish and log out.
- [Stored rollout tests](../../crates/liltwire-app/tests/rollout_store.rs) exercised conflicting writes, skipped revisions, rollback, corruption and expiry. [Outbox tests](../../crates/liltwire-adapters/tests/outbox.rs) exercised timeouts across renewals and dead-letter handling under virtual time.
- Generated monolith and split services ran a two-player match. All three processes and the standalone gateway exited with code zero after SIGTERM. Local checks also covered rustfmt, strict Clippy, strict rustdoc and actionlint.

Remote CI, payment providers, cross-host faults, production traffic and recovery objectives require separate evidence.
