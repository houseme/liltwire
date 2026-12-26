# Two-host drill, merchant exports and supervised services

[中文](../zh/resident-operations.md) · [Production checks](production-readiness.md) · [Regression](regression.md)

## Two-host drill

[failover](../../crates/liltwire-app/examples/failover.rs) coordinates two processes through an isolated PostgreSQL primary. Each host uses a loopback World. No inbound game port is required. Configure `LILTWIRE_TEST_POSTGRES` on both hosts for the same disposable database. Across hosts use a protected network and verify the database certificate and host name. Never use production storage. Pick a new run ID of 1–48 ASCII letters, digits, underscores or hyphens per trial.

```sh
cargo +stable build --locked -p liltwire-app --features postgres --example failover
CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
  cargo +stable portable build --locked --release --audit \
  --target x86_64-unknown-linux-gnu.2.31 -p liltwire-app --features postgres --example failover
```

For ARM64 select `aarch64-unknown-linux-gnu.2.31`. Distribute the appropriate file from `target/<arch>-unknown-linux-gnu/release/examples/failover`. Start A first and wait for phase=seeded. Start B within the 90-second process timeout.

| Failure | A | B | Required result |
| --- | --- | --- | --- |
| Lease renewal stops while A remains online | `./failover primary trial01 pause` | `./failover standby trial01` | A reports late_write=rejected and both processes exit 0 |
| Abrupt exit | `./failover primary trial02 exit` | `./failover standby trial02` | A bypasses cleanup and exits 86 after B arms. B must also exit 0 |

A commits a 90,000-byte checkpoint at tick 37 and an unacknowledged message, then stages an unpublished change. B acquires term 2 through the controller after the four-second lease expires. It verifies ownership, payload, the absence of the late marker, a single acknowledgement and a successful write and read of tick 38. No database clock or lease edits are used. B measures `ready_upper_ms` from just before the arm signal to the first successful ownership check with its monotonic clock. The bound includes coordination overhead and excludes player login.

**Earlier local baseline.** Concurrent provisioning initially hit PostgreSQL 23505. A now creates the table and B waits with a deadline. Native process pause / exit observations after the fix were 4638 / 4604 ms. Starting B first gave 4657 ms in pause mode. Two ARM64 Debian containers and PostgreSQL 17 on an internal Docker network observed 4399 / 4344 ms. Both finished at term 2 and revision 9. These single observations do not establish a production recovery target, a physical network partition or database promotion.

### Two-host Shanghai Spot check on 2026-12-26

Built `e4a42ae` locally with Rust stable 1.101.0 and cargo-portable 0.9.0. Both Shanghai zone B `ecs.t5-lc2m1.nano` instances used one vCPU, 512 MiB, a 20 GiB efficiency disk and Debian 12.9 without swap or public IPs. Cloud Assistant delivered the archive. Both hosts verified the archive and the three executable checksums. A hosted PostgreSQL 15.20 with TLS, fsync and synchronous commit. Both clients verified the server certificate and address inside a dedicated VPC.

```sh
CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
  cargo +stable portable build --locked --release --audit \
  --target x86_64-unknown-linux-gnu.2.31 -p liltwire-app --features commerce,postgres \
  --example failover --example resident --example simulation
```

Use a fresh ID per trial. The first pair started the primary first. The second pair swapped roles and started the standby first. The database stayed on A. Each handoff started at revision 5, restored a 90,000-byte tick 37 checkpoint, acknowledged one message and verified tick 38 by reading it back. All four database heads ended at term 2, revision 9.

| Primary → standby | Mode | Primary / standby exit | Readiness upper bound | Late publication |
| --- | --- | --- | ---: | --- |
| A → B | pause | 0 / 0 | 4,243 ms | Rejected |
| A → B | exit | 86 / 0 | 4,546 ms | Original process exited |
| B → A | pause | 0 / 0 | 4,608 ms | Rejected |
| B → A | exit | 86 / 0 | 4,505 ms | Original process exited |

**Resident interruption.** A separate resident seed returned revision floor 4. A served at term 2, revision 6, received a revocation and verified the receipt. After B reported standby, SIGKILL terminated only A's resident child with exit 137. B served at term 3, revision 8, verified the receipt again and shut down cleanly on SIGTERM. The database contained one order binding, one `economy.fulfilled` event and one `shop.delivered` event. This covered test receipt and event persistence using an offline payment fixture and a process-local control bus.

**Concurrent load.** From 07:28:01 to 07:33:01 UTC, the [two-host simulation](simulation.md) used an independent TCP World on A and ten paced clients on B. Over 300.021 s, all ten resumed, with 29,510 replies, zero failures and 98.36 requests/s. P50 / P95 / P99 / P99.9 were 0.5 / 0.8 / 0.9 / 3.7 ms. At roughly one sample per second, A / B yielded 300 / 301 samples, 229,896 / 282,844 KiB minimum available memory and 8,336 / 7,740 KiB maximum observed per-drill-process VmHWM, excluding PostgreSQL. Neither OOM kill counter increased. Clients shared the drill hosts but used a separate World from the room undergoing takeover.

**Cost and scope.** Both instances used the same zone with no public bandwidth and a 35-minute automatic release safeguard. Immediate cleanup after sampling was verified for both instances, both disks, the security group, switch and VPC. Check current availability and [Spot billing](https://help.aliyun.com/zh/ecs/spot-instance) before repeating. These four observations establish functional behavior only. Whole-instance reclamation, database loss, cross-zone partitions and live player migration remain untested.

## Merchant exports

Enable `statements`. Authenticate and verify provider downloads and merchant scope, bound decompression and retain original detail and control files separately. Parse an unpacked CSV using [Statement::parse](../../crates/liltwire-app/src/commerce/statement.rs) on a blocking worker. Call `shop.compare_statement(&bill, &expected_orders, &bank).await`. A fingerprint identifies input bytes. A statement cannot authorize delivery or a debit.

| Profile | Bindings and amounts |
| --- | --- |
| [WeChat Pay direct merchant v3 ALL](https://pay.wechatpay.cn/doc/v3/merchant/4013071246) | UTF-8, exact app and merchant, submerchant 0, CNY, business date and summary row. Compare gross order and requested refund amounts. Use WeChat refund IDs. Flag nonfinal refunds |
| [Alipay transaction export](https://help.alipay.com/enterprise/knowledgeDetail.htm?knowledgeId=201603401913) and [trade detail mapping](https://s.apifox.cn/apidoc/docs-site/3618910/doc-3271416) | Chinese UTF-8 or GBK trade detail subset with `#账号:[merchant]`, completion time, business type, original order amount and refund batch or merchant refund reference. Charges are positive and refunds negative. Compare gross amounts before merchant discounts |

Limits are 16 MiB and 100,000 details. Control files contain a business day, detail count, separate positive charge and refund totals in fen, and expected local charge IDs for the same day, merchant and channel. An empty index checks only the provider-to-local direction. Do not infer business dates from delayed callback arrival. Duplicates, mixed merchants, malformed amounts and inconsistent totals fail the batch.

See [WeChat](../../crates/liltwire-app/tests/fixtures/wechat-all.csv), [Alipay](../../crates/liltwire-app/tests/fixtures/alipay-trade.csv) and their adjacent TOML controls. Use an independent empty test database. The first command provisions synthetic records. The second can run with a read-only account on the same test data.

```sh
cargo +stable test --locked -p liltwire-app --features statements,ops,postgres \
  --test statements -- --ignored --test-threads=1 postgres_trade
cargo +stable run --locked -p liltwire-app --features statements,ops,postgres \
  --example statement -- crates/liltwire-app/tests/fixtures/alipay-trade.toml \
  crates/liltwire-app/tests/fixtures/alipay-trade.csv
```

The [operator command](../../crates/liltwire-app/examples/statement.rs) exits 0 for a clean comparison, 2 for discrepancies and 1 for an incomplete check. The sample returns 2. Four detail rows yield one match, an unbound payment, an unknown order and a refund requiring review. The reverse check adds one missing provider charge. Detail numbering starts at 1. A missing row has no number. Keep order-level reports private.

Active and archived orders are checked. With `ops`, a refund requires the corresponding reviewed reversal and debit receipt, or confirmed non-delivery. Retry store failures. Investigate discrepancies independently. Live merchant exports, statement download, bank settlement and transfers remain outside this drill.

## Management and alerts

With `commerce`, build a [ResidentManager](../../crates/liltwire-app/src/maintenance/resident.rs) as in [resident](../../crates/liltwire-app/examples/resident.rs). Use a single merchant's shop, ledger, mailbox, outbox and trusted order-total channels, plus current local Worlds and a shared control transport. Use `run` independently or `run_with_controller` with `postgres`. Return a service future owning heartbeats and connection tasks after restoring the rooms. Workers run only during a confirmed serving term. Term loss cancels its child token. Cancel and await the group on shutdown. Reuse stable keys after interruption.

- Call `manager.monitor()` before startup. Attach `Server::with_resident_monitor` to expose aggregates on `/metrics`. Add `readiness_probe(move || monitor.ready())` only when these services should gate `/readyz`. Every task must read its index and alerts must clear. Standbys do not accept traffic.
- Track `liltwire_resident_ready`, `liltwire_resident_serving_term`, `liltwire_resident_failure_streak`, `liltwire_resident_success_age_seconds`, `liltwire_resident_publish_errors_total` and `liltwire_resident_statement_differences`. An age of -1 means no sample. Keep channel slot order stable. Identifiers and raw errors stay out of labels.
- Default thresholds are three failing sweeps or index failures and 60 seconds of tolerance at startup or beyond planned retries. A clean sweep clears failures. Use `monitor.record_statement(&report)` for up to 256 unresolved comparisons. A clean recheck of the same file and index clears that entry. Replay open comparisons after process restart.
- Supervise `monitor.run_alerts` separately. Use a unique stable producer per instance, dedicated durable storage and an event queue. Only changes emit `resident.alerts`. Retries preserve event UUID and sequence. An empty set signals recovery. Consumers must deduplicate. The drill accepts separate `LILTWIRE_DEMO_ALERT_PRODUCER` values per instance to enqueue to its test SQL outbox. Monitor process death and scrape errors externally.
