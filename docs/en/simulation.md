# Liltwire simulation and acceptance plan

[中文](../zh/simulation.md) · [Roadmap](../../ROADMAP.md) · [Operations](operations.md) · [Single-host Spot baseline](spot-validation.md) · [System regression](regression.md)

On 2026-12-26 the local S1–S5 baseline ran before a two-host Alibaba Cloud Spot exercise for S1 and S5. The [runner](../../crates/liltwire-app/examples/simulation.rs) uses the existing World and coordinator. Cargo tests reuse the payment adapters, network simulator and Outbox. Run commands from the repository root with synthetic data.

### Evidence boundaries

The local selection passed 114 tests. Its five ignored cases were separately exercised using temporary PostgreSQL, MySQL, standalone Redis and a three-node Redis cluster. Election and simulator runs are separate. The cloud used Linux binaries cross-compiled from the working tree before the dependency update. On `6520d75` plus this change the final local all-feature regression passed 648 with zero failures and 59 ignored by default. Counts overlap. Short load and natural takeover steps were added to CI. No remote CI result is claimed for this revision.

## Phase 1 · Local automation

### S1 · Leadership across processes

Use a fresh disposable PostgreSQL primary. Put its test URL in `LILTWIRE_TEST_POSTGRES`. The account must be able to create tables. Use a fresh scope each time. On slow startup wait for `term=1 saved=1` before launching standby.

```sh
cargo +stable test --locked -p liltwire-cluster --features postgres --test postgres -- --ignored --test-threads=1
cargo +stable build --locked -p liltwire-app --features postgres --example simulation
sim=target/debug/examples/simulation
scope="trial_$(date +%s)"
"$sim" primary "$scope" &
pid=$!
sleep 1
"$sim" standby "$scope" && wait "$pid"
```

[Four fault tests](../../crates/liltwire-cluster/tests/postgres.rs) cover competing claims, unfinished migration, storage loss, cancellation, corruption and roster checks. The two-process test waits for natural expiry. The first leader saves a value and one message, then stops renewing. After the six-second database lease expires, require term 2, the original value, exactly one acknowledged message, an empty subsequent poll and revision 2. Old writes and renewals must fail. This exercises a single authoritative database. Database split brain and power loss require separate drills.

### S2 · Payments and S4 · Notifications

```sh
cargo +stable test --locked -p liltwire-providers --all-features --test payment_channels --test payment_replay
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test checkout --test commerce
cargo +stable test --locked -p liltwire-adapters --features kubernetes --test outbox
cargo +stable test --locked -p liltwire-app --features eventbus,fjall --test framework capacity_
```

- [Channel fixtures](../../crates/liltwire-providers/tests/payment_channels.rs) exercise signatures and payloads for Alipay, WeChat Pay, Apple and other providers offline. The [merchant test](../../crates/liltwire-app/tests/checkout.rs) submits the same event 100 times with one first acceptance. A late pending status, wrong amount, wrong environment and failed verification must leave the delivered order intact. Check one balance change, receipt and notification.
- The [loopback HTTP test](../../crates/liltwire-adapters/tests/outbox.rs) drives OutboxDispatcher through 429, 500, 502 and 503 responses, records success without replying, then returns 204. Require one effect per event ID and zero pending or dead entries. Other tests cover timeout, quarantine and replay. The kubernetes feature provides the existing HTTP client. No Kubernetes connection is needed.
- Use distinct empty databases for PostgreSQL checkout and lookup tests. Configure LILTWIRE_TEST_POSTGRES, LILTWIRE_TEST_MYSQL, LILTWIRE_TEST_REDIS and LILTWIRE_TEST_REDIS_CLUSTER as applicable. Follow the [adapter guide](../../crates/liltwire-adapters/README.md) for ignored tests. No SMS, email or on-call channel receives actual messages.

### S3 · Mobile and network conditions

```sh
cargo +stable test --locked -p liltwire-game --test net_sim --test netcode -- --nocapture
cargo +stable test --locked -p liltwire-app --test session_transport
cargo +stable test --locked -p liltwire-app --test browser -- --include-ignored --test-threads=1
LILTWIRE_IOS_SIMULATOR="$IOS_UDID" cargo +stable test --locked -p liltwire-app --test browser -- --ignored --test-threads=1
LILTWIRE_ANDROID_EMULATOR="$ANDROID_SERIAL" cargo +stable test --locked -p liltwire-app --test browser -- --ignored --test-threads=1
```

Run the last two commands separately on booted targets. Use a simulator UDID for iOS or an emulator-* serial listed by adb devices for Android. Put adb on PATH. The tests require tsc and default to isolated Chrome when no simulator is selected. Android reaches host loopback at 10.0.2.2. Keep these services private.

The [seeded matrix](../../crates/liltwire-game/tests/net_sim.rs) sends serialized frames every 20 ms. The synthetic tuples are one-way base latency in milliseconds, loss probability and maximum additional jitter in milliseconds.

| LAN | Wi-Fi | 5G | 4G | Weak | Severe |
| --- | --- | --- | --- | --- | --- |
| 5 / 0% / 1 | 30 / 0.5% / 10 | 50 / 1% / 15 | 100 / 3% / 30 | 300 / 10% / 100 | 800 / 30% / 300 |

Each profile adds 5% duplication, 10% reordering and a five-second suspension. Check full baseline recovery, rejection of late regressions and convergence at tick 600. [Session tests](../../crates/liltwire-app/tests/session_transport.rs) resume after 5 and 29 seconds, then require a new login after 31 and 120 seconds against a 30-second grace period. Another test advances virtual time by 72 hours with 288 renewals, 72 reconnects and continuous command sequences.

### S5 · Sustained traffic

```sh
cargo +stable run --locked -p liltwire-app --example simulation -- local 10 300
for players in 100 500 1000 5000; do
  target/debug/examples/simulation local "$players" 15 || break
done
```

Use only on isolated loopback or private networks. The synthetic player verifier and plaintext TCP are unsuitable for public service. Each player waits 100 ms after each response and reconnects after a 50 ms interruption halfway through. Check identity, payload and server sequence on every exchange. Any client failure exits nonzero. Percentiles are upper bounds of 100 µs buckets. Timing begins after login and includes resume and logout. Latency measures command round trips only. Valid ranges are 1–5,000 clients and 1–259,200 seconds.

| Host | Players | Seconds | Replies | QPS | P50 ms | P95 ms | P99 ms | P99.9 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Local | 10 | 300.038 | 29,240 | 97.45 | 0.6 | 1.3 | 1.6 | 3.7 |
| Local | 100 | 15.034 | 14,600 | 971.12 | 1.3 | 3.2 | 4.7 | 8.7 |
| Local | 500 | 15.192 | 68,643 | 4,518.29 | 1.5 | 27.1 | 72.2 | 137.7 |
| Local | 1,000 | 15.112 | 103,790 | 6,868.18 | 3.0 | 198.0 | 281.6 | 482.2 |
| Local | 5,000 | 15.372 | 370,008 | 24,069.60 | 67.4 | 160.8 | 201.6 | 240.2 |
| Two Spot hosts | 10 | 300.036 | 29,480 | 98.25 | 0.7 | 0.8 | 0.9 | 2.4 |

Every client resumed with no incorrect replies. Local runs used debug builds and shared a process with the World. The four 15-second runs expose failures and tail latency. Do not extrapolate throughput or infer production limits. Further timed gates are 100 players for 15 minutes, 500 for 30 minutes, 1,000 for one hour and 5,000 for two hours before real 24- and 72-hour soaks. Define CPU, memory, error and latency limits before each increase. Stop on a breach. Virtual time only verifies clock-dependent behavior.

## Phase 2 · Two Spot instances

```sh
CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
  cargo +stable portable build --locked --release --audit \
  --target x86_64-unknown-linux-gnu.2.31 -p liltwire-app --features postgres --example simulation
```

1. Use two temporary instances in one isolated VPC with automatic release and no public ingress. Transfer the same encrypted binary and verify it on each machine. Restrict access to the temporary PostgreSQL primary. Verify its TLS certificate on the remote connection. Use the same scope and database.
2. Run `./simulation serve "$PRIVATE_ADDR:17931"` on A and `./simulation load "$PRIVATE_ADDR:17931" 10 300` on B. PRIVATE_ADDR is A's private address. In separate terminals run the primary role on A and standby on B. Verify both exit statuses. The election drill stops renewal while PostgreSQL stays available.
3. The run used two Shanghai zone B ecs.t5-lc2m1.nano instances with one vCPU, 512 MiB, a 20 GiB disk, Debian 12.15 and no swap each. A hosted PostgreSQL 15 and the World. B drove traffic. At 04:40 UTC on 2026-12-26 the standby took over and acknowledged the retained message. The original leader could no longer write. At roughly one-second intervals, minimum MemAvailable was 301956/345268 KiB and maximum observed simulation process VmHWM was 5276/5188 KiB on A/B respectively, excluding PostgreSQL. Neither kernel recorded additional OOM kills.
4. A quoting error interrupted the initial monitoring script. Only the complete rerun is reported. Both instances, two disks, security group, switch and VPC were verified deleted. Actual eviction, cross-region partitions and database primary failover remain untested.

## Phase 3 · Channel and device acceptance schedule

T is the first working day with isolated test merchants, test products, an approved Webhook endpoint and two authorized devices available. No external bookings or transactions have been made.

| Window | Owner and scope | Evidence |
| --- | --- | --- |
| T | Payments, Alipay and WeChat Pay | Create, verify, query, replay and refund through an available official sandbox or controlled merchant. Compare redacted provider receipts, order, ledger, mail and Outbox |
| T+1 | iOS and payments, Apple IAP | Purchase and restore with sandbox accounts and products. Verify duplicate notifications, revocation, environment, transaction binding and single entitlement |
| T+1 | Operations, test Webhook | Deliver only to the approved test endpoint. Check throttling, lost acknowledgement, recovery, replay and ID deduplication |
| T+2 | Client QA, one Android phone and one iPhone | Use the candidate build. Switch Wi-Fi and cellular, lock the screen and background for 5/29/31/120 seconds. Record OS, build, generation, sequence and final room state |
| T+3 | Release owner | Block on unresolved charges, repeated debits, regressions or unauthorized writes. Rerun failed and adjacent paths after fixes |

Chrome and an iPhone 16 simulator with iOS 18.6 passed both SDK exercises covering login, push, reconnect and logout. No Android AVD was installed and the official image download failed. Android emulation remains unverified. Merchant services, the external receiver and physical devices require separate acceptance. Retain redacted evidence only.
