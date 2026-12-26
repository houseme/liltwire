# Release checks, capacity alerts and recovery

[中文](../zh/operations.md) · [Gateway TLS](gateway-tls.md) · [Production readiness](production-readiness.md) · [Roadmap](../../ROADMAP.md)

This guide covers Gateway, World and business services. The host calls the Rust APIs. The standalone gateway accepts only its own control commands on stdin. Run Cargo commands at the workspace root.

## 1. Preserve release evidence

Choose the baseline, candidate and rollback target with the same business feature set. Start with the fixed fixtures.

```sh
cargo +stable run --locked -p liltwire-cli -- protocol check \
  crates/liltwire-protocol/tests/fixtures/business_v1.rs crates/liltwire-app/src/business.rs
cargo +stable run --locked -p liltwire-cli -- protocol release \
  crates/liltwire-protocol/tests/fixtures/encounter_v1.rs \
  tools/liltwire-cli/templates/lib.rs tools/liltwire-cli/templates/rules.toml \
  tools/liltwire-cli/tests/fixtures/encounter-release.toml > target/release-proof.toml
```

Confirm both commands succeed and inspect the output. Redirection can leave an empty file on failure. Expect protocol 1 to 2, rules revision 1, candidate revision 2, rollback revision 1 and routes 1 and 2. Substitute the actual sources, rules and manifest for a release. Check the source and rules digests, required APIs and rollback target. Validate business values separately.

The [CI workflow](../../.github/workflows/ci.yml) is configured to upload `target/release-proof.toml` under a name including the commit SHA and run attempt. Download and verify it against the candidate. Deployment and rollback are separate steps.

## 2. Canary and rollback

1. Record scope, participating instances, policy revision and baseline errors, latency and online counts. Use a fresh instance identity on every start.
2. Authenticate distinct requester and reviewer identities. Bind approval to the environment and entire policy. Call [RolloutStore::publish_approved](../../crates/liltwire-app/src/rollout.rs) with the expected revision. Re-read state and review approval on conflicts.
3. Install through `refresh_and_ack` or `watch_replica`. Pause expansion if `missing_replicas` lists expected instances. Check storage reads, policy installation and acknowledgement writes. Verify readiness, login, resume and an application command independently.
4. Pass an observation window for the same revision to `rollback_if_unhealthy` when the agreed error threshold is reached. Restore the known good policy at a higher revision, then verify acknowledgements and business results. Drain or migrate existing sessions separately.

Old acknowledgements cannot establish readiness for restarted processes. Account rollout, connection splitting and business flags have distinct state.

## 3. Capacity sampling and response

Pass `metrics.clone().with_alerts(limits)` to `Server::with_capacity_metrics` to expose five `liltwire_capacity_alert{reason="…"}` gauges. Fixed reasons are `missing`, `stale`, `lease_expiring`, `outbox_lag` and `dead_letters`. Use `liltwire_capacity_alert == 1` to select active conditions. Inactive gauges are zero. Monitor scrape failures separately. Handles without with_alerts keep the original metrics.

Enable `adapters`. Create one [CapacityMetrics](../../crates/liltwire-app/src/capacity.rs) per sampling scope and pass a clone to `Server::with_capacity_metrics`. Collect directory, Outbox, view and replay counters in the background. Call `record` only after every source succeeds. Preserve the previous sample on failure. Scrapes read precomputed data.

| Alert | Trigger | Response |
| --- | --- | --- |
| Missing | No complete sample | Check sampler startup and shared handle |
| Stale | Age ≥ stale_after | Check blocked sources and storage timeouts. Only Stale is returned until recovery |
| LeaseExpiring | Known minimum lease less elapsed sample age ≤ minimum_lease | Check renewals and authority. Stop dependent writes after expiry |
| OutboxLag | Positive sampled lag of oldest ready event ≥ outbox_lag | Check consumers, retries, downstream availability and sequence |
| DeadLetters | Dead count > tolerated_dead | Reconcile existing effects before replay |

For the [clock test](../../crates/liltwire-app/tests/framework.rs), use stale_after of five seconds, minimum_lease of one second, outbox_lag of two seconds and tolerated_dead of one. A sample with a three-second lease, two seconds of lag and two dead letters initially reports lag and dead letters. Two seconds without updates adds a lease alert. At five seconds only Stale remains. Select thresholds for the deployment's sampling interval and service budget.

Check `liltwire_capacity_sample_available` and `liltwire_capacity_sample_age_ms` before `liltwire_directory_minimum_lease_ms`, `liltwire_outbox_oldest_ms`, `liltwire_outbox_dead` and `liltwire_view_full_ratio`. The exported lease reflects capture time. The alert deducts elapsed time. Call `alerts` to evaluate local conditions. The host owns notifications and readiness decisions. Keep `readiness_probe` fast and local. Exclude accounts, orders and message contents from metric labels.

### Deliver capacity alerts

Enable `eventbus`. Periodically call `publish_alerts(&store, &bus, "realm.1", now).await` on a handle configured with `with_alerts`. Supply trusted Unix seconds. Use one serial producer per scope and 1–96 ASCII letters, digits, dots, hyphens or underscores in its name. Poll even without new samples to detect staleness and lease countdowns. Keep publishing outside HTTP scrape callbacks.

1. Persist publication state in a dedicated non-evicting Store. Use [OutboxBus](../../crates/liltwire-eventbus/src/outbox_bus.rs) with a separate durable queue so alerts do not inflate the monitored backlog. Healthy initial samples and unchanged states are silent.
2. Decode topic `capacity.alerts` version 1 using `event.read::<CapacityNotice>()`. The complete set is in `active`. An empty set signals recovery. Missing or Stale means unknown health. Keep prior business incidents open until a fresh sample arrives. Keep identifiers and message content out of producer names.
3. The publisher saves the event before enqueueing. On saturation, a lost reply or cancellation, retry with the same store, producer and destination. Each call can replay one pending event and publish one current change. Deduplicate by UUID and apply in sequence order. Intermediate changes between polls are not recorded.
4. Use a [Subscription](../../crates/liltwire-eventbus/src/dispatch.rs) to route events to a host notification adapter. Successful publication confirms queue acceptance. Verify actual delivery, deduplication, recovery and retry behavior with the target on-call service before rollout.

## 4. Recovery order

For interrupted expansion use `League::partitions` to check the source count and pending target. Reopen the source and retry the same `expand` if pending. Rankings remain available while writes and settlement pause. After publication refresh replicas and replay unacknowledged scores in revision order with original arrival times before settlement. Investigate conflicting keys and preserve frozen source partitions. See [expanding an open season](../../crates/liltwire-leaderboard/README.md#expanding-an-open-season).

Check the [independent revision floor](../../crates/liltwire-cluster/README.md#independent-revision-floor) before recovery. Follow the [partition migration steps](../../crates/liltwire-leaderboard/README.md#read-only-migration-of-settled-seasons) for copying settled seasons.

| Incident | Recovery | Evidence before readmission |
| --- | --- | --- |
| Coordinator exit | Fence old writers, preserve directory files, Resume at a trusted minimum revision, verify owners and minimum archive ticks, reclaim rooms individually | Committed transfers name the target, reservations retain the source, stale writes fail and pending messages resume in sequence |
| Missed account revocation | Raise the shared floor before notifying issuers and gateways. Inspect both failure lists from revoke_account_report and retry with the same floor | Idle sessions close. Old tickets and lower generations fail even after an offline issuer returns |
| Dispute before delivery | [Hold and review](production-readiness.md#disputes-before-delivery). Scan disputed_orders and confirm the durable hold. If already Delivering, reconcile the original credit and effects | Retry released orders by original ID. On permanent withholding verify no credit, mail or delivery event and reconcile waiting refunds to NoDelivery |
| Payment accepted, delivery uncertain | Check provider, merchant, amount and order. Reconcile with settlement and retry pending orders through recover_pending with original IDs | Balance, ledger, mail and Outbox agree. Preserve unresolved external results for manual review |
| Missing sequence or dead letter | Check Subscription::next_sequence, the original event and prior effects. Record operator, reason and result through ReplayBook | Ordered progress, one effect per business ID and reviewed unknown outcomes |
| Interrupted matchmaking or settlement | Look up the original room before creating another. Retry frozen partitions with the same settlement ID. Export archives after settlement | One room per party. Verify global ranking, rewarded and unrewarded balances and all partitions |

See [production readiness](production-readiness.md). Single-authority file locking does not provide cross-host arbitration. Reversals recover eligible ledger credits. Handle [multiple refunds](production-readiness.md#multiple-refunds-and-pending-fulfillment) by distinct provider references. Reconcile pending delivery before approval. Use case IDs for pagination, approval and retries. Inexact conversions, unsettled disputes and inventory restoration require separate review.

## 5. Social controls per realm

Enable the Cargo feature `social`. Construct [Social](../../crates/liltwire-app/src/social.rs) with `with_features(SocialFeatures { guilds: false, ..Default::default() })` to disable guilds. Use the same policy on all replicas. Switching policy preserves stored records.

| Disabled switch | Operations stopped |
| --- | --- |
| friends | Requests, acceptance, lists and new direct messages |
| parties | Creation, invitations, joining, rosters, party sends and party matchmaking |
| guilds | Creation, invitations, joining, rosters and guild sends |
| chat | Sending and listing messages. Historical reports and review remain available |

Disabled operations return `Unsupported`. Removing friends, leaving groups, blocking and reporting remain available. When chat is enabled, history uses the original audience and current blocks. Restrict review to authorized staff.

### Chat retention and report archival

Restrict these operations to authorized staff. Select a trusted cutoff and retention policy for each realm. Expiry and evidence archival are separate operations.

1. `prune_messages(before)` removes messages strictly older than the cutoff in Unix seconds. Keep boundary messages, evidence, sequence watermarks and rate limits. Sweep periodically. Respect the reporting window because removed messages cannot receive new reports.
2. Page through `archivable_reports(after, limit)` from zero, with 1–64 entries per page. Only reviewed cases whose messages have left history qualify. Begin each sweep at zero to catch later decisions on lower IDs.
3. Call `archive_report(case, operator, at)`. Evidence, decision and first attribution precede the reporter/message binding. Removal from the live record releases one of 512 slots. Retry interrupted work with the original ID. Investigate conflicts without overwriting evidence.
4. Use `reports` for live entries and `archived_report(case)` for completed copies. Back up active records, evidence and bindings together. Archival retains message content. The host sets evidence retention and disposal policies.

## 6. Verification and handoff

```sh
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
cargo +stable test --locked -p liltwire-app --features adapters,fjall --test rollout_store
cargo +stable test --locked -p liltwire-app --features eventbus,fjall --test framework capacity_
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement partitioned_awards
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test checkout --test commerce --test crash_recovery
```

Check actual test counts. Run ignored external database tests separately as applicable. Partition tests simulate an existing first credit and two reopens, checking deduplication and export. Test multi-host power failure, actual payment callbacks, mobile devices and sustained load independently.

Record environment, candidate and rollback revisions, certificate serials, replica acknowledgements, incident timeline, recovery time, verified loss window and outstanding checks. Retain redacted logs and release evidence. Exclude private keys, credentials, tickets and message bodies.
