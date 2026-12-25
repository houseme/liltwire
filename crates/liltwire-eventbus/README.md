# liltwire-eventbus

[中文](README.zh-CN.md)

Use names like `game.score`, a stable producer and a consecutive sequence starting at 1 for each producer/topic. EventEnvelope stores a UUID, Unix seconds, schema version and postcard payload. The whole envelope must fit 16 KiB. Pass references for larger records. Never include credentials or whole profiles. Reuse identical bytes and UUID for retries.

## Delivery

1. Record the event with its business mutation. For SQL, pass EventEnvelope::outbox_event to SqlOutbox::append_postgres_tx or append_mysql_tx inside the caller transaction. For KV, persist the pending intent in the same CAS, then scan and retry until durable publication succeeds.
2. Use one dedicated OutboxBus queue and one serial worker per subscription, with independent persistent queue namespaces. Fan out to each subscription from the journal. Retry incomplete fan-out with original IDs. A successful publication means queued only. Ingress::bounded is optional volatile tick buffering. try_send returns rejected events and increments rejected(). Size it for peak rate times tolerated worker stall. Monitor pending, oldest_lag, rejected and dead.
3. Subscription::dispatch stores a high watermark per subscription/topic/producer in the profile Store. Duplicates are acknowledged. Gaps retry. No global order. Crashes or expired leases can repeat a handler before its cursor advances. Atomically deduplicate the effect at the sink by producer and sequence. Use a shared persistent Store for restart recovery.
4. OutboxBus::run times out slow handlers independently. Invalid envelopes and exhausted retries go to dead letters. Stop the affected producer, fix schema or missing sequences, then replay by UUID in sequence through an authenticated operator. Never skip a gap.
5. cluster_bus uses a dedicated room mailbox with separate transport sequencing. Validate peer binding on receive, then commit the effect and acknowledge. An admission acknowledgement is volatile. Retain durable sender intent until application confirmation, resolve a fresh owner on failover and resend unconfirmed events. Bad heads require operator reconciliation.

Run `cargo +stable test -p liltwire-eventbus` with local loopback access.

## Local example

[Dispatch one score exactly once in this process](examples/consume_score.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-eventbus --example consume_score
```

## Gaps and dead letters

Use `Subscription::next_sequence(producer)` to inspect the next required sequence. Restore missing events from the source journal before [audited replay](../liltwire-app/src/repair.rs). Keep business effects idempotent.
