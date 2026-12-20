# liltwire-analytics

[中文](README.zh-CN.md) · [Scenario](tests/analytics.rs)

Create channel(capacity, secret) with a dedicated 32-byte server secret. Collect trusted numeric fields only. For level_enter send level. For level_exit send level and duration_ms. Schema 2 adds the optional completed flag (0 or 1). Unsupported versions, extra fields and repeated keys are rejected. Keep credentials, chat, location and user supplies out of the pipeline. IDs become scoped keyed BLAKE3 aliases before enqueue. Rotation changes cohorts. Restrict access to aliases and apply a retention policy.

Run Worker::run on a separate thread with JsonLines or an Exporter. Drop every producer and join the thread to drain. Output has one record per line, stable field order, alias byte arrays, UTC seconds and nullable optional fields. Consumers should tolerate additive fields. Export is best effort. Monitor rejected inputs separately. Estimate the upper loss fraction as (dropped + failed_export) / (accepted + dropped) after draining, excluding process crashes. Limit input windows when calling aggregate. For each level compare entered_then_exited with distinct entrants and total_ms with exits. The function groups by player and session even when events arrive out of order.

For cohort retention, `retention(&events, 0..86400, 86400..172800)` yields distinct day-one entrants and how many entered again the next UTC day. Use real epoch offsets and one key version.

## Local example

[Drain sanitized JSON Lines](examples/export_session.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-analytics --example export_session
cargo +stable run --locked --release -p liltwire-analytics --example ingest_load -- 4 50000 1024
```
