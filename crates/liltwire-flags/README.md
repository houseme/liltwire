# liltwire-flags

[中文](README.zh-CN.md) · [Tests](tests/flags.rs)

Use a trusted complete TOML snapshot. Flags accept boolean, integer and string values. Experiments contain 1 to 32 distinct variants with weights totalling 10,000.

```toml
revision = 7
[values.flags]
ranked = true
[values.experiments.queue]
enabled = true
salt_version = 1
variants = ["control", "trial"]
weights = [9900, 100]
```

Run Refresh::poll with Source::File or Source::https (http feature) on a host-owned task. The 256 KiB limit and three-second deadline cover source reads. Failed refreshes keep the last snapshot. Backoff intervals are 1, 2, 4, 8 and then 60 seconds. Observe failures and last_revision via stats. Replace files atomically. Restore the latest revision from a trusted source before serving after a restart.

The publish callback can hand the entire revision to ConfigCenter with FlagSet::validate. Standalone FlagService::publish requires an audit callback. Capture operator and UTC time there and persist the revision change before accepting it. Exact retries do nothing. To roll back, publish prior values under a higher revision. Pin one snapshot for each tick. Use Catalog separately for large tables.

Use a secret 32-byte server key shared across nodes. Bucket by keyed BLAKE3 over little-endian region, realm, user and salt_version followed by experiment key bytes. Map the first little-endian u64 modulo 10,000 into cumulative weights. Keep the key stable within a salt version. Never send raw snapshots or keys to clients.

```sh
cargo +stable test --locked -p liltwire-flags --all-features
```

## Local example

[Pin rules across a rollout](examples/rollout.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-flags --example rollout
```
