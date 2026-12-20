# liltwire-economy

[中文](README.zh-CN.md)

Create one `Bank::memory()` for tests or `Bank::database(db)` with the fjall, postgres, mysql or redis feature. Share the pool. Only a trusted host can issue requests. The player tuple is (region, realm, character). Obtain it from the authorized profile. Use Economy for credit, debit, transfer, balance and reconcile, or Bank::apply for items and unique entitlements. Use positive asset IDs and quantities. Bind a globally unique visible ASCII business key (1–128 bytes) and reason code (1–64) to each operation. Never log balances, journal data or credentials.

## Recovery contract

Use a dedicated, non-evicting namespace with linearizable reads, durable CAS and the default payload limit. One namespace serializes all operations, including transfers. No transfers across independent banks. The server allocates consecutive u64 IDs in econ:head:v1. CAS reserves a complete plan before any balance changes. Every econ:acct key remembers the last operation and leg. Helpers finish a pending plan before reading balances. A recipient overflow posts a compensating credit to the source. An I/O timeout always resumes the recorded plan instead. Each immutable econ:log row holds its reason, timestamp, parties, before and after values. The econ:req index maps the request digest to that row. Compare repeated parameters exactly. Replayed successes return their original receipt, even after later spending. A different request with the same key returns AlreadyExists. PermissionDenied indicates insufficient funds. InvalidInput includes overflow. WouldBlock requires a bounded retry.

Call recover on startup, inspect order(id) for a terminal state or retry ambiguous requests with identical parameters. An unavailable store may stall the namespace. Never reset a stuck head or selectively delete keys. Plan capacity for one journal row and index per operation, including declines. This serial reference implementation favors recovery over throughput. Use separate namespaces for independent economies and archive consistent full snapshots before migration.

Run flush_one until false against the same dedicated persistent OutboxStore. The journal doubles as a durable intent log, and econ:cursor advances after queue acceptance. Consumers decode postcard Fulfillment and deduplicate the stable event UUID with their business effect. Delivery is at least once. The KV backend has no shared SQL transaction with the queue.

Run `cargo +stable test -p liltwire-economy --features fjall`. The ignored PostgreSQL test requires a disposable LILTWIRE_TEST_POSTGRES.

## Native SQL transactions

For one economic authority per database schema, use `SqlBank::postgres(pool)` or `SqlBank::mysql(pool)` with a bounded SQLx primary pool and query deadlines. Run ensure_schema at migration time, then use the Economy API. A sequence row lock serializes writes. The accounts, journal, request index, sequence and SqlOutbox insert share one transaction. Use SqlOutbox on that same pool to dispatch events. Never mix this schema with the KV ledger for the same accounts. After ambiguous commit errors replay the original request. Each ignored SQL test requires a fresh, empty, isolated database.

```sh
cargo +stable test --locked -p liltwire-economy --features postgres --test sql -- --ignored --exact postgres
cargo +stable test --locked -p liltwire-economy --features mysql --test sql -- --ignored --exact mysql
```

Share one Bank per namespace and clone the handle. Clones queue local writes asynchronously to avoid redundant races on the journal head. Independent handles and processes still coordinate through storage CAS. Slow storage can delay queued requests, so bound host concurrency and apply an end-to-end deadline. Reconcile cancellations with the original request ID. SqlBank continues to use native transactions.

## Local example

[Replay a transfer](examples/trade.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-economy --example trade
```
