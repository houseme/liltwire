# liltwire-ops

[中文](README.zh-CN.md) · [Loopback test](tests/ops.rs)

Bind a loopback TcpListener. Pass serve a verifier for a single Authorization header and a ControlPlane with a dedicated host-provided random 32-byte confirmation key. Use a protected operator proxy. POST /ops takes a JSON Command, 32 KiB maximum. The server bounds concurrent connections at 64 and each connection at five seconds. Roles come only from the verifier.

| Minimum role | Actions | Effect |
| --- | --- | --- |
| Support | Inspect, Mail | Read revision and level, send approved template |
| Operations | SetLevel, Reward | Absolute CAS at expected revision, credit up to 64 distinct players |
| Admin | Ban, Lift, Kick, Move, Drain | Restrict account, remove restriction, close exact session, migrate or retire room at exact epoch |

Set dry_run to true for a target count and confirmation valid for 60 seconds. All actions except Inspect and Mail require the matching confirmation. Resubmit the identical action and global positive request_id as the same operator with dry_run false. Inspect reads a restricted view. All writes append intent before effects, with operator, action, target IDs, digest and UTC time. AuditSink provides intent, first_failure and completion by request ID. The underlying store must isolate write access and retention.

An interrupted request may leave an intent without completion. Keep original parameters securely at the operator client. Reconcile, then retry the same command, renewing its preview if necessary. Batch rewards can partially complete. Each credit has a deterministic key. Level assignments reconcile the desired value at the next revision. Later edits require manual review. HostActions must persist request deduplication for template mail, gateway kick, room operations and revocation after Ban. A callback failure can leave the ban committed. Never treat errors as rollbacks. Reverse errors via a new audited restriction lift, level correction or compensating ledger transaction after review.

Run `cargo test -p liltwire-ops --features fjall --test restart` for [recovery after mail delivery without a confirmation](tests/restart.rs).

## Local example

[Preview and confirm an audited grant](examples/preview_reward.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-ops --example preview_reward
```
