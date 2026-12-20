# liltwire-progression

[中文](README.zh-CN.md) · [Contract test](tests/progression.rs)

Pin a validated Rules snapshot for each production revision. Switch consumers at tick boundaries. Keep older snapshots available for delayed events. Use unique IDs per task and retain the same definition throughout a live window. Use a new task ID when changing metrics or period types. Reinterpreting a recorded window under different rules fails.

Progression implements Subscriber for game.activity v1. The trusted producer sets the occurrence time, scoped player, rule revision, positive contribution and stable event UUID. Daily and weekly periods start at 00:00 UTC and weeks start Monday. Seasons use half-open intervals. Lifetime tasks are achievements.

One conditional write per player, task and window atomically remembers contributions and progress. At most 65,536 unique IDs are needed before saturation, then the target itself prevents further increments. Replay the original envelope to repair partial fan-out. Reached tasks stay claimable until claim_reward confirms the operation. Retry the identical key with bounded operator-configured backoff and escalate unresolved claims. Keep receipts and closed windows until replay is no longer possible.

## Local example

[Advance a daily goal](examples/daily_goal.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-progression --example daily_goal
```
