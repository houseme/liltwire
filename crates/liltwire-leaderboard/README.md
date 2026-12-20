# liltwire-leaderboard

[中文](README.zh-CN.md) · [Contract test](tests/leaderboard.rs)

Use Leaderboard::new with a shared profile Store. Allocate a distinct season ID per partition. Publish a validated Season from a versioned config snapshot, then submit authoritative results with consecutive player revisions. On conflict, reload the player's latest value and recompute. The acceptance window uses the trusted achievement time. Drain late results before calling settle after the deadline.

One ordered array per season (at most 16,384 players) keeps ranking, rules and freeze atomic under CAS. Order is descending score, ascending achievement timestamp, then scoped player key. Reads decode one bounded season in O(n), page slicing costs O(limit) up to 100 and rank lookup and writes cost O(n). Shard independent competitions rather than exceeding the cap.

Open → Settling → Settled. Once frozen, the ranked array is the permanent settlement snapshot. Publish the next season under a new ID. The settlement ID is locked before any external effect. Retry partial failures with identical IDs so the economy replays existing receipts. Retain receipts through the entire recovery window.

## Local example

[Freeze and settle a season](examples/close_season.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-leaderboard --example close_season
```
