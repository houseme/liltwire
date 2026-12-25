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

## Partitioned seasons

[League](src/league.rs) fixes the rules, shard count, capacity and late-result grace window. Route by character number modulo up to 256 partitions of at most 16,384 players each. The server checks both achievement and arrival times. Capacity rejects new players explicitly.

`top` merges ordered prefixes up to 1024 entries. Live reads span multiple snapshots. After grace, freeze all partitions and retry awards with the original global settlement ID. Export each complete settled partition with `archive`. See the [tests](tests/leaderboard.rs).

## Read-only migration of settled seasons

Call `league.export_archive(&target, 8).await?` with a trusted Store after settlement. Choose a positive multiple of the original partition count up to 256. One source partition at a time is split by character ID while preserving scores, revisions and ordering. This leaves live routing and ledger balances unchanged.

Reopen via `LeagueArchive::open(&target, season_id, 8).await?`. Verify `season()`, `settlement()`, `len()` and each `partition(n).await?`. Content-addressed parts precede an immutable index. Retry interrupted exports with identical parameters. Conflicting indexes for the same season and count are rejected. Reads reject missing or damaged parts. Unpublished parts may consume space. Check references from all indexes before cleanup and retain the source until the destination passes verification.
