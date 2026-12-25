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

[League](src/league.rs) fixes the rules, per-shard capacity and late-result grace window. Shard count can grow before settlement. Route by character number modulo up to 256 partitions of at most 16,384 players each. The server checks both achievement and arrival times. Capacity rejects new players explicitly.

`top` merges ordered prefixes up to 1024 entries. Live reads span multiple snapshots. After grace, freeze all partitions and retry awards with the original global settlement ID. Export each complete settled partition with `archive`. See the [tests](tests/leaderboard.rs).

## Expanding an open season

Upgrade all readers and writers first. Existing manifests remain readable. Older binaries cannot read the new layout after expansion starts. Retain unacknowledged results. Use a larger integer multiple of the current count up to 256. Capacity per partition stays fixed. Skewed character numbers may still concentrate on one shard.

1. Read `League::partitions(&store, season_id).await?` for the current count and optional target. A two-shard season starts at `(2, None)`.
2. Call `let next = league.expand(4).await?;`. The manifest records `(2, Some(4))`. Each original shard freezes before copying into separate keys by the new modulus. Ranking order and player revisions survive. Reads use the old standings. Writes and settlement temporarily return `WouldBlock`. Replay with trusted original arrival times in revision order before settlement.
3. Publication switches to `(4, None)`. Use the returned handle. Other replicas must refresh their handles after `AlreadyExists`. Expansion issues no awards. Retain frozen source records to fence delayed writes.
4. After interruption or a lost reply, query the layout. For a pending target reopen the source and retry the same target. Otherwise open the published count. Investigate conflicting destination content before any repair. Missing published shards fail closed.

[Durability tests](../liltwire-app/tests/settlement.rs) cover destination conflicts, reopening, concurrent retries and settlement races. Write pause duration depends on the workload and storage.

## Read-only migration of settled seasons

Call `league.export_archive(&target, 8).await?` with a trusted Store after settlement. Choose a positive multiple of the original partition count up to 256. One source partition at a time is split by character ID while preserving scores, revisions and ordering. This leaves live routing and ledger balances unchanged.

Reopen via `LeagueArchive::open(&target, season_id, 8).await?`. Verify `season()`, `settlement()`, `len()` and each `partition(n).await?`. Content-addressed parts precede an immutable index. Retry interrupted exports with identical parameters. Conflicting indexes for the same season and count are rejected. Reads reject missing or damaged parts. Unpublished parts may consume space. Check references from all indexes before cleanup and retain the source until the destination passes verification.
