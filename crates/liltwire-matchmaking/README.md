# liltwire-matchmaking

[中文](README.zh-CN.md) · [Tests](tests/matchmaking.rs)

Use one single-writer `Matchmaker` per authenticated (region, realm) scope. Forward a verified party as `MatchRequest { mode, members }`, with nonzero mode and one (player tuple, preferred position) pair per member. Never accept player ownership or rating from the client.

```toml
revision = 1
positions = [1, 2, 2, 3]
tiers = [0, 1200, 1500, 1800]
initial_gap = 50
expand_per_second = 10
relax_seconds = 20
expire_seconds = 60
```

Load with `RatingPolicy::parse` and install newer revisions with `publish`. The number of seats stays fixed. Tiers are inclusive lower bounds for displaying rank. The party score is the floor of the arithmetic mean of authoritative entry ratings. The oldest ticket in a mode anchors a greedy pass through parties in arrival order. The gap grows linearly until relaxation drops position and rating limits. Expiry remains fixed at enqueue. A large party may wait for a compatible group. Set relaxation below expiry and tune using queue age and rating spread.

1. Enqueue all members into Lobby or roll back the partial admission. Cancellation removes the whole party.
2. Poll with a unique room ID from the host. Incomplete groups keep waiting. Full rooms return WouldBlock without consuming the tickets. Lobby::match_selected validates the entire group and reserves capacity before consuming the original tickets. The local ID remains private.
3. Retain the returned MatchResult, call assign on a cluster Client and validate the owner before starting. Inspect the same global ID on uncertain outcomes. Release the directory room before closing the match. Queue state is local and does not survive restart. The host must route a player to a single owner.
4. Submit verified outcomes with RatingStore::record in increasing per-player result order. Elo uses K = 32 and expected = 1 / (1 + 10 ^ ((opponent − player) / 400)). Round the signed delta to the nearest point. CAS conflicts retry up to eight attempts. The latest result number is idempotent, older results fail. Never change the outcome when retrying. Coordinate multi-player settlement in the host.

Default MemoryRatings is transient. With fjall, postgres, mysql or redis, pass a shared Database handle. Values under rating:{region}:{realm}:{user} use Postcard. Storage access occurs during enqueue or settlement, outside the synchronous game tick.

```sh
cargo +stable test --locked -p liltwire-matchmaking --features fjall
```

Removing a selected prefix costs only the number of parties seated. Sparse selections across modes or roles compact the remaining queue in order and may still scan the whole queue. The role index is built on creation and policy publication. It supports repeated roles and up to 128 seats.

## Local example

[Place a party and a solo player](examples/party.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-matchmaking --example party
```

## Recoverable queue

[DurableQueue](src/durable.rs) pins party membership, ratings, expiry and match intents in a shared Store. Use trusted Unix seconds, monotonically increasing ticket IDs and uniquely reserved room numbers. All replicas must use the same policy and capacities. Upgrade policy only after draining. Waiting capacity plus all room seats is capped at 32,768.

Retry `poll` with the original room number. On restart enumerate `intents` and call `place` to inspect before allocation. Serialize placement and release, recover expired owners and only `close` after authoritative release. See the [Fjall reopen test](tests/matchmaking.rs).
