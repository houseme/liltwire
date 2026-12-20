# liltwire-trust

Run `cargo test -p liltwire-trust`. See [the scenario](tests/trust.rs) and [中文](README.zh-CN.md).

Construct observations from authoritative positions, server input counters and the server's visibility set for an exact tick. Exclude valid teleports and lag compensation before sampling. The built-in displacement test compares squared distance to the squared step limit (60 points), excess inputs per host-defined window add 40, and invisible interactions add 100. These weights are examples. Tune the threshold against labeled replays for each game and increment the rules revision when changing any check. Implement Check for custom constant-time rules.

Use one Budget per room tick (4096 calls maximum). Skipped means unknown. Monitor skipped counts. Evidence holds at most sixteen rule codes. Enqueue events for RiskStore outside simulation, preserving IDs across retries. The host maintains a bounded delivery queue, archives evidence and manages retention. Review the original authoritative replay and rules revision before escalating to moderation. Disputed events do not by themselves change admission.

## Local example

[Record a bounded observation](examples/review_input.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-trust --example review_input
```
