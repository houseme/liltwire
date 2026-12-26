# Liltwire system regression quick guide

[中文](../zh/regression.md) · [Codex skill](../../.agents/skills/liltwire-regression/SKILL.md) · [Five simulation tracks](simulation.md) · [Release and recovery](operations.md)

Run commands in the framework root with stable Rust, the committed Cargo.lock and permission to bind loopback ports. The initial TLS build needs a native toolchain. No production account or merchant credentials are required.

## 1. Start here

```sh
git status --short --branch
git rev-parse HEAD
rustc +stable -V
cargo +stable simulate local 10 10
```

The two arguments are player count and duration in seconds. A local World starts on a temporary port. Each player disconnects once halfway through. Require exit code zero and a final line with `players=10`, `resumed=10`, positive `replies`, `failures=0` and latency percentiles. A ready line alone only confirms startup.

Run `cargo +stable regression` next for all workspace features and doctests. Other targets continue after a failure and the final exit status still reports failure. Both aliases live in [.cargo/config.toml](../../.cargo/config.toml). No separate CLI install is needed. Return to the framework root if Cargo cannot see them from a generated game.

## 2. Select coverage by change

| Change | Verification | Acceptance |
| --- | --- | --- |
| Feature | Add success and failure cases, run affected suites, then the regular checks below | New tests actually execute. Opt-in features preserve default behavior |
| Refactor | Compare the same inputs before and after. Check old formats, cancellation, retries, concurrency and restart before the regular checks | Preserve behavior and protocol compatibility. Follow [load guidance](user-guide.md) for comparable measurements |
| Release candidate | Run regular checks, S1–S5, isolated features, protocol and rules, rollback checks, SDKs, database takeover, generated game and candidate CI | Trace proof and rollback to the intended revision. Record relevant untested paths as pending |

### Regular checks

```sh
cargo +stable fmt --all --check
cargo +stable test --locked --workspace
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable regression
cargo +stable simulate local 10 10
RUSTDOCFLAGS="-D warnings -D missing_docs" cargo +stable doc --locked --workspace --all-features --no-deps
git diff --check
git diff --cached --check
```

Check every exit code. In Bash batches use `set -euo pipefail` so tee cannot hide a failure. Default and all-feature tests overlap. Report them separately. Workspace feature unification can hide missing dependencies. Check affected minimal configurations as described in [Contributing](contributing.md).

### Five focused tracks

```sh
# S1
cargo +stable test --locked -p liltwire-cluster independent_floor
cargo +stable test --locked -p liltwire-app --features fjall --test crash_recovery

# S2
cargo +stable test --locked -p liltwire-providers --all-features --test payment_channels --test payment_replay
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test checkout --test commerce

# S3
cargo +stable test --locked -p liltwire-game --test net_sim --test netcode
cargo +stable test --locked -p liltwire-app --test session_transport

# S4
cargo +stable test --locked -p liltwire-adapters --features kubernetes --test outbox
cargo +stable test --locked -p liltwire-app --features eventbus,fjall --test framework capacity_

# S5
cargo +stable simulate local 10 300
```

| Track | Required observations | Additional environment |
| --- | --- | --- |
| S1 Arbitration and recovery | Old writers fail, stale snapshots cannot reopen and staged values stay hidden | Commands above cover files and Fjall. Use a fresh isolated PostgreSQL primary for [two-process takeover](simulation.md). Verify term, message cursor and stale write rejection |
| S2 Payments | One credit per repeated callback, exclusive hold or delivery, bounded cumulative refunds | Use separate empty SQL databases. Verify live providers using the [acceptance checklist](production-readiness.md) |
| S3 Mobile | Replicas converge, expired tickets fail and sequence numbers survive reconnect | Separate browser, simulator and physical device results. The virtual 72-hour test only checks protocol timing |
| S4 Notifications | Deduplicate effects after 429, 5xx and lost replies. Reuse alert UUIDs | The kubernetes feature provides the HTTP client. No cluster is needed for loopback. Verify external delivery separately |
| S5 Load | All ten clients recover during a real 300-second run with valid identities and sequences | Record QPS, P50, P95, P99 and P99.9. Schedule [two-host testing](simulation.md) separately |

### Gateway, rollout, seasons and social features

```sh
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway --test tls
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
cargo +stable test --locked -p liltwire-app --features adapters,fjall --test rollout_store
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
```

When zero tests match, check the package, features, test target and filter. A single empty target can coexist with other matching targets. Never indiscriminately run ignored tests across the workspace. External tests write data. Follow [storage setup](../../crates/liltwire-storage/README.md) and provide disposable instances. Keep production connection strings out of the test environment.

## 3. Release verification and automatic triggers

Prepare Node.js, tsc, Chrome and cached dependencies for offline Rust SDK compilation. These examples use repository fixtures. For your own game substitute the actual released declarations, candidate source, rules and rollback manifest.

```bash
set -euo pipefail
out=$(mktemp -d)
cargo +stable run --locked -p liltwire-cli -- protocol check \
  crates/liltwire-protocol/tests/fixtures/business_v1.rs crates/liltwire-app/src/business.rs
cargo +stable run --locked -p liltwire-cli -- protocol release \
  crates/liltwire-protocol/tests/fixtures/encounter_v1.rs tools/liltwire-cli/templates/lib.rs \
  tools/liltwire-cli/templates/rules.toml tools/liltwire-cli/tests/fixtures/encounter-release.toml \
  > "$out/release-proof.toml"
test -s "$out/release-proof.toml"
cat "$out/release-proof.toml"
cargo +stable test --locked -p liltwire-protocol --test generate -- --include-ignored
cargo +stable test --locked -p liltwire-app --test browser -- --include-ignored --test-threads=1
```

Verify source and configuration digests, protocol version, required routes and rollback revision. Follow the [final CI step](../../.github/workflows/ci.yml) to generate a standalone game in a fresh directory and check default, Tellus, storage and optional features. A proof file covers its own check only. Review subsequent jobs too.

The [workflow](../../.github/workflows/ci.yml) runs on pull requests, pushes to main, pushes of tags beginning with v and manual dispatch. Local commits do not trigger GitHub Actions. For a manual run select Actions → Rust CI → Run workflow and choose the target branch. The remote revision must contain the updated workflow. This workflow verifies candidates without publishing them.

```sh
sha=$(git rev-parse HEAD)
gh run list --workflow ci.yml --commit "$sha" --json databaseId,event,status,conclusion,url
```

Use the returned ID with `gh run view RUN_ID`. For failures run `gh run view RUN_ID --log-failed`. Match the event, commit and conclusion. A PR may test a merge commit, so also check the PR's linked run. Missing, queued, cancelled and skipped runs are unverified. The summary separates all-feature counts from the short load result. Release artifacts use `release-proof-<SHA>-<attempt>`.

## 4. Invoke the skill and record results

Use one of these prompts in the Liltwire checkout. If the current session has not discovered the skill, open a fresh project session or explicitly reference [SKILL.md](../../.agents/skills/liltwire-regression/SKILL.md).

- `$liltwire-regression Select focused tests for this feature, run the regular checks and report failures.`
- `$liltwire-regression Verify compatibility, restart recovery and concurrent retries for this refactor.`
- `$liltwire-regression Review S1–S5, proof and CI for this candidate and list release blockers.`

Report the SHA, working tree state, toolchain, commands and features, counts, reconnect metrics, omissions and reproduction steps. Preserve the first redacted failure. Rerun the failing case, affected suites and baseline after fixes. Obtain separate authorization for external transactions, real notifications, cloud resources and publishing.
