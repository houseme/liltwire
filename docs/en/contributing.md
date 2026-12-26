# Contributing to Liltwire

[简体中文](../zh/contributing.md) · [Framework user guide](user-guide.md) · [Implementation guide](README.md) · [Project home](../../README.md) · [System regression](regression.md)

[Developer guide](developer-guide.md) · [Small-instance Spot validation](spot-validation.md)

This guide is for contributors changing framework code, fixing bugs, adding tests or maintaining the generator. It follows a rule reload from reproduction to review. To add gameplay to your own project, start with the [user guide](user-guide.md).

## 1. Prepare a checkout

Clone your fork or the project repository and run the commands at its root. Inspect an existing checkout for unrelated changes before starting. The branch name is an example.

```sh
git status --short --branch
git switch -c houseme/config-reload
rustc +stable --version
cargo +stable metadata --locked --no-deps --format-version 1
cargo +stable test --locked -p liltwire-app --test config
```

The [root manifest](../../Cargo.toml) specifies edition 2024, resolver 3 and Rust 1.100.1. The [toolchain file](../../rust-toolchain.toml) selects stable, rustfmt and Clippy. Have a native build toolchain and CMake available. Network tests need loopback ports. File tests use temporary directories. Routine development does not require an external database.

## 2. Locate the behavior

| Area | Start in | Check |
| --- | --- | --- |
| Networking and encoding | [Frames](../../crates/liltwire/src/frame.rs), [TCP](../../crates/liltwire/src/tcp.rs), [codec](../../crates/liltwire/src/codec.rs) | Length limits, cancellation during partial reads, credit release and legacy compatibility |
| Application and rooms | [World](../../crates/liltwire-app/src/world.rs), [Room](../../crates/liltwire-game/src/lib.rs) | Per-player ordering, admitted versus applied commands and slow subscribers |
| Sessions and routing | [Gateway](../../crates/liltwire-gateway/src/lib.rs), [application integration](../../crates/liltwire-app/src/infrastructure.rs) | Source of identity, route preflight, admission recheck and revocation |
| Discovery and infrastructure | [Providers](../../crates/liltwire-providers/src/lib.rs), [adapters](../../crates/liltwire-adapters/src/lib.rs) | Snapshot revisions, leases, duplicate delivery, disconnects and shutdown |
| Storage and migration | [Checkpoints](../../crates/liltwire-game/src/storage.rs), [database](../../crates/liltwire-storage/src/lib.rs), [room transfer](../../crates/liltwire-cluster/src/transfer.rs) | Owner epoch, tick, retries and recovery after an ambiguous commit |
| Tables and scaffolding | [Workbook](../../crates/liltwire-tables/src/lib.rs), [CLI](../../tools/liltwire-cli/src/main.rs) | Format round trips, duplicate keys, existing file protection and generated builds |
| Logging and diagnostics | [Writer](../../crates/liltwire-logging/src/lib.rs), [initialization](../../crates/liltwire-observability/src/lib.rs) | Overload drops, output without exporters, shutdown order and field privacy |

## 3. Verify that rejected rules leave the current version intact

Suppose a damage change does not appear in a running match. Separate file reading, publication and consumption before changing the code.

1. In the [template](../../tools/liltwire-cli/templates/lib.rs), `run` loads `rules.toml` and polls it with `ConfigCenter::watch`. The sample's `validate` decides which damage values are legal. Change it for gameplay-specific limits.
2. In the [configuration center](../../crates/liltwire-app/src/config.rs), `reload` reads the file and `publish` compares revisions and runs validation. An identical retry returns `Ok(false)`. A stale or conflicting revision fails. Only a validated newer revision is published.
3. `Encounter::tick` resolves attacks using the current rules. A reader holding the previous revision can finish that tick. Pin one revision for the step so all players use the same values.

Run the existing [configuration regression](../../crates/liltwire-app/tests/config.rs) first. Confirm that the filter selects one test. If you find an uncovered failure, write a Rust test with the smallest reproducing input and expected outcome before changing the implementation.

```sh
cargo +stable test --locked -p liltwire-app --test config -- --exact rule_changes_are_atomic_and_tick_readers_keep_their_view
```

Here is a focused scenario for `crates/liltwire-app/tests/config.rs`. A corrected revision can reuse the number rejected during validation. An earlier pinned view stays unchanged. This snippet reuses that file's `Rules`, `valid` and imports.

```rust
#[test]
fn corrected_revision_can_follow_a_validation_error() -> io::Result<()> {
    let rules = |revision, damage| Revision { revision, values: Rules { damage } };
    let mut center = ConfigCenter::new(rules(1, 5), valid)?;
    let reader = center.subscribe();
    let pinned = reader.current();
    assert!(center.publish(rules(2, 0)).is_err());
    assert_eq!(reader.current().revision, 1);
    assert!(center.publish(rules(2, 3))?);
    assert_eq!(reader.current().values.damage, 3);
    assert_eq!(pinned.values.damage, 5);
    Ok(())
}
```

## 4. Choose the checks for your patch

Use Rust and Cargo for unit, integration and end-to-end tests. Keep private checks in module-level `#[cfg(test)]` blocks and public behavior in the crate's `tests/` directory. Isolate tests with ephemeral ports, temporary directories, channels or controllable clocks. Select the relevant checks below.

```sh
cargo +stable test --locked -p liltwire --no-default-features --features tcp --test tcp
cargo +stable test --locked -p liltwire-game --test room --test storage
cargo +stable test --locked -p liltwire-gateway --test routing --test handoff
cargo +stable test --locked -p liltwire-app --features adapters --test adapters
cargo +stable test --locked -p liltwire-storage --features fjall
cargo +stable test --locked -p liltwire-cli
```

For generator changes, build the output as well as testing the CLI. If `../review-game` already exists, choose a fresh directory and adjust all paths consistently.

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir ../review-game
cargo +stable run --locked -p liltwire-cli -- module inventory --dir ../review-game
cargo +stable run --locked -p liltwire-cli -- route inventory.list_items --id 100 --dir ../review-game
cargo +stable test --manifest-path ../review-game/Cargo.toml
```

Declare versions and shared features in the root manifest and inherit them with `workspace = true`. Check the default build, the individual feature and the full feature set. Update and review `Cargo.lock` only when dependency changes require it. To change the diagnostics schema, edit [runtime.proto](../../crates/liltwire-observability/proto/runtime.proto) and keep existing field numbers. The [build script](../../crates/liltwire-observability/build.rs) generates the types.

### Check compatibility after dependency upgrades

Use the first line only for a planned upgrade with `cargo-edit` installed. It refreshes the lockfile, then compatible requirements, then potentially breaking requirements. For routine validation start with the locked checks. The full SDK suite requires Node.js and the TypeScript compiler.

```sh
cargo update --verbose && cargo upgrade --verbose && cargo upgrade --verbose --incompatible
git diff -- Cargo.toml Cargo.lock '*/Cargo.toml'
cargo tree --locked --workspace --all-features --duplicates
cargo check --locked --workspace --all-targets --all-features
cargo test --locked -p liltwire --no-default-features --features codec --test codec
cargo test --locked -p liltwire-tables --features formats --test formats
cargo test --locked -p liltwire-providers --features payment-apple --test payment_channels
cargo test --locked -p liltwire-storage --features fjall
cargo test --locked -p liltwire-protocol --test generate -- --include-ignored
cargo test --locked -p liltwire-cli
```

Compare direct requirements with resolved versions. Use `cargo tree --locked --workspace --all-features -i package@version` to identify downstream users of older versions. Other packages may still require them. When updating the Rust parser, check both protocol extraction and CLI route conflicts, then build the standalone game above. For compression upgrades retain the [historical LWC1 frame](../../crates/liltwire/tests/codec.rs) and test both directions across versions. A round trip with the current writer and reader alone cannot cover rolling upgrades.

## 5. Prepare a change for review

```sh
cargo +stable fmt --all --check
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable test --locked --workspace --all-features
RUSTDOCFLAGS="-D warnings -D missing_docs" cargo +stable doc --locked --workspace --all-features --no-deps
git diff --check
git status --short
```

The rustdoc command uses POSIX shell environment syntax. `--all-features` still skips `#[ignore]` tests. Follow the [storage](../../crates/liltwire-storage/README.md), [adapter](../../crates/liltwire-adapters/README.md) and [provider](../../crates/liltwire-providers/README.md) guides to provision disposable databases. Some SQL outbox tests need an empty database. Never use a production connection.

- Write comments and Rustdoc in English. Explain preconditions, results, ownership, cancellation and failure behavior. Update `README.md`, `README.zh-CN.md` and affected guides in both languages.
- Group implementation, regression tests and documentation by feature. Use `git add -p` for tracked changes and explicit paths for new files. Review `git diff --cached` and `git diff --cached --check`. Exclude credentials, logs and temporary databases.
- In the PR, describe reproduction, behavior before and after the change, compatibility impact, commands run and skipped tests. For performance claims, report comparable inputs, build mode, sample count and variability. Distinguish local simulations, real external services and CI results.
