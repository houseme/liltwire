# liltwire-cli

[简体中文](README.zh-CN.md) · [Liltwire workspace](../../README.md)

The `liltwire` executable creates an editable Cargo game, adds typed commands, regenerates missing local credentials and converts trusted spreadsheets into runtime assets. The resulting game runs through Cargo or its own binaries. Players do not need the CLI.

## Build and install

Use the repository's stable Rust toolchain. Start in the Liltwire workspace root. The first two commands run from source. Install the binary if you want to use the shorter `liltwire` commands below.

```sh
cargo run --locked -p liltwire-cli -- --help
cargo run --locked -p liltwire-cli -- --version
cargo install --locked --path tools/liltwire-cli
```

Keep the checkout accessible. By default `init` locates [liltwire-app](../../crates/liltwire-app/README.md) relative to the CLI's build-time source directory. After moving the checkout, pass `--framework /path/to/liltwire/crates/liltwire-app`. The path must be valid UTF-8 and name that crate's directory.

## Generate and play

Preview the files before creating a game. Choose a new or empty directory. The default mode is `all`.

```sh
liltwire init all --dir ../my-game --dry-run
liltwire init all --dir ../my-game
cd ../my-game
cargo test
cargo run --bin monolith
```

Keep the server running. In another terminal in the game directory, check for HTTP 204 and run the two clients sequentially. A fresh match with default rules should print health changes from 100 to 99 and then to 98.

```sh
curl -i http://127.0.0.1:17001/readyz
cargo run --bin play -- 1
cargo run --bin play -- 2
```

| Mode | Generated servers | How to start | Container layout |
| --- | --- | --- | --- |
| `monolith` | `monolith` | `cargo run --bin monolith` | Single process |
| `split` | `world`, `gateway` | First `cargo run --bin world`, then `cargo run --bin gateway` in a separate terminal | Two processes sharing loopback |
| `all` | All three | Choose either layout and stop it before switching | Split |

The monolith and gateway both listen on `127.0.0.1:17000`. In split mode the World listens on port `18000`. The admin ports are `17001` and `18001` respectively for the client-facing process and the standalone World. Ctrl+C stops each server. Restarting the simulation resets the match.

### Generated files

| Files | Purpose |
| --- | --- |
| `Cargo.toml` | Separate workspace with a local framework path and shared third-party versions copied from the [root manifest](../../Cargo.toml) at generation time |
| `README.md`, `README.zh-CN.md` | English and Chinese launch instructions filtered to the selected layout |
| `game.toml`, `rules.toml` | Startup addresses and capacity, plus versioned gameplay rules checked once a second |
| `src/lib.rs`, `src/bin/` | Encounter simulation, typed routes, Rust tests, selected servers and the `play` client |
| `config/players.key`, `.gitignore` | Two random 32-byte development credentials and the corresponding Git exclusion |
| `Dockerfile`, `.dockerignore`, `compose.yaml`, `kubernetes.yaml`, `DEPLOY.md` | Local image build, single-replica deployment and verification instructions |

`init` validates the framework and renders the file plan even on a dry run. It uses exclusive creation when writing files. If an I/O error interrupts generation, inspect the partial directory before retrying with a fresh destination.

### Restore local identities

After cloning the generated project, run `liltwire dev-keys --dir .` in its root. It requires `game.toml` and the exact `/config/players.key` ignore rule. It rejects a symlinked `config` directory and never overwrites an existing key file. On Unix the CLI requests mode `0600`. Restart the simulation and use the same local keys for its clients. Replace the demo verifier and protect the transport before exposing a service.

## Add a typed command

Run from a generated project. Review the dry run and check version control before applying changes.

```sh
liltwire module inventory --dir . --dry-run
liltwire module inventory --dir .
liltwire route inventory.list_items --id 100 --dir . --dry-run
liltwire route inventory.list_items --id 100 --dir .
cargo test
```

1. `module` creates `src/inventory.rs` without mounting an empty module. The first route adds the declaration and mount to `src/lib.rs`.
2. Edit `src/inventory/list_items.rs` to replace the example request, handler, response and Rust test. Derive identity from the authenticated context. Additional routes update the module registration and preserve earlier handlers.
3. Use lowercase snake_case names of at most 48 ASCII characters, starting with a letter. Avoid trailing or repeated underscores, Rust keywords and reserved module names. IDs are unique, nonzero `u16` values. Combat uses 1 and 2.

The [scaffolder](src/scaffold.rs) parses Rust files under `src`, rejects symlinks there when generating routes and checks literal route names and IDs. Computed constants and macro expansions still require validation when the World is built. Preserve the Combat mount, the module's first-line marker and `// liltwire:routes`. If an anchor becomes ambiguous, restore it before retrying. The CLI locks the manifest while editing and publishes each file by rename. Inspect changes after an interrupted multi-file edit.

## Compile and query game tables

Use a fresh staging directory for these examples. Save the following UTF-8 text as `items.csv`.

```csv
id,name,health
001,Potion,50
002,Elixir,100
```

```sh
liltwire table pack items.csv items.bin --compression auto
liltwire table inspect items.bin
liltwire table get items.bin items id 001 name
liltwire table export items.bin selected.csv --sheet items
liltwire table export items.bin review.xlsx
```

- `pack` reads CSV, XLS, XLSX, XLSM, XLSB or ODS. It prints sheet count, encoded size and a BLAKE3 fingerprint. Compression is `auto` by default, with explicit `none` and `lzma2` alternatives.
- `inspect` lists sheet names, row counts and column names. `get` builds a unique index on the supplied key column. CSV preserves `001` as text. The example returns `Potion`. Blank or duplicate keys fail index construction.
- `export` writes all sheets to XLSX. CSV requires `--sheet NAME` for a multi-sheet workbook. Use new output paths. Existing files are preserved. The [table crate](../../crates/liltwire-tables/README.md) documents size limits and format conversions.

## Diagnostics and deployment

Generated servers print INFO logs without remote exporters. Set `LILTWIRE_LOG_DIR` to enable file rotation. The admin listener serves `/healthz`, `/readyz`, `/metrics` and `/observability.pb`. The [game template](templates/README.md) describes hot reload and optional telemetry.

Run `cargo test` in the generated project to create its lockfile before building a container. Follow the generated `DEPLOY.md` or the [deployment template](templates/deploy/DEPLOY.md) for the BuildKit framework context and runtime key mount. The manifests expose no host port. Keep one replica for this in-memory match. Real account integration, durable progress and multi-host validation belong to the application.

## Test the generator

From the framework workspace root, run the whole CLI suite or one integration target.

```sh
cargo test --locked -p liltwire-cli
cargo test --locked -p liltwire-cli --test init
cargo test --locked -p liltwire-cli --test scaffold
cargo test --locked -p liltwire-cli --test table
```

[Initialization tests](tests/init.rs) check layout, both guides, framework validation and credentials. [Scaffolding tests](tests/scaffold.rs) check conflicting declarations, preservation of edits and path handling. [Table tests](tests/table.rs) exercise binary round trips and corrupted input. [Deployment tests](src/deploy.rs) check the generated manifests without starting containers.

## Check business modules and generate an SDK

In the generated project, run `cargo +stable test --features profile` to exercise ticket login and the profile route. With the installed CLI, run `liltwire protocol src ../game-sdk --version 1`. Keep output outside the input tree. Supply the static declarations for one application. Routes mounted from dependencies require their own source input.

Before release, run [`liltwire protocol check ../previous-game/src src`](../../crates/liltwire-protocol/README.md#check-compatibility-before-release) with the baseline first. The check is read-only and exits unsuccessfully on removals, renames, changed shapes or parsing errors.

## Release compatibility

Use `liltwire protocol release BASELINE CANDIDATE RULES MANIFEST` with two source trees, a rules TOML and a [release plan](tests/fixtures/encounter-release.toml). The read-only check covers existing contracts, required routes and pushes, rule revision, protocol ordering and rollback target. Archive the TOML output with the build. Validate game-specific values in the host and keep the previous build available.
