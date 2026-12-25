# liltwire-protocol

[中文](README.zh-CN.md) · [Interoperability tests](tests/generate.rs)

Generate SDKs for one application at a time. Supply one Rust file or a source tree, a separate new destination and a positive protocol version.

```sh
cargo +stable run --locked -p liltwire-cli -- protocol tools/liltwire-cli/templates/lib.rs target/encounter-sdk --version 1
```

The generator emits sdk.rs, sdk.ts and protocol.md. Each file identifies the source using a BLAKE3 digest of sorted relative paths and contents. Identical generation can be repeated. For changed sources, use a fresh destination. Keep existing IDs and payload layouts stable. Allocate a new ID for incompatible changes, support both versions during rollout and retire the old one only after old clients expire.

### Check compatibility before release

```sh
cargo +stable run --locked -p liltwire-cli -- protocol check ../previous-game/src ./src
```

Supply the released and proposed sources for the same application. This read-only command checks route and event IDs separately. New IDs pass. Removing or renaming existing IDs or changing field order or nested types reports the affected IDs and exits unsuccessfully. Names of records and fields form part of the client contract, even if a rename preserves the byte layout. Parse errors also fail the check. The library method `baseline.breaking_changes(&candidate)` ignores release numbers and source digests. Only statically extracted declarations are covered. Negotiate support before sending new pushes to older clients.

* Include sdk.rs in the client crate as module sdk, with liltwire-app and serde with derive. The generated types reuse the existing Rust Client. For example, call `client.call::<sdk::route_1::Command>(()).await?`. Decode events as `sdk::event_1::Push`.
* The TypeScript file handles application payloads. Supply your own transport. Call `request(1, 1n, [])`, process interleaved pushes with `push(data)`, then call `reply(data, 1, 1n)`. Use arrays for tuples and tuple structs, null for absent options, plain objects for named structs and bigint for 64-bit integers. Validate identities on the server.
* See protocol.md for field ordering and wire limits. Gateway backend Attach messages are private. Only the client payload is represented in the SDK.

The scanner accepts literal Route and Event implementations, with distinct ID namespaces. Supported types include unit, tuples, sized 8–64-bit integers, usize, bool, String, Vec, Option and unique same-file structs deriving both Serialize and Deserialize. Use one schema per build. Do not mix mutually exclusive cfg branches. Macro expansion, aliases, custom serializers, cross-file type resolution and compiler trait inference are outside static extraction. Compile application and generated client to check Rust trait bounds. TypeScript limits lists to 32,768 entries and decoded values to 65,536 nodes.

```sh
cargo +stable test --locked -p liltwire-protocol
cargo +stable test --locked -p liltwire-protocol --test generate -- --ignored
```

The second command uses cached Cargo dependencies and separately exercises tsc and Node.js with ES2020 support.

For directly nested options the TypeScript SDK wraps each present outer layer. For `Option<Option<u32>>` use `null`, `{some: null}`, or `{some: 9}` for None, Some(None), or Some(Some(9)). Update callers when regenerating these types. Single options and the Postcard wire format are unchanged.

## Local example

[Generate a temporary SDK](examples/inspect_schema.rs) · [Testing and load guide](../../docs/en/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-protocol --example inspect_schema
```

## Historical generator interoperability

The [frozen fixtures](tests/fixtures/f222a39) were produced from `crates/liltwire-protocol/src` at commit `f222a393dbc4c29c4a0fe4953cd2858a2b8dea85`. That revision's `generate` processed [browser_v1.rs](tests/fixtures/browser_v1.rs) and [encounter_v1.rs](tests/fixtures/encounter_v1.rs) with protocol version 1. The unmodified sdk.ts and sdk.rs outputs are stored as browser.ts and encounter.rs respectively. Add a separate directory for each new baseline.

```sh
cargo +stable test --locked -p liltwire-protocol --test generate historical_rust_sdk_f222a39 -- --ignored
cargo +stable test --locked -p liltwire-app --test browser historical_browser_sdk_f222a39 -- --ignored
```

The browser test compiles the old codec using tsc and drives login, push, delayed reply, reconnect and logout over WebSocket in Chrome. The Rust test compiles old route bindings in a separate Cargo project against the current liltwire-app runtime and World. Cache dependencies for its offline build. Released binaries, old Rust runtimes and mobile devices require separate checks.
