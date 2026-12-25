# liltwire-gateway

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [工作区中文说明](../../README.zh-CN.md)

This crate routes long-lived game connections to trusted backends. A gateway owns one service pool. Each registered frontend has one active upstream stream and a process-local binding. Independent sessions can move to a new backend while keeping the frontend connected. Players sharing one simulation must move together and reconnect.

The library exposes [routing and handoff](src/lib.rs), [room adapters](src/room.rs) and [local diagnostics](src/admin.rs). The [binary](src/main.rs) defaults to loopback TCP. Configure TLS independently for players, upstream Worlds and diagnostics. The registry stays in memory. The host supplies account authentication, persistence and recovery.

## Run a local demonstration

Run every command from the **workspace root** using the stable Rust toolchain specified in [Cargo.toml](../../Cargo.toml). Check both files without opening listeners or contacting backends.

```sh
cargo +stable run --locked -p liltwire-gateway -- check gateway.toml
cargo +stable run --locked -p liltwire-gateway -- check room.toml
```

### Move an independent counter

Start each line in a separate terminal, in order. Wait for both backends before starting the gateway because it opens the watch stream at startup.

```sh
cargo +stable run --locked -p liltwire-gateway --example counter_backend -- 127.0.0.1:7001
cargo +stable run --locked -p liltwire-gateway --example counter_backend -- 127.0.0.1:7002
cargo +stable run --locked -p liltwire-gateway -- serve gateway.toml
cargo +stable run --locked -p liltwire-gateway --example counter_client -- 127.0.0.1:7000 200
```

While the [client](examples/counter_client.rs) counts, press Ctrl+C in the **first backend** terminal. The [source](examples/counter_backend.rs) requests evacuation through its watcher. Check for `stop confirmed` at the gateway and consecutive replies through 200 at the client. Stop the gateway after the client exits. Only blue has a watcher in [gateway.toml](../../gateway.toml). Terminate the remaining green demo process separately after the test. Its Ctrl+C handler waits for a watcher.

### Share one room

Start the three lines in separate terminals. Run the last line again for a second player.

```sh
cargo +stable run --locked -p liltwire-gateway --example room_backend
cargo +stable run --locked -p liltwire-gateway -- serve room.toml
cargo +stable run --locked -p liltwire-gateway --example room_client
```

[room.toml](../../room.toml) connects TCP 7100 and WebSocket 7102 to one [boss](examples/room_backend.rs) on 7101. Each [client](examples/room_client.rs) sends an increasing little-endian u64 every ten ticks and receives two little-endian u64 values, tick and health. Duplicate inputs are ignored per connection. The boss starts at 100 health and takes at most one hit per connection per tick. Restart the backend for another round. This example is anonymous.

## Canary releases, blue-green cutover and A/B tests

The [rollout policy](src/rollout.rs) selects a version on new admissions. In account mode, verify the user, assign the stable `account_id` to a version, then select a healthy backend with capacity inside the authorized region, realm and route. An unavailable group rejects admission without crossing versions. Keep authoritative placements for shared rooms.

### Select a player cohort

Enable `liltwire-app/adapters`. Bind both versions with `Server::gateway_with_routes` and include both in the relevant `WorldRoutes` groups. Deserialize the following TOML into `liltwire_gateway::rollout::Rollout` in your application. Only accounts 42 and 73 start on green. Account 7 stays on blue during percentage ramps.

```toml
experiment = "combat-v2"
by = "account"
stable = ["blue"]
candidate = ["green"]
candidate_bps = 0
include_accounts = [42, 73]
exclude_accounts = [7]
```

Use disjoint server-side lists with nonzero IDs and at most 65,536 entries combined. Keep them out of logs and metric labels. Overrides take priority over the percentage. Other accounts hash into 10,000 buckets using the experiment name and account ID. The same experiment keeps assignments consistent across replicas, characters and connections. Changing its name reshuffles the sample. Active sessions and request volume can differ from the account share.

Assume revision 1. Execute each step separately and check errors, latency, available capacity and business outcomes between steps. Edits require the current revision and return the next one.

```rust
use liltwire_app::gateway::rollout::Variant;

let (server, control) = server.with_account_rollout(policy)?;
// Run server.run_until on the serving task. Retain control in the host.
let rev = control.set_share(1, 500)?;                // 5% canary
let rev = control.set_share(rev, 5000)?;             // 50% A/B
let rev = control.cutover(rev, Variant::Candidate)?; // All new traffic to green
let rev = control.cutover(rev, Variant::Stable)?;    // Roll back to blue if needed
```

- Before issuing a local ticket, select a backend with `control.resolve_account(Some(key), account_id, None)`. Use `GatewayAdapters::new_with_issuer` to verify the complete frame and supply its issuer from trusted state. Fresh tickets must match their cohort. Verified resumes retain the original owner subject to scope, health and capacity. With a shared verifier using `GatewayAdapters::new`, resumes follow the current policy. Never use client-selected account IDs or backend hints for routing.
- `set_share` preserves overrides. Use `replace_rollout` for a complete policy edit. `cutover` clears both lists. Restore a saved policy at a higher revision to restore historical overrides. Live edits are in memory. Persist and distribute revisions through a trusted control plane and verify every replica. Auto-refresh sources and application-managed rollout revisions are mutually exclusive.
- Subscribe with `GatewayAdapters::subscribe_sessions`. On `Authenticated`, read `GatewayEvent.rollout` for the fresh login's revision and variant. Exclude reconnects and close events from exposure counts. The event stream can lag. Persist experiment exposures in the application and deduplicate by account.

### Share account policies across replicas

For a fixed application gateway topology, use [RolloutStore](../liltwire-app/src/rollout.rs) for conditional publication, startup recovery and independent polling. Invalid updates retain the previous policy until the stale deadline closes admission. Write through the store exclusively in this mode. Manual commands only affect one process. See [rollout and recovery steps](../../docs/en/production-readiness.md).

During a rollout, the application gateway needs an eligible, responsive World for every active version in each nonempty served scope. Overrides alone can activate a version. Probe results expire on a revision change. Without a rollout one eligible response suffices.

### Split anonymous connections

The standalone runner has no account verifier. Uncomment the `[rollout]` section of [gateway.toml](../../gateway.toml) and keep `by = "connection"`. Each connection is sampled independently, so reconnects can change groups. Static mode accepts one backend per version. Enable discovery for capacity balancing within a group. Start both counters and the gateway as above. Run these commands in order on gateway stdin.

```text
rollout
split 1 5000
cutover 2 candidate
backends
cutover 3 stable
```

Inspect `liltwire_gateway_route_revision`, `liltwire_gateway_rollout_candidate_bps` and the change in `liltwire_gateway_backend_admitted_sessions_total` per backend. Registrations include pending and failed Attach attempts. The base `target` stays visible during a rollout. Use `rollout` and `eligible` to check actual admission policy. Keep the rollout section and increase `routes.revision` for a file reload to publish endpoints, health and split together.

**Keep the rollback window open.** Cutover affects future admissions. Retain old instances and their resume state. After the rollback window, `drain blue green` can move independent sessions that support handoff and permanently seals the source. Cross-version moves are refused while both versions accept traffic. Pinned owners reject individual handoff. Shared rooms require whole-room migration.

```sh
cargo +stable test --locked -p liltwire-gateway --test rollout
cargo +stable test --locked -p liltwire-gateway --test handoff rollout_cutover
cargo +stable test --locked -p liltwire-app --features adapters --test scoped_gateway account_canary
```

The [two-World test](../liltwire-app/tests/scoped_gateway.rs) checks targeted accounts, mismatched issuers, promotion, rollback, reconnects and exposure events over loopback.

## Configure admission and routing

| Setting | Behavior |
| --- | --- |
| `listen`, `[transports]` | Framed TCP is required. Optional UDP, binary WebSocket, QUIC and WebTransport listeners need distinct endpoints within each socket namespace. Without `[tls]`, use loopback and set `transports.cert/key` for QUIC and WebTransport. Configure the exact browser `origin` for WebSocket and WebTransport. |
| `[limits]` | `max_sessions` defaults to 5,000 across frontends, including pending attachments. Optional positive `messages_per_second` and `bytes_per_second` allow one second of burst credit per session. The first excess input closes that session before forwarding. Budgets survive handoff. |
| `[routes]` | `service` identifies the pool. `revision` must increase on reload. Static routing uses `target`. Each `[routes.backends.NAME]` defines a unique `addr` and positive `capacity`. |
| `window_ms`, `max_pause_ms`, `parallelism` under `[routes]` | Total move or batch deadline, freeze-to-activation budget and concurrent moves per drain. The pause must fit the window. Measure actual latency separately. |
| `[discovery]` | For interchangeable instances, supply the complete `healthy` name list. An empty list pauses admissions. Selection minimizes occupied slots divided by capacity and rotates ties. By default three consecutive transient Attach failures open a circuit for 5,000 ms. Set `failure_threshold` and `cooldown_ms` to tune this. An application rejection does not count as a transport failure. |
| `[watch]` | Each source-to-target mapping opens a dedicated control stream at startup. A failed watcher requires operator action. |
| `shutdown_timeout_secs` | Ctrl+C on the gateway closes admissions and waits for all frontends. A positive deadline cancels remaining sessions on expiry and returns an error. Omit it to wait indefinitely. |

The [UDP adapter](src/frontends.rs) keys temporary sessions by peer address, accepts 1–1,200 byte packets, drops on overload and expires idle peers after 30 seconds. UDP does not establish player identity. Never send credentials or tickets over an unprotected connection.

### Operator commands

Enter these commands on the gateway's standard input. Read-only queries print to standard error. Moves and drains run asynchronously.

| Command | Effect |
| --- | --- |
| `status` | Show the route revision, configured target and live bindings. Read the session ID and epoch here before a move. |
| `stats` | Show process counters and current admission state. Forwarding counters measure admission to the next queue, without confirming client delivery. |
| `backends`, `backends blue` | Inspect all instances in name order or one exact name. Unknown names return an error. No probe is sent. |
| `rollout`, `split REV BPS`, `cutover REV stable|candidate` | Inspect the policy, change basis points or switch all new connections. Edits require the current revision. |
| `reload-tls` | Read certificates, keys and roots from unchanged paths for new connections. See [rotation](#gateway-tls-and-mtls). |
| `reload` | Re-read the same file. Update routes, rollout and an already enabled discovery policy. Keep the service and existing backend definitions unchanged. Use new names for new addresses or capacities. Other settings require restart. Invalid updates leave the old revision active. |
| `move 1 1 green` | Move session 1 at epoch 1. Substitute the actual binding. A stale epoch is rejected. |
| `drain blue green` | Seal blue, redirect its static target if necessary and move its current sessions. The command alone never grants shutdown permission. |

[Backend statistics](src/discovery.rs) distinguish `route=target|standby` in static mode from `route=healthy|unhealthy` in discovery mode. `occupied` includes pending Attach operations and migration reservations. `free` is capacity minus occupied. Check `eligible` for ordinary unpinned admission. Global limits, `sealed` retirement, `uncertain` ownership and an open circuit can block admission despite free slots. After cooldown, `half_open` allows one trial Attach and `probing` marks it in flight. Static mode reports `disabled`. The failure and trip totals are process-local.

## Embed the gateway

1. Parse a standalone route table with `Config::parse` or deserialize the runner's nested `routes` section. Use `Gateway::new`, `with_limits` or `with_discovery`. Clones share one registry.
2. Pass an admitted `TcpSession` to `serve_session` or bounded message channels to `serve_messages`. To join a particular room, resolve its owner in trusted host code and pass `Placement { backend, revision }` to `serve_session_on` or `serve_messages_on`. Invalid placements fail without fallback. The room owner still checks its lease.
3. On a trusted backend, use `room::serve` for public snapshots, [`authenticated::serve`](src/authenticated.rs) for authenticated public snapshots or `serve_with_view` for per-player output. The view callback gets the verified player and immutable snapshot. Return `Ok(Some(bytes))` for a complete nonempty view or `Ok(None)` to skip. Projection errors close that connection. Slow subscribers can miss ticks. Use a separate reliable channel for individual transaction confirmations.
4. For a custom command service, `authenticated::handshake` returns a [player session](src/identity.rs) and the reply bytes. Keep the handle alive. The host verifies credentials and room membership and supplies the last **applied** sequence. Keep callbacks short and nonblocking.

All integers in the authenticated application protocol are little-endian. These payloads travel inside upstream `Data` messages.

| Message | Layout |
| --- | --- |
| First login | `0x01` followed by 1–4,096 credential bytes |
| First resume | `0x02`, player u64, 32-byte ticket |
| Success | `0x81`, player, room, generation and last admitted sequence as four u64 values, then a new 32-byte ticket |
| Subsequent input | Positive sequence u64, nonzero opcode u16, application payload |

A successful resume rotates the ticket and revokes the previous writer. Disconnected players occupy registry capacity during the grace period. Keep tickets confidential and reconnect to the same registry and room. Sequences may skip values. Duplicate or older inputs are ignored. Successful enqueue advances the **admitted** sequence. Persist applied progress with game state and reauthenticate after a restart or whole-room move.

### Issue process-local login grants

The [ticketed registry](src/identity/tickets.rs) is an alternative to callback-based login. Create it with `SessionRegistry::ticketed(max_players, grace, policy)` for one nonzero region and realm. Its credential callbacks are disabled. The issuer and the admission service must share this registry. The player limit applies separately to pending grants and to active or disconnected seats.

1. Verify account ownership, character, scope and membership. Call `issue_login(identity, room, last_applied)`, then pass the 32 bytes from `LoginTicket::as_bytes` over a protected channel. `Identity.user_id` identifies the character in this realm.
2. Call `login_ticket(bytes, room)` to redeem the grant once. A rejected admission leaves a still-valid grant available until its original deadline. The default `DuplicateLogin::RejectNew` protects an active writer. A fresh grant for the same account, character and room can reclaim a disconnected seat. `KickExisting` also allows replacement of a live writer. Both reject older account generations and preserve the higher input watermark.
3. The default grant lifetime is 60 seconds. The separate reconnect credential lasts 1,800 seconds by default. Both policy lifetimes must be whole seconds from 1 to 3,600. Disconnect grace ends no later than credential expiry. A live session can use `renew_ticket` before expiry and return the rotated `ticket()` to the client. Expiry alone does not close a live session.
4. Use `revoke_before(account_id, generation)` to remove older grants and seats. Monitor `PlayerSession::revoked()` for replacement or revocation. Persist account generation floors in the host and restore them before serving after restart. This generation is independent of the connection generation and gateway binding epoch. See [ticket tests](tests/tickets.rs).

### Restrict admission by region, realm and route

The [scoped routing API](src/routing.rs) is available to library hosts. The standalone runner uses unscoped routing. After authenticating a player, the host authorizes `RouteKey { region_id, realm_id, route }`. Both IDs must be nonzero. `WorldRoutes` maps each key to a set of configured backend names. Create a scoped pool with `Gateway::with_routes`, then call `serve_session_for` or `serve_messages_for`. Unscoped entry points reject connections on this pool.

| Lookup | Result |
| --- | --- |
| An exact group exists | Intersect it with discovery health, circuit state and available slots. An empty group explicitly pauses this route. Exhaustion returns `WouldBlock` without trying the default. |
| The key is absent | Try route 0 only in the same region and realm. Missing both groups returns `NotFound`. |
| The host supplies `Some(Placement)` | Require a current revision and the exact owner within the selected group. A stale or out-of-group placement returns `InvalidInput`. |

The host calls `reload_routes` with a newer configuration, health list and complete route table. Existing connections retain their bindings. An unpinned move rechecks its route at commit. A drain rejects pinned owners and out-of-group moves before sealing. A backend marked `eligible` may belong to a different group. The gateway selects one stream at admission and never sends the route key with application commands. The game server must still verify membership, allowed commands and ownership. See the [routing tests](tests/routing.rs).

### Check availability before spending a ticket

Call `Gateway::check_route(key)` on a scoped gateway after verifying identity. It returns `NotFound` for a missing group, `WouldBlock` for an unavailable group or a full gateway, and `InvalidInput` for an unscoped gateway. This [preflight](src/routing.rs) neither reserves capacity nor starts a circuit probe. The [application gateway](../liltwire-app/src/infrastructure.rs) performs it before reserving a replay key. Admission checks the live policy again, so a successful check cannot guarantee a slot.

## Handoff and failure handling

The [upstream protocol](src/wire.rs) uses a four-byte little-endian total length, `LWG\x01`, one tag and a message-specific payload. The complete frame is limited to 262,144 bytes. Clients send application data only.

1. `Attach → Attached` establishes forwarding. `Reserve → Ready` prepares a destination while the source stays active.
2. `Freeze → Snapshot` establishes the output boundary. Earlier replies enter the original frontend queue. The target stages state with `Restore → Restored`.
3. The gateway commits the next binding epoch before `Activate → Active`. It then forwards to the new owner while awaiting `Release → Released` from the source.
4. A watcher uses `Watch → Drain → SafeToStop → StopAccepted`. Repeated drains retain the first deadline. Completed transfers stay committed even if another transfer fails.

[Before commit](src/session.rs), a failed restore attempts `Resume → Resumed`. After commit, an unknown activation result closes the affected session and isolates both instances. A missing release acknowledgement leaves the active target serving and blocks source shutdown. Inspect bindings and reconcile ownership before retrying. Shared rooms reject a single-player freeze. Use [whole-room transfer](../liltwire-cluster/src/transfer.rs) with a complete checkpoint, fresh placement and player reauthentication.

## Diagnostics and verification

Set top-level `metrics = "127.0.0.1:7090"` before any TOML table and restart. The [HTTP listener](src/metrics.rs) serves GET requests only. `/healthz` returns 204. `/readyz` returns 204 while admissions are open and 503 after closure, independent of backend health. `/metrics` combines gateway and runtime counters. `/observability.pb` requires an initialized runtime. Other methods and paths return 404.

`serve` initializes [process diagnostics](../liltwire-observability/src/lib.rs) with INFO logging to stdout by default. Configure `LILTWIRE_LOG_LEVEL` or `LILTWIRE_LOG_DIR` as needed. Remote export requires both the `otlp` feature and `LILTWIRE_OTLP_ENDPOINT`. Profiling requires `profiling` and `LILTWIRE_PYROSCOPE_URL` on supported Linux or macOS targets. Neither exporter is required for local tests.

```sh
cargo +stable test --locked -p liltwire-gateway
cargo +stable test --locked -p liltwire-gateway --test authenticated --test player_views --test handoff
cargo +stable run --locked -p liltwire-gateway --example gateway_load -- 32 300 3000
cargo +stable rustdoc --locked -p liltwire-gateway --lib -- -D missing_docs -D warnings
```

Tests need loopback sockets. The [load check](examples/gateway_load.rs) runs 32 local clients with 300 requests per phase and a 3,000 ms reply timeout. It checks counter continuity before, during and after migration. Verify cross-host behavior, failure recovery and sustained capacity separately.

## Gateway TLS and mTLS

Enable the top-level tables independently in [gateway.toml](../../gateway.toml). Paths in these tables resolve against the containing TOML file. Use PEM chains with the leaf first, followed by intermediates. Restrict access to each matching unencrypted private key file. Use one key per file and nonempty trust bundles.

| Connection | Settings |
| --- | --- |
| Player to Gateway, `[tls]` | Supply `cert` and `key` for server authentication. Add `client_ca` to require a trusted client certificate. The main TCP endpoint requires TLS 1.3. WebSocket becomes WSS. QUIC and WebTransport inherit the policy. Remove raw UDP and legacy `transports.cert/key`. Origin checks still apply |
| Gateway to World, `[backend_tls]` | Set `ca` and `server_name` to verify the service SAN independently of the dial address. For mTLS set both `cert` and `key`, and configure the World to trust the Gateway client CA. All backends share these roots and service name for probes, attach, handoff and retirement |
| Operator to diagnostics, `[admin_tls]` | Enable a top-level loopback `metrics` address and set `cert`, `key` and `client_ca`. Use HTTPS and an operator certificate for health, readiness and metrics. Administrative commands remain on stdin |

Non-loopback endpoints require TLS on the corresponding hop. Replace the plain sample counter backends with TLS-enabled Worlds before enabling upstream TLS. Use separate trust bundles for players, nodes and operators. [rustls](https://docs.rs/rustls/latest/rustls/server/struct.WebPkiClientVerifier.html) verifies client certificates. The application must still validate accounts, tickets and permissions.

1. From the workspace root run `cargo +stable run --locked -p liltwire-gateway -- check gateway.toml` to validate files, key pairs and endpoint constraints. Start with `serve gateway.toml`. Peer chain, name and validity checks happen at connection time.
2. For rotation distribute overlapping trust bundles first. Replace files at the same paths, then enter `reload-tls` on stdin. File or key validation errors preserve the active policies. Use `reload` separately for routes. QUIC and WebTransport update server identities and client trust on the original sockets. Established sessions stay connected. Legacy `transports.cert/key` also support rotation at the same paths. Restart for path, address or authentication mode changes.
3. Test new identities on each connection and verify readiness. Drain existing sessions and control streams before removing old roots. Rotation cancels pending handshakes on the main TCP listener. See [process, migration and node identity tests](tests/tls.rs) and [upstream rotation](tests/handoff.rs).

Use [`ServerTls` and `ClientTls`](src/tls.rs) with `Server::with_tls`, `Server::with_backend_tls` and `Server::with_admin_tls`. Custom hosts can update dial policy using `Gateway::set_backend_tls` and pass sessions from a `TlsListener` to `World::serve_backend`.
