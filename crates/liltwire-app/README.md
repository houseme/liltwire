# liltwire-app

[简体中文](README.zh-CN.md) · [Workspace home](../../README.md) · [Advanced integration guide in Chinese](EVOLUTION.md) · [Features](Cargo.toml)

`liltwire-app` combines authenticated sessions, typed commands, server pushes and application runners. The same game handlers work over an in-memory connection, in one process or behind a separate Gateway. A `World` manages routes and player sessions for one authentication scope. The host chooses room ownership, gameplay rules and persistence.

## Try a command without opening a listener

Before deployment review [room recovery, payment settlement and session revocation](../../docs/en/production-readiness.md#unplanned-coordinator-restart). Use a persistent coordinator and one storage feature for `recovery::RoomArchive`. Enable `commerce` and the required provider for `commerce::Shop`. Shared account generations require `adapters`, the same floor store on every World and Gateway, and `issue_checked` for ticket issuance.

Run all commands below from the repository root with the workspace's stable Rust toolchain. The first two commands require no database, credential files or open ports.

```sh
cargo +stable test --locked -p liltwire-app --doc
cargo +stable run --locked -p liltwire-app --example reward
```

The first command runs the [crate documentation example](src/lib.rs). The [first-win reward example](examples/reward.rs) rebuilds a World against the same temporary ledger, resubmits an operation and checks its receipt, balance and pending event. Expect `player=42 coins=100 version=1 event=1`.

The reward handler uses a [supervised actor](../liltwire-actor/README.md) from `liltwire_app::actor`. Register it with `Routes::actor`, retain its address in the route and recheck `ctx.is_current()` after queueing. A World with actors requires `start().await` before local login and `stop().await` after sessions exit. The Server manages both. Check `world.actor("first_win")` or `liltwire_actor_ready{actor="first_win"}` on the World or monolith management listener.

Enable `tellus` for native types under `liltwire_app::tellus`. Register a World-managed root with `routes.tellus("parties", 64, host)?`. The [party example](examples/tellus_party.rs) creates children by party key. [Lifecycle tests](tests/tellus.rs) cover startup rollback, cancellation, child termination and server metrics. Run `cargo +stable run --locked -p liltwire-app --features tellus --example tellus_party`.

To use the following example, depend on the local `liltwire-app` crate and enable Tokio's `macros` and `rt` features. The verifier here accepts one local fixture. A real verifier must check identity and membership in this scope and recover the last applied sequence from trusted game state.

```rust
use liltwire_app::prelude::*;
use std::{io, time::Duration};

struct WhoAmI;
impl Route for WhoAmI {
    const ID: u16 = 10;
    const NAME: &'static str = "profile.identity";
    type Request = ();
    type Response = (u64, u64);
}

struct Profile;
impl Module for Profile {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<WhoAmI, _, _>(|ctx, ()| async move {
            Ok((ctx.player, ctx.room))
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let world = World::builder(7, |credential| {
        if credential != b"fixture" {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(VerifiedPlayer { player: 42, last_sequence: 5 })
    })
    .mount(Profile)?
    .build(16, Duration::from_secs(30))?;
    let mut client = world.local_client(b"fixture").await?;
    assert_eq!(client.call::<WhoAmI>(()).await?, (42, 7));
    assert_eq!(client.sequence(), 6);
    client.logout().await
}
```

`World::local_client` uses the same handshake, codec, checks and dispatch path as a network client. The example binds player 42 to scope 7 and continues from applied input 5. The client sends an empty request. The handler obtains the identity from the server's `Context`.

## Generate an editable two-player game

The [CLI](../../tools/liltwire-cli/src/main.rs) generates both deployment layouts in `all` mode. You can also select `monolith` or `split`. Choose a new or empty directory. The first command previews the files.

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game --dry-run
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game
(cd ../my-game && cargo +stable test)
```

The generated project uses a local path dependency. Pass `--framework /path/to/liltwire-app` to select a different checkout. Check the generated `Cargo.toml` after moving a project. To install `liltwire` locally, run `cargo install --locked --path tools/liltwire-cli` from the workspace root.

| Generated files | Purpose |
| --- | --- |
| [`src/lib.rs`](../../tools/liltwire-cli/templates/lib.rs) | `Combat` registers `Inspect` and `Hit`. `Encounter` settles attacks every 50 ms, counting each player at most once per step. `Hit` waits for the authoritative result |
| `src/bin/monolith.rs`, `world.rs`, `gateway.rs`, `play.rs` | Server entry points and a client that logs in, inspects state, attacks and logs out |
| `game.toml`, `rules.toml` | Startup endpoints and connection capacity, plus revisioned damage rules updated at runtime |
| `config/players.key` | Two random development credentials, ignored by Git and created with mode 0600 on Unix. Keep this file out of logs, commits and distributions |
| `Dockerfile`, `compose.yaml`, `kubernetes.yaml`, `DEPLOY.md` | Local container build and deployment examples. See the [deployment notes](../../tools/liltwire-cli/templates/deploy/DEPLOY.md) |

After cloning a generated game, recreate missing development credentials with `cargo +stable run --locked -p liltwire-cli -- dev-keys --dir ../my-game`. The command refuses to overwrite an existing key file.

### Choose a deployment

| Mode | Start command | Default ports |
| --- | --- | --- |
| Single process | `(cd ../my-game && cargo +stable run --bin monolith)` | Client 17000, admin 17001 |
| Split, step 1 | `(cd ../my-game && cargo +stable run --bin world)` | Trusted upstream 18000, admin 18001 |
| Split, step 2 | In another terminal, run `(cd ../my-game && cargo +stable run --bin gateway)` | Client 17000, admin 17001 |

The monolith and Gateway share a listener address. Stop the old process with Ctrl+C before switching. Once the service starts, open another terminal at the workspace root.

```sh
curl -i http://127.0.0.1:17001/healthz
curl -i http://127.0.0.1:17001/readyz
(cd ../my-game && cargo +stable run --bin play -- 1)
(cd ../my-game && cargo +stable run --bin play -- 2)
curl -fsS http://127.0.0.1:17001/metrics
```

A 204 from `/healthz` means the admin server can respond. `/readyz` returns 204 when ready and 503 during draining. The split Gateway also needs an eligible World to respond at the current routing revision. During a rollout it checks every active version in each nonempty served scope. Readiness does not reserve a player slot. With default rules the two attacks reduce health from 100 to 99 and then 98. Restarting the example simulation resets its state.

An embedded World can call `close_admissions()` to permanently stop ticket issuance, login and resume. Pending handshakes exit while admitted sessions can finish requests. Call `stop().await` after sessions exit. Generated services handle Unix SIGTERM and Ctrl+C. See [shared rollouts and shutdown checks](../../docs/en/production-readiness.md).

## TLS and mTLS

`AppConfig` keeps loopback endpoints. Before running a monolith, Gateway or World call `Server::with_tls(&ServerTls::load(path)?)`. Supply `cert` and `key` and add `client_ca` for mandatory mTLS. Diagnostics use `with_admin_tls` and require a client CA. Configure the Gateway with `with_backend_tls(ClientTls::load(path)?.build()?)` to secure World probes and sessions. Client profiles use `ca`, `server_name` and, for mTLS, both `cert` and `key`. Both profile types come from [gateway::tls](../liltwire-gateway/src/tls.rs) and read top-level TOML fields.

Generated projects support [per-process profiles](../../tools/liltwire-cli/templates/README.md#tls-and-mutual-authentication). Restart after rotation. See the [split test](tests/tls.rs). The standalone Gateway uses [named TOML tables and its own reload command](../liltwire-gateway/README.md#gateway-tls-and-mtls).

## Application APIs and execution order

1. Define a nonzero `u16` ID, unique diagnostic name and Serde request and response types on [`Route`](src/world.rs). Bind an async handler using `Module::register` and `Routes::register`. `WorldBuilder::mount` detects ID and name collisions. `build` validates the ID and name of each middleware binding. Postcard encodes fields in schema order, so coordinate client upgrades when changing it.
2. Keep the synchronous `World::builder(scope, verify)` callback short. `build(capacity, grace)` configures player registration and reconnect grace. Disconnected seats count toward capacity during grace. `AppConfig::capacity` separately limits service connections to 1 through 65,535. Development servers require loopback addresses and reject overlapping fixed endpoints.
3. The [command chain](src/middleware.rs) runs `guard` → global middleware → route middleware → typed handler. Results unwind in reverse. A filter can return early or invoke `Next::run` once. Take the player, generation, scope and sequence from `Context`. Queue shared mutations on the single owner of `game::Room`.
4. [`Client::call`](src/client.rs) serializes requests on one connection. `Event` has a separate ID space. `Context::push` queues best-effort messages for online players in the same World. The game authorizes recipients. Read messages with `Client::next_event` and `Push::decode`. Persist and deduplicate transaction receipts separately.
5. Register hooks through `Routes::lifecycle` or `WorldBuilder::lifecycle`. [`Server::run_until`](src/server.rs) manages World startup and cleanup. When embedding a World with hooks, call `start` explicitly and `stop` after sessions drain. Startup follows registration order. Shutdown and rollback run in reverse. Each hook gets five seconds. A failed start must release its own partial work. If the caller cancels `stop`, a later call resumes at the interrupted hook, which must tolerate a retry.

Use `world.route_name(id)` to look up a command. Inside middleware, `ctx.route_name` and `ctx.started_at.elapsed()` give its name and elapsed dispatch time, including queue waits. To reuse a computed value, call `next.run_with(payload, Bonus(3)).await` and read `ctx.extension::<Bonus>()` downstream. The nearest value of that type wins. Outer filters keep their original view and each command starts empty. [See the middleware tests](tests/middleware.rs).

### Deadlines, reconnects and capacity

| Boundary | Behavior and recovery |
| --- | --- |
| Encoded size | Each Postcard request, reply or event body is limited to 32 KiB including encoded length prefixes. Local request encoding errors leave the connection and sequence intact |
| Command deadline | Commands for one player serialize across reconnects. Each World allows up to 64 concurrent executions across players. The five-second server deadline covers both waits, filters and the handler. The client waits up to eight seconds for a reply |
| Application failures | `Invalid`, `UnknownRoute`, `Denied`, `Busy`, `Timeout`, `Internal` and `Stale` arrive wrapped in `io::Error`. A valid failure reply consumes the sequence. The client never retries automatically |
| Transport interruption | Cancelling an in-flight call or receiving an invalid reply retires its connection. Use `disconnect` to obtain a one-time `Resume` and `Client::resume` to reconnect to the same registry and check admitted progress. `logout` revokes the ticket |
| Event pressure | Each online player has a server queue of 16 events. A full queue returns `Busy`. While awaiting a reply the client buffers up to 32 pushes. Overflow returns `WouldBlock` and retires the connection. Reconnect and resynchronize state |

An admitted sequence records which commands the server accepted. Persist applied progress and business operation IDs separately. Reconcile outcomes after timeouts. Tickets do not survive registry restarts. A shared World rejects a single-session freeze. Move an entire room with the [cluster protocol](../liltwire-cluster/README.md).

### Login, heartbeats and reconnect tickets

The [client](src/client.rs) supports two welcome formats. The 65-byte welcome from a callback-based World has no advertised reconnect lifetime. A 69-byte welcome adds a lifetime in whole seconds. Keep credentials and both kinds of tickets on protected links and out of logs.

To require one-use grants, replace `World::builder` with `World::ticketed(scope, TicketPolicy::default())` and mount the same modules. This mode defaults to a 90-second application idle timeout. The callback mode leaves this timeout disabled. Use `WorldBuilder::idle_timeout` to set a positive duration in either mode. Successful commands, heartbeats and successful renewals refresh that deadline.

1. After checking membership, call `world.issue_login(identity, last_sequence)` with the authorized account, character, region, realm and applied progress. The default policy expects region 1 and realm 1. Pending grants and occupied player seats have independent limits, both equal to the configured capacity.
2. Redeem the grant via `Client::login(stream, grant.as_bytes())` on the issuing World. Handlers see the character ID in `Context::player` and the verified record in `Context::identity`. The default duplicate policy is `DuplicateLogin::RejectNew`. Select `KickExisting` to allow an eligible grant from the same account to replace the previous writer.
3. To revoke older account versions, raise the minimum generation with `world.revoke_before(account_id, generation)`. Persist these floors externally and restore them before admission after a restart. Recheck authority at the point of durable writes because revocation cannot undo earlier effects.

| Situation | Client action |
| --- | --- |
| The World has no free seats | A login error of kind `WouldBlock` can contain `RoomFull`. Downcast `error.get_ref()` and respect `retry_after`. The current server suggests one second. No seat is reserved |
| An idle client needs to stay connected | Schedule `Client::heartbeat` before the idle deadline. It does not advance gameplay progress or extend ticket validity. Receiving pushes alone does not refresh the server's idle timer |
| A reconnect ticket is nearing expiry | `ticket_ttl()` reports the original lifetime at issuance, not a countdown. Call `renew_ticket().await` early. Successful rotation preserves the active session generation and input sequence |
| Renewal fails | A legacy connection returns `Unsupported`. Explicit refusal returns `PermissionDenied` and leaves the active connection usable. After a lost or malformed reply or cancellation, the old secret may already have been consumed. A fresh login may be necessary |

The [ticket policy](../liltwire-gateway/src/identity/tickets.rs) separates a one-use login grant (60 seconds by default), a reconnect ticket (1,800 seconds) and the disconnected seat's grace period. A grant does not reserve a player slot. A successful resume replaces the writer and rotates the reconnect ticket. Account generation is a separate revocation version. See the [session transport tests](tests/session_transport.rs) for idle expiry, interleaved pushes and renewal over a split gateway.

With `identity`, the [provider bridge](src/login.rs) exchanges an existing account's credentials for a game grant. Run `provider_login` in a trusted host, then pass only the issued grant to `Client::login`. For a previously authenticated principal, `issue_for_principal` runs the authorization policy again. Check account generation, character ownership, region, realm and room membership, and return the last applied sequence from trusted storage. Registration and account linking are separate operations. The [provider login tests](tests/provider_login.rs) exercise authorization and concurrent redemption with local fixtures.

### Ticket-mode wire format

All integers in the application frames below are little-endian. Login sends `0x01` and a 32-byte grant. Resume sends `0x02`, a `u64` character ID and a 32-byte reconnect credential. Both go to the issuer. The client rejects changes of character, room or ticket mode, a generation that did not advance, or a regressing admitted sequence.

| Operation | Request | Reply |
| --- | --- | --- |
| Login or resume | First frame above | `0x81`, character ID, room ID, generation and admitted sequence as four `u64` values, a 32-byte reconnect ticket and lifetime in seconds as `u32` |
| No free seats | First frame above | `0x88`, suggested retry delay in milliseconds as `u32` |
| Heartbeat | One byte `0x04` | One byte `0x85` |
| Renewal | Ten zero bytes, `0x05` and the current 32-byte reconnect ticket | `0x86`, lifetime in seconds as `u32` and a 32-byte replacement. A denial returns only `0x87` |
| Logout | One byte `0x03` | One byte `0x83` |

An unwinding panic in the command chain returns `Internal`. A validated failure reply consumes its sequence. Use `liltwire_world_panics_total` and `liltwire_world_timeouts_total` to distinguish panics from dispatch timeouts. Reconcile external effects separately.

## Rules, placement and optional features

- [`ConfigCenter`](src/config.rs) publishes complete immutable revisions. Pin `ConfigReader::current` once per tick. `changed` can skip intermediate versions. Replace the TOML file atomically. Reads have a 256 KiB limit and a three-second deadline. The example polls once per second. Increase `revision` when updating `values.damage`, which accepts 1 through 100. Stale, conflicting or invalid revisions leave the last valid rules in effect.
- Point the generated Gateway's `LILTWIRE_DISCOVERY` at a trusted snapshot file, or call `Server::gateway_with_source`. Development mode permits at most 64 distinct loopback backends. Balance only interchangeable instances. Existing sessions keep their bindings across a refresh. See [service discovery](../liltwire-providers/README.md).
- [Room records](../../docs/en/production-readiness.md#fenced-publication-of-room-records) use `RoomArchive::stage` for named values and an optional checkpoint. `PendingRoomWrite::publish` verifies the lease, owner epoch and room revision at the persistent directory. Upgrade readers and writers before use and read only through the committed index.
- [`Authority::world`](src/authority.rs) checks the room lease on startup and before application middleware. The host still verifies membership, renews leases and fences external writes by owner epoch. Coordinate renewal for rooms sharing one node connection. Keep the plain TCP examples on trusted loopback. Across hosts, establish and verify protected TLS, QUIC or WebTransport streams before calling `World::serve` and `Client::login`.

| Cargo features | Capabilities |
| --- | --- |
| Default | Exposes `prelude`, `network`, `game`, `gateway`, `cluster`, `tables`, `providers` and `observability`. No external database required |
| `postgres`, `mysql`, `redis` | Shared storage and corresponding discovery adapters. See [connection pools and checkpoints](../liltwire-storage/README.md) |
| `sql`, `fjall`, `sqlite` | `sql` selects both PostgreSQL and MySQL. Fjall enables embedded storage and discovery. SQLite enables discovery only |
| `adapters`, `kubernetes` | Expose [infrastructure contracts](../liltwire-adapters/src/lib.rs) and optional Kubernetes support. The host supplies implementations and configuration |
| `providers`, `identity`, `otp`, `notification-alisms` | Select provider contracts, identity login, one-time verification or SMS integration as needed |
| `payment-alipay`, `payment-apple`, `payment-douyin`, `payment-quicksdk`, `payment-wechat-mini`, `payment-wechat-pay` | Enable individual payment channels. The host owns order validation, deduplication and fulfillment |
| `full` | Groups identity, verification, SMS and all listed payment channels. Select storage, infrastructure and telemetry features separately |
| `otlp`, `profiling` | Enable OTLP or CPU profiling and configure a runtime endpoint. Local logging works by default. See [observability](../liltwire-observability/README.md) |

### Connect Gateway and World infrastructure

With `adapters`, install [GatewayAdapters](src/infrastructure.rs) once through `Server::with_gateway_adapters`. Assign a unique gateway ID and verify the complete login or resume frame before accepting a connection. The verifier returns trusted claims and, when using a replay store, a ticket ID and expiry. The World still validates the original frame. For replacement logins, configure both the online directory and the control channel so the previous connection can be retired.

Use `Server::gateway_with_discovery` for a custom directory of interchangeable Worlds. On a standalone World, `with_registrar` publishes its address after startup and stops the service if renewal fails. Attach fast dependency checks with `readiness_probe`. All configured checks must pass for readiness, while liveness is independent.

Use `World::subscribe_sessions` for transition notifications. If the receiver lags or a player reconnects, reconcile with `online_generation` before acting on an old close event. See the [session event tests](tests/session_events.rs), [split service tests](tests/adapters.rs) and [adapter guide](../liltwire-adapters/README.md).

For multiple realms, bind a snapshot, route table, service route and adapters through `Server::gateway_with_routes`. The verifier can call `World::verify_ticket` at the issuer. See the [two-realm test](tests/scoped_gateway.rs) and [implementation scope](../../docs/en/README.md#session-routing-and-implementation-scope). Use `Authority::ticketed_world` to bind a stateful room to the realm and directory assignment.

For account rollouts, return the verified identity and issuing backend through `GatewayAdapters::new_with_issuer`. Call `Server::with_account_rollout` to get the server and a control handle. New logins follow account cohorts. Verified resumes keep their issuer. See [account overrides, ramps, A/B exposures and rollback](../liltwire-gateway/README.md#canary-releases-blue-green-cutover-and-ab-tests) and the [two-World cutover test](tests/scoped_gateway.rs).

### Diagnose blocked commands

The [dispatcher](src/world.rs) waits for the previous handler for that player before acquiring a World permit. A reconnect therefore cannot overlap an old handler, and a queued successor does not occupy a global permit. The session is checked again after both waits. If a connection hook panics, login fails before the welcome, and only completed hooks receive disconnect cleanup. See [dispatch isolation tests](tests/dispatch_isolation.rs).

## Verification and references

```sh
cargo +stable test --locked -p liltwire-app --all-features
cargo +stable test --locked -p liltwire-app --test framework --test middleware
cargo +stable test --locked -p liltwire-app --test config --test realm_world
cargo +stable test --locked -p liltwire-app --test session_transport
cargo +stable test --locked -p liltwire-app --features adapters --test session_events --test adapters
cargo +stable run --locked -p liltwire-app --features otp --example phone_login
cargo +stable test --locked -p liltwire-app --features identity --test provider_login
cargo +stable doc --locked -p liltwire-app --all-features --no-deps
```

[Framework tests](tests/framework.rs) cover local clients, actual loopback listeners, encoding limits and split deployment. [Middleware tests](tests/middleware.rs) exercise ordering, cancellation and lifecycle. [Configuration tests](tests/config.rs) cover publication and subscriber shutdown. [Realm tests](tests/realm_world.rs) verify ownership during transfer. Network tests require permission to bind loopback ports.

Design references include Elura's [quick start](https://elura.rustyspottedcat.dev/zh/guide/quick-start), [module registration](https://github.com/Arion-Dsh/elura/blob/main/crates/elura-world/src/module.rs), [monolith assembly](https://github.com/Arion-Dsh/elura/blob/main/crates/elura-monolith/src/lib.rs) and [test client](https://github.com/Arion-Dsh/elura/blob/main/crates/elura-world/src/testing.rs). Liltwire uses its own login, framing and upstream protocols. The two frameworks are wire-incompatible.

## Optional business routes

Use `.mount(profile_store)?` in a ticketed World for `profile.get` (60001). With `api`, mount an `Arc<business::Services>` instead to add `mail.claim` (60002), `leaderboard.page` (60003), `mail.list` (60004), `mail.read` (60005) and `mail.delete` (60006). Check for conflicting custom IDs before upgrading. Call `ListMail` with `(after: u64, limit: u8)` starting at `(0, 4)`. The other three mail commands take a `u64` mail ID and share [HTTP service semantics](../liltwire-api/README.md). Choose one mount because both install the profile route. Public scores contain the scoped player and score only. Bind each instance to one authorized board scope.

Share the services with the [HTTP adapter](../liltwire-api/README.md). Implement `Authorize` to check generation and sanctions on every call. With `moderation`, pass the same policy to WorldBuilder's `moderation` method and GatewayAdapters.admission. Check addresses at the gateway and devices at issuance. Raise the account floor on all issuers when revoking online sessions. See [cross-channel tests](tests/business.rs).

Run the release examples `dispatch_perf` and `business_perf` (features `matchmaking,economy,eventbus`). The latter measures memory-only operations. Measure real database and network capacity separately.

[Mixed request load](examples/service_load.rs) accepts client and round counts. See the [user guide](../../docs/en/user-guide.md#9-load-testing-and-interpretation) for metrics and checks.

```sh
cargo +stable run --locked --release -p liltwire-app --features api --example service_load -- 32 200
```

## Persistent services and optional domains

```sh
cargo +stable run --locked -p liltwire-app --features social,commerce,leaderboard --example live_services
```

The [offline example](examples/live_services.rs) covers friend consent, parties, guilds, chat, matching, global rewards and purchase replay. Both domains require explicit host authorization and mounting.

- [Social](src/social.rs) uses one bounded CAS record per realm. Limits are eight party members, 64 guild members, five messages per sender per second and 512 bytes per message. Keep review data and staff operations off player routes.
- With `social` enabled, `Social::new` initially allows all social operations. Use `with_features(SocialFeatures { guilds: false, ..Default::default() })` to disable guilds. The other switches are `friends`, `parties` and `chat`. Disabled operations return `Unsupported`. Disabling friends stops new direct messages. Disabling parties stops party matchmaking. While chat is enabled, history retains the original audience and block rules. Removal, leaving, blocking, reporting and review remain available. Apply the same policy on all replicas.
- With `commerce,ops`, [hold a disputed payment before delivery](../../docs/en/production-readiness.md#disputes-before-delivery) using `hold_dispute`. A different administrator resolves the hold through `decide_dispute`. Upgrade every reader and writer and drain old workers before deploying the new fulfillment flow.
- [Shop](src/commerce.rs) reserves inventory and fixes prices before checkout. Use one protected namespace per merchant. Retain stable order IDs and reserve the upper half of mail IDs for receipts. Call `accept_notification` with the original provider request. Reconcile interrupted effects with `recover_pending`. The journal holds 256 products and 1024 active orders. Use `settlement` to check ledger state. Follow the [archive and reversal workflow](../../docs/en/production-readiness.md#order-archival-and-reversals) before reaching capacity.
- With `adapters,profile`, share [AccountFloors](src/infrastructure.rs) across gateways and ticket issuers. Use `World::issue_checked` with `account_versions` and retry failed targets reported by `revoke_account_report`.
- With `ops` and storage, upgrade all rollout readers before publishing an approved change. [RolloutStore](src/rollout.rs) records two distinct operators and links revisions. Rollbacks compare the sampled revision before publication. Use `watch_replica` with unique boot IDs and check `missing_replicas` to confirm installation.
- With `ops,eventbus`, inspect `Subscription::next_sequence` before using [ReplayBook](src/repair.rs). Quiesce interrupted workers and reconcile unknown effects before an independent administrator calls `resolve`.
- Feed [CapacityMetrics](src/capacity.rs) from a background sampler. Install it with `Server::with_capacity_metrics`. Alert on sample availability and age before interpreting queue, lease, rejection, replay or replication counters.

See [deployment checks](../../docs/en/production-readiness.md) and the [roadmap in Chinese](../../ROADMAP.md).
