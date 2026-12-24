# Liltwire local actors

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [Runtime](src/lib.rs) · [World integration](../liltwire-app/src/world/actors.rs)

Give one Tokio task exclusive ownership of shared service state. Each actor handles one typed message at a time. Use it for party state, grants and asynchronous services. Keep fixed steps, same-tick input batching and whole-room freezes in [Room](../liltwire-game/README.md).

The design draws on [Tellus messaging, supervision and termination notifications](https://github.com/tellus-rs/tellus/blob/main/docs/actors.md). Liltwire addresses are process-local, every mailbox is bounded and a World supervises its required services directly. Termination reports a local exit. Other actors may still have messages from the terminated actor in their queues. Cross-server ownership and recovery depend on the directory, leases and storage.

## Start with a first-win reward

Run from the workspace root. The example builds two Worlds against one temporary ledger, checks the receipts for the same operation and verifies a balance of 100 coins with one pending event. Expect `player=42 coins=100 version=1 event=1`.

```sh
cargo +stable run --locked -p liltwire-app --example reward
cargo +stable test --locked -p liltwire-actor
cargo +stable test --locked -p liltwire-app --test actor_lifecycle
cargo +stable test --locked -p liltwire-app --test framework supervised_actor
```

The [full example](../liltwire-app/examples/reward.rs) imports the API from `liltwire_app::actor`. Implement `Actor` on a struct holding the state, with concrete `Message` and `Reply` types. Inside `Module::register`, capture the address in the route and let the World manage startup and shutdown.

```rust
let rewards = routes.actor("first_win", ActorConfig::default(), move || {
    Ok(Rewards(self.0.clone()))
})?;
routes.register::<FirstWin, _, _>(move |ctx, ()| {
    let rewards = rewards.clone();
    async move { rewards.ask(ctx, Duration::from_secs(4)).await? }
})
```

- `Actor::handle` returns `io::Result<Reply>`. Put business refusals in the reply, for example `Ok(Err(Failure::Stale))`. An outer error retires the instance. Check `ctx.is_current()` after queueing and fence persistent commits with ownership epochs, versions and idempotency keys.
- Messages run in enqueue order across all senders. Avoid cycles of pending asks, including asking yourself. Factories must be fast and synchronous. Handlers can await I/O. Work on blocking threads can outlive cancellation or a timeout.
- Retain an address in at least one route for each required actor. Register dependencies first so they stop last. Call `world.start().await?` before using `local_client` and `world.stop().await?` after sessions exit. `Server::run_until` handles both.
- For standalone use see the [executable counter example](src/lib.rs). Call `spawn` inside a Tokio runtime with timers enabled and retain the unique `ActorHandle`. Call `shutdown()` and check that `join().await` returns `Status::Stopped`. A cancelled join can be resumed. Dropping a running owner requests cancellation. Dropping the last address lets the task drain. A `Monitor` holds no address.

## Delivery and recovery

Defaults allow 256 waiting messages plus one executing, 3 seconds per handler and no restarts. Bound individual payload sizes and the number of actors. Size queues from measured throughput and the wait the service can tolerate.

| Result | Could work have run? | Caller action |
| --- | --- | --- |
| Successful `tell` | Admission only. A process loss can lose the message | Use `ask` for a response. Persist work that must survive a crash |
| `Full`, `Unavailable` | No | World returns `Busy`. Shed load or back off |
| `Closed`, `InvalidTimeout` | No | World returns `Internal`. Check lifecycle and configuration |
| `Timeout` | Yes | World returns `Timeout`. Reconcile the operation first |
| `Failed` | Yes | World returns `Internal`. A fatal exit can close the connection before a reply. Check the original business key |

An ask deadline covers queueing and waiting for a response. The execution timeout and the World's five-second dispatch deadline are independent. At dequeue, the actor skips expired or cancelled asks. Once handling starts, cancelling the wait cannot undo effects. Deadlines are cooperative. A blocking or non-yielding handler can stall shutdown.

A handler error, unwinding panic or execution timeout retires the current state. Initial factory failure rolls back startup. Only enable a policy such as `RestartPolicy { max_restarts: 2, backoff: Duration::from_secs(1) }` when the factory can safely rebuild trusted state. Each attempt waits a fixed delay and consumes the lifetime budget even if the factory fails. Recovery seals admission, discards old queued work and wakes waiters. The new instance reuses the address. The runtime never retries the failed message. Shutdown interrupts backoff. On exhaustion the host must handle the terminal exit.

## Operational checks

1. Scrape `/metrics` on the management listener. Metrics use the `liltwire_actor_` prefix and one static service label, for example `liltwire_actor_queued{actor="first_win"}`. Use 1–64 ASCII letters, digits, dots, hyphens or underscores. Keep player IDs out of labels.
2. Track `ready`, `queued` and `in_flight`. The `completed_total` count includes normal business refusals. Shed load when `full_total` keeps increasing. Compare `ask_timeouts_total` with `handler_timeouts_total` to separate caller timeouts from execution failures. Reconcile affected operations after increases in `discarded_total`, `failures_total` or `restarts_total`.
3. Run the split-server test above. During recovery a World rejects logins and backend attachments. Its `/readyz` returns 503 while `/healthz` remains 204. Gateway readiness follows the next probe and can stay healthy through another eligible backend. Existing sessions calling the recovering actor receive `Busy`. A required actor's terminal exit stops the Server with an error. Custom runners should monitor `world.actor_exit()`.
4. Clean shutdown drains connections before unwinding modules in reverse order. Each managed actor gets four seconds to drain before cancellation and a shutdown error. Budget process termination time for the connection drain plus all module stops. Reconcile lost replies against receipts and outbox entries. Rehearse process loss, slow storage and writer fencing across replicas in the target environment.

## Local load check

```sh
cargo +stable build --release --locked -p liltwire-actor --example actor_load
target/release/examples/actor_load 32 10000 64
target/release/examples/actor_load 32 10000 4
```

The [driver](examples/actor_load.rs) uses four Tokio workers and one outstanding call per sender. Arguments are senders, calls per sender and queue capacity. Both runs check `completed + full = 320000`, `queued = 0`, per-sender ordering and every successful reply. Expect zero rejections in the first run. The second depends on scheduling. Rate and P50/P95/P99 cover successful in-memory calls. Validate deployment capacity with sustained representative payloads, networking and storage.

## Local verification on 2026-12-24

- Rust stable 1.100.1 covered concurrent close and drain, cancellation, handler deadlines, panic, recovery, startup rollback and restart exhaustion. With 32 senders making 10,000 calls each, all requests completed at capacity 64. At capacity 4 we observed explicit rejections. Both runs drained to zero.
- The [split-server test](../liltwire-app/tests/framework.rs) used loopback TCP for failure injection, login refusal, recovery, metrics and terminal shutdown. A separate [generated game](../../tools/liltwire-cli/templates/deploy/DEPLOY.md) exercised the default Room game in Linux arm64 containers, including probes and two-player sessions in both layouts.
- Separate workspace checks used disposable PostgreSQL 17, MySQL 8.4, standalone Redis 8.12 and a three-node Redis cluster for storage, outbox, session and settlement paths. The reward actor used a local file ledger. Remote actor delivery, cross-host partitions, production data recovery, power loss and sustained capacity testing remain outside this verification.
