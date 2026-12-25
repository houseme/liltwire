# Liltwire 本地 actor

[English](README.md) · [工作区首页](../../README.zh-CN.md) · [运行时](src/lib.rs) · [World 接入](../liltwire-app/src/world/actors.rs)

当多个玩家需要串行修改同一份服务状态时，让一个 Tokio 任务独占它。每个 actor 一次处理一条类型化消息。适合组队状态、奖励处理和异步服务。需要固定步长、同 tick 合并输入或整房冻结的玩法继续使用 [Room](../liltwire-game/README.zh-CN.md)。

默认运行时独立实现，设计参考 [Tellus 的消息、监督与终止通知](https://github.com/tellus-rs/tellus/blob/main/docs/actors.md)。开启 `tellus` 特性后，框架直接依赖 [Tellus 0.6.0](https://crates.io/crates/tellus/0.6.0)，两种 actor 可以注册在同一个 World。两条路径都使用进程内地址。跨服所有权与持久化仍由目录、租约和存储负责。

## 选择运行时

| 需求 | 注册方式 | 生命周期与交付 |
| --- | --- | --- |
| 等待数据库、网络或账本，按请求串行更新 | `Routes::actor` | 异步处理器，显式拒绝满队列，执行超时淘汰实例。可选重启会丢弃旧队列。正常停服排空 |
| 同步状态机、监督树、定时器、按键创建和回收实体 | `Routes::tellus` | 直接运行原生 `ActorSystem`。根节点失败即停，子节点可用 Tellus 监督策略。停服在消息之间停止，等待子树退出，未处理消息可能丢失 |
| 固定步长和整房迁移 | `Room::spawn` | 按 tick 发布快照，冻结时排空已接纳的输入 |

### 直接使用 Tellus

在 `liltwire-app` 上启用 `tellus`，项目通过 `liltwire_app::tellus` 使用同一版上游 API。独立使用时启用 `liltwire-actor/tellus`，调用 `prepare_tellus(root, capacity)` 后等待 `owner.start_ready().await?`。工作区锁定 0.6.0，已用 Rust stable 1.100.1 验证。默认构建不编译 Tellus，未启用上游集群和事件溯源特性。

```sh
cargo +stable tree --locked -p liltwire-app --features tellus -i tellus
cargo +stable run --locked -p liltwire-app --features tellus --example tellus_party
cargo +stable test --locked -p liltwire-actor --features tellus --test tellus
cargo +stable test --locked -p liltwire-app --features tellus --test tellus
```

[组队示例](../liltwire-app/examples/tellus_party.rs)用原生 `Host` 为每支队伍创建一个子 actor。服务端从已认证的玩家身份查队伍，复核会话代次后记录准备票。玩家 1 重复投票，玩家 2 加入同队，玩家 3 进入另一队。预期票数依次为 `1、1、2、1`，最后输出 `parties=Stopped`。示例的 60 秒空闲回收只适用于可丢弃的投票状态。生产中还要限制可创建的实体数，避免客户端指定任意键。

在模块注册时调用 `let parties = routes.tellus("parties", 64, host)?;`，请求通过 `parties.ask(wait, |reply| HostEnvelope { key, message: Vote(ctx, reply) }).await` 直接进入原生信箱。[接入代码](src/native.rs)保留原生的 `ActorContext`，没有额外的转发信箱。根节点 `init` 成功后才开放准入。关键子服务的初始化仍需业务确认，根节点可用 `watch` 处理子节点退出。

- 根信箱的普通消息容量必须大于零。子节点请显式使用 `spawn_with_config` 配置有界容量。Tellus 的终止通知、部分回包和异步结果可超出普通容量。还需限制并发任务数、回收期间的缓冲和消息大小。
- 根信箱满时 `ask` 映射到 `Busy`。等待超时为 `Timeout`，请求仍可能执行。无回包、已终止映射到 `Internal`。原生 `tell` 无入队确认，子信箱满可能丢弃消息。关键写入使用业务收据和幂等键。
- 原生 `init` 和 `receive` 同步运行，禁止阻塞。使用有界的异步工作并处理过期结果，`pipe_to_self` 发起的任务可能比 actor 活得更久。子节点重启会保留信箱，需核对消息所属代次。原生根节点没有异步处理器的 3 秒执行期限。
- World 显式调用 `ActorSystem::stop` 并等待 `terminated`。无法强制中断阻塞中的同步回调。停服超时时隔离写入者，确认树已退出后再转交状态。`/metrics` 为原生根节点提供 `ready`、`in_flight`、`completed_total`、`full_total`、`ask_timeouts_total` 和 `failures_total`，不推算内部队列深度或子节点重启数。`completed_total` 统计成功返回的根回调，子节点业务完成仍以回执为准。

## 从首胜奖励开始

在工作区根目录执行。示例在临时目录重建两次 World，用同一笔业务操作校验两次收据，最后只剩 100 金币、一个待投递事件。预期输出为 `player=42 coins=100 version=1 event=1`。

```sh
cargo +stable run --locked -p liltwire-app --example reward
cargo +stable test --locked -p liltwire-actor
cargo +stable test --locked -p liltwire-app --test actor_lifecycle
cargo +stable test --locked -p liltwire-app --test framework supervised_actor
```

[完整示例](../liltwire-app/examples/reward.rs)从 `liltwire_app::actor` 引入接口。实现 `Actor`，将状态放在结构体里，给 `Message` 和 `Reply` 指定具体类型。在 `Module::register` 中把地址交给路由，框架负责启动和停服。

```rust
let rewards = routes.actor("first_win", ActorConfig::default(), move || {
    Ok(Rewards(self.0.clone()))
})?;
routes.register::<FirstWin, _, _>(move |ctx, ()| {
    let rewards = rewards.clone();
    async move { rewards.ask(ctx, Duration::from_secs(4)).await? }
})
```

- `Actor::handle` 返回 `io::Result<Reply>`。业务拒绝放进 `Reply`，例如 `Ok(Err(Failure::Stale))`。外层错误会淘汰当前实例。排队后用 `ctx.is_current()` 复核会话，持久化提交时还需校验归属代次、版本和幂等键。
- 每个地址按入队顺序处理。多个发送方之间由实际入队顺序决定。避免循环等待或同步等待自己的 `ask`。工厂必须快速且无阻塞，处理器可异步等待。阻塞线程中的操作可能在调用超时或任务取消后继续完成。
- 注册的 actor 是 World 的必需服务，至少由一条路由保留地址。依赖资源先注册，停服时按相反顺序释放。直接使用 `local_client` 前先调用 `world.start().await?`。所有会话退出后调用 `world.stop().await?`。`Server::run_until` 自动执行这些步骤。
- 独立使用见[可执行的计数器示例](src/lib.rs)。在启用 Tokio 定时器的运行时调用 `spawn`，保留唯一的 `ActorHandle`。先 `shutdown()`，再 `join().await` 并检查 `Status::Stopped`。取消等待后可继续 join。丢弃运行中的 owner 会请求中止。最后一个地址释放时自动排空，`Monitor` 不延长地址寿命。

## 默认异步 actor 的请求结果与恢复

默认每个信箱最多等候 256 条消息，另有一条在执行。单条处理期限为 3 秒，默认关闭重启。容量按条数计算，还要限制单条消息大小和实例总数。按服务可承受的等待时间和实测处理速率选容量。

| 结果 | 是否可能已执行 | 调用方处理 |
| --- | --- | --- |
| `tell` 成功 | 仅确认入队，进程丢失时可能丢消息 | 需要结果就用 `ask`，需要恢复就先写持久记录 |
| `Full`、`Unavailable` | 未入队 | World 返回 `Busy`，限流或退避 |
| `Closed`、`InvalidTimeout` | 未入队 | World 返回 `Internal`，检查生命周期或超时配置 |
| `Timeout` | 可能 | World 返回 `Timeout`，先核对业务结果 |
| `Failed` | 可能 | World 返回 `Internal`，终止时也可能直接断开连接，按原业务键核对 |

`ask` 的期限覆盖排队和等待回包，独立于处理期限和 World 的 5 秒派发期限。出队时已超过期限或已取消的请求会跳过。开始执行后，调用方取消等待无法撤销副作用。处理期限是协作式的，阻塞线程或不让出执行权的 handler 可能拖住停服。

处理器返回错误、发生可展开的 panic 或执行超时都会使当前状态失效。首次初始化失败直接回滚启动。只有能从可信状态重建的服务才应配置 `RestartPolicy { max_restarts: 2, backoff: Duration::from_secs(1) }`。每次重建前固定等待，失败的工厂调用也消耗终身预算。重建期间拒绝新消息，丢弃旧队列并唤醒等待方。新实例沿用地址，不重放故障消息。停服会打断退避。预算耗尽后终止，交给宿主隔离和恢复。

## 默认异步 actor 的上线检查

1. 管理端口抓取 `/metrics`。指标前缀为 `liltwire_actor_`，仅以静态服务名区分，例如 `liltwire_actor_queued{actor="first_win"}`。名字限 1 至 64 个 ASCII 字母、数字、点、短横线或下划线，禁止使用玩家号作标签。
2. `ready`、`queued`、`in_flight` 表示可接收、等待数与执行中状态。`completed_total` 包含正常返回的业务拒绝。`full_total` 持续增长时先限流，结合 `ask_timeouts_total`、`handler_timeouts_total` 区分调用方等待超时与处理器超时。检查 `discarded_total`、`failures_total` 和 `restarts_total`，核对受影响的操作记录。
3. 运行上面的分离部署测试。重建时 World 拒绝新登录和后端接入，`/readyz` 返回 503，`/healthz` 仍返回 204。Gateway 在下一次探测更新状态，有多个后端时仍可由其他可用实例提供服务。已有连接调用正在重建的 actor 会收到 `Busy`。必需 actor 终止时 Server 停止监听并返回错误。自定义宿主应监听 `world.actor_exit()`。
4. 正常停服先排空连接，再倒序停止模块。每个托管 actor 有 4 秒排空时间，超时会请求中止并返回错误。为进程预留连接排空和各模块停服的总时间。对已提交但未收到回执的操作，核对原始收据与发件箱。上线前在目标环境演练进程崩溃、外部存储超时和多副本写入隔离。

## 本机压测

```sh
cargo +stable build --release --locked -p liltwire-actor --example actor_load
target/release/examples/actor_load 32 10000 64
target/release/examples/actor_load 32 10000 4
```

[驱动](examples/actor_load.rs)使用四个 Tokio 工作线程，每个发送方同时只有一个请求。参数依次为发送方数量、每人请求次数、队列容量。两轮均要求 `completed + full = 320000`、`queued = 0`，且处理顺序和回包逐条匹配。第一轮应无拒绝，第二轮拒绝数量受调度影响。速率和 P50/P95/P99 仅统计成功的内存请求。部署容量还需用真实载荷、网络和存储持续验证。

## 2026-12-25 Tellus 接入验证

在 Rust 1.100.1 上，默认依赖树不含 Tellus。开启特性后，原生信箱满、超时、根节点错误与 panic、启动取消、回滚、子树退出和回环管理端口测试通过。另在 CLI 生成的临时游戏中挂载了组队示例，并让测试客户端先投票再攻击。Linux arm64 Release 下单体及 Gateway/World 两种 Compose 部署都返回 HTTP 204，票数从 1 到 2，生命值从 100 降到 99、98。两个模式的 `parties` 根节点均处理 2 条消息，所有服务正常退出。本次只验证单机容器和本地 actor 树。

## 2026-12-24 本机验证范围

- 使用 Rust stable 1.100.1 验证了并发关闭与排空、请求取消、处理超时、panic、状态重建、启动回滚及重启预算耗尽。32 个发送方各提交 10,000 次请求，容量 64 时全部完成，容量 4 时观察到明确拒绝，两轮最终积压均为零。
- [分离部署测试](../liltwire-app/tests/framework.rs)通过本机 TCP 验证 actor 故障、拒绝新登录、恢复、指标与最终停服。[生成项目](../../tools/liltwire-cli/templates/deploy/DEPLOY.md)单独验证了默认 Room 游戏的 Linux arm64 容器构建、两种部署的探针与双人游玩。
- 工作区另外使用一次性 PostgreSQL 17、MySQL 8.4、Redis 8.12 单机和三节点集群验证存储、发件箱、会话及结算路径。奖励 actor 示例使用本地文件账本。这些测试没有覆盖远程 actor 投递、跨机网络分区、生产数据恢复、持久化掉电或长时间容量验收。
