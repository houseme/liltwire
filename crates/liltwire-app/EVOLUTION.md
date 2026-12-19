# 游戏框架集成与验证

各组件都可单独使用。新应用从 [快速开始](README.zh-CN.md) 进入。下列示例均在仓库根目录执行。

## 选择运行方式与检查就绪状态

三种方式复用同一套 [World 路由和命令处理器](src/world.rs)。下表对照 Elura 的部署步骤，实际 API 和协议以 Liltwire 为准。内置 [Server](src/server.rs) 只绑定回环地址，跨主机部署需由宿主提供受保护的链路和服务身份验证。

| 部署参考 | Liltwire 入口 | 什么时候可以接入 |
| --- | --- | --- |
| [单体](https://elura.rustyspottedcat.dev/zh/guide/manual-monolith) | `Server::monolith` | 模块启动完成后直接向 World 派发命令。无需 World 监听端口或服务发现 |
| [分离](https://elura.rustyspottedcat.dev/zh/guide/manual-setup) | `Server::world` 和 `Server::gateway`，也可用 `gateway_with_source` 加载 DNS 或文件快照 | 网关要在当前路由版本下探测到可接入且响应协议的 World。指定业务路由时，只有该区服未配置该路由才回退到默认组。显式空组暂停接入 |
| [分布式](https://elura.rustyspottedcat.dev/zh/guide/manual-distributed) | `with_registrar`、`gateway_with_discovery` 和 [GatewayAdapters](src/infrastructure.rs) | 先注册 World，再启动依赖该目录的网关。首次发现为空会返回 `NotFound`。启动后成功发现空集合会暂停新接入，已有连接保留原归属 |

配置注册器的 World 在等待首份有效租约时，`/healthz` 返回 204，`/readyz` 返回 503，暂不处理上游连接。注册 TTL 按整毫秒设置，最长一天。续租间隔至少 1 毫秒且不超过 TTL 的一半。续租失败会停止服务。正常停服时应等待 `run_until` 返回以完成注销。网关在线租约独立配置，续租间隔须小于在线租约 TTL。

使用网关适配器时，首帧验证、上游连接、在线准入和欢迎应答共用五秒登录期限。网关先检查目标和容量，再预留防重放记录。收到 World 的 `Attached` 后才允许替换旧在线租约。此时 World 还没有收到玩家凭据。接入失败且确定未转交登录帧时，可按本次连接标识释放预留。目录写入结果不明或登录已转发且应答丢失时保留预留，先核对权威状态。共享目录不会复制进程内的票据和房间状态。

### 回归与性能对照

以下命令分别覆盖启动和就绪、跨网关会话、路由选择、整房归属检查以及 TCP 切换。对比性能时使用相同的 release 构建条件和参数，先预热，再交替执行改前与改后版本。检查每阶段的错误、超时、消息连续性和最终连接数，基线波动较大时应重新测量。

```sh
cargo +stable test --locked -p liltwire-app --features adapters --test framework --test adapters
cargo +stable test --locked -p liltwire-gateway --test routing
cargo +stable run --locked --release -p liltwire-cluster --example directory_load
cargo +stable run --locked --release -p liltwire-gateway --example gateway_load -- 32 1500 3000
```

如有一次性测试库，分别用 `LILTWIRE_TEST_REDIS` 和 `LILTWIRE_TEST_REDIS_CLUSTER` 指定单机 URL 和逗号分隔的集群种子 URL。前一条测试使用 Redis 完成注册、发现、在线续租、票据预留和消息推送，后一条验证跨网关替换与定向推送。

```sh
cargo +stable test --locked -p liltwire-app --features redis --test adapters -- --ignored --exact redis_registration_admission_push_and_cleanup
cargo +stable test --locked -p liltwire-app --features redis --test adapters -- --ignored --exact redis_cluster_kicks_and_pushes_across_gateways
```

## P0 · 业务一致性

### 玩家、场景与生命周期

[Scenes](../liltwire-game/src/scene.rs) 维护有上限的场景目录。创建等待区后，按玩家号加入，全部在线成员准备且人数达到门槛才能开始。场景用逻辑 tick 计算离线保留期，宿主需要在模拟步推进时调用 advance_to。请在操作时传入完整 Seat。转场和重连都会产生新代次，旧的移动、离开和断线通知必须丢弃。目标满员时玩家仍留在原场景。单目录内的转场与跨节点迁移是两个不同操作。

在 [模块](src/middleware.rs) 中通过 routes.lifecycle 安装钩子，或在 WorldBuilder 上使用 lifecycle。World 和单进程 Server 在接入前按注册顺序启动模块，失败时逆序撤销已经启动的部分。正常退出先停止接入，再排空连接并逆序停服。启动失败的钩子须自行清理本次未完成的工作。服务由宿主直接嵌入时，注册钩子的 World 要显式 start 和 stop。不要直接丢弃正在运行的服务 future，使用 run_until 的停止信号以保证清理。

connected 和 disconnected 通知不能阻塞，要分别校验连接代次及场景座位代次。连接接管不会使旧任务的释放误删新连接。每条命令依次经过 guard、全局中间件、路由中间件、类型化处理器，结果逆序返回。中间件只能调用一次 next.run，也可直接拒绝请求。整条链共享五秒期限。各个模块的启停钩子分别有五秒期限。

### 事务与动态规则

[Ledger](../liltwire-game/src/transaction.rs) 在同一账本的文件锁内核对版本，一次原子发布多键变更、幂等收据和可选事件。先 read，执行 commit 时传入受信宿主分配的递增操作号和期望版本。失败重试必须使用原参数。收据过期的旧号永久拒绝。接收方按账本和事件号去重，完成后再 ack。跨账本、外部消息系统与数据库不共享这一事务。文件操作应放在 spawn_blocking 内。不要把网络序号直接当作永久操作号。

[ConfigCenter](src/config.rs) 将一份完整的类型化规则作为不可变快照发布。每步只读取一次，持有该版本直到结算结束。支持主动发布、订阅和文件轮询。示例使用 rules.toml，顶层 revision 为正整数，values.damage 在 1 到 100 之间。每次修改都要提高版本号，用临时文件原子替换。单文件不超过 256 KiB，读操作限时三秒。读取失败、解析失败、业务校验失败、同版不同内容和旧版本均保留上一次生效的值。重启后需要可信来源提供最新版本，监听端口和容量仍由启动配置管理。

```sh
cargo run --locked -p liltwire-game --example scenes
cargo run --locked -p liltwire-app --example reward
cargo test --locked -p liltwire-game --test transaction --test scene
cargo test --locked -p liltwire-app --test middleware --test config
```

## P1 · 开发工具、网络同步与服务发现

在生成的游戏目录中运行以下命令。CLI 可用仓库根目录的 `cargo install --locked --path tools/liltwire-cli` 安装。

```sh
liltwire module inventory --dir .
liltwire route inventory.list_items --id 100 --dir . --dry-run
liltwire route inventory.list_items --id 100 --dir .
cargo test
```

模块首次添加路由时才挂载。路由 ID 是非零 u16，生成的代码在 src/inventory 下。生成器检查静态声明、标记和文件冲突，保护已存在的实现。动态声明仍需通过 World 构建检查。

[同步组件](../liltwire-game/src/netcode.rs) 使用玩家已经应用的 tick 作为差量基准。History 保存有界的游戏状态，基准过期时发全量。Replica 收到不匹配的增量会返回 NeedFull 并保留原状态。Prediction 使用权威状态和已应用输入序号修正本地位置，再重演未确认的操作。服务端命中判断用另一份权威历史，只允许已验证的发射时间和精确样本。历史窗口无法替代延迟测量；客户端时钟和目标不能直接作为可信输入。每个可见范围需独立生成快照，限制包长和解码后的实体数。

```sh
cargo run --locked -p liltwire-game --example netcode
cargo test --locked -p liltwire-game --test netcode
cargo test --locked -p liltwire-providers --all-features
```

[服务发现](../liltwire-providers/README.zh-CN.md) 支持文件、SQLite、Redis、PostgreSQL 和 MySQL 协议的完整快照。默认静态路由保持不变。开发网关可通过 Server::gateway_with_source 启动，也可在生成的分离项目中设置 `LILTWIRE_DISCOVERY=discovery.toml cargo run --bin gateway`。使用[示例配置](../liltwire-providers/examples/discovery.toml)时，按 game.toml 替换后端地址，默认 World 为 127.0.0.1:18000，并只保留实际需要的实例。开发模式仅允许最多 64 个独立回环后端。

只有更高版本才能安装新策略，空健康集合暂停新接入，已有连接不自动迁移。探针验证是否至少有一个符合准入条件且可响应的 World。自动均衡只能用于可互换的服务。独立状态的房间需要由可信目录确定唯一后端，不能使用普通轮转分流。

## P2 · 分区与部署

[Realm](../liltwire-cluster/src/realm.rs) 以高 32 位区号、低 32 位本地编号形成全局键。每个区有独立的 World 名册、容量、租约和邮箱，成员关系由宿主在受保护的链路上验证。使用 WorldClient::lookup 获取路由，把后端名称和网关当前配置版本交给 Gateway::serve_session_on。房间代次与网关配置版本不可混用。

[Authority](src/authority.rs) 绑定一个 WorldClient 和该节点的房间归属。使用 authority.world 创建构建器，启动和执行命令前都会向协调器核验归属。迁移窗口返回 Busy，旧归属返回 Stale。每条命令需额外一次目录 RPC。单房节点可以让停止信号同时等待 maintain 和 Ctrl+C，心跳周期小于租约时长的三分之一。共享节点连接的多房服应统一续约，并在失联时停掉关联房间。不要在同一连接上并发取消 RPC。业务写入仍需在持久化提交点核对 epoch，协调器不提供多副本共识。

```sh
cargo run --locked -p liltwire-cluster --example realms
cargo test --locked -p liltwire-app --test realm_world
cargo run --locked -p liltwire-cluster --example cluster_match
```

生成项目随附 Dockerfile、Compose、Kubernetes 和 [DEPLOY.md](../../tools/liltwire-cli/templates/deploy/DEPLOY.md)。默认使用单副本、回环网络和只读凭据挂载。容器部署示例用于验证进程组织和探针，不会自动完成跨主机部署、负载均衡或有状态服务高可用。
