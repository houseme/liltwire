# liltwire-gateway

[English](README.md) · [工作区中文说明](../../README.zh-CN.md) · [Workspace](../../README.md)

网关将游戏长连接转发给可信后端。每个网关管理一个服务池，为每个已注册的前端维护一条活动上游流和进程内绑定。独立会话可以保留前端连接并切换后端。共享同一模拟状态的玩家需要整房迁移并重新接入。

库提供[路由与交接](src/lib.rs)、[房间适配器](src/room.rs)和[本地诊断](src/admin.rs)。[可执行程序](src/main.rs)默认采用回环 TCP，可分别为玩家入口、World 上游、管理接口启用 TLS。注册表保存在内存中，宿主负责账号认证、持久化和故障恢复。

## 运行本机示例

所有命令都从**工作区根目录**执行，使用[工作区清单](../../Cargo.toml)要求的 stable Rust 工具链。以下命令只校验配置，不监听端口，也不连接后端。

```sh
cargo +stable run --locked -p liltwire-gateway -- check gateway.toml
cargo +stable run --locked -p liltwire-gateway -- check room.toml
```

### 迁移独立计数器

按顺序在四个终端分别执行一行。网关启动时就建立观察连接，请先等待两个后端开始监听。

```sh
cargo +stable run --locked -p liltwire-gateway --example counter_backend -- 127.0.0.1:7001
cargo +stable run --locked -p liltwire-gateway --example counter_backend -- 127.0.0.1:7002
cargo +stable run --locked -p liltwire-gateway -- serve gateway.toml
cargo +stable run --locked -p liltwire-gateway --example counter_client -- 127.0.0.1:7000 200
```

在[客户端](examples/counter_client.rs)持续计数时，对**第一个后端**按 Ctrl+C。[源端](examples/counter_backend.rs)通过观察连接请求迁移。确认网关输出 `stop confirmed`，客户端连续收到回复直到 200。待客户端退出后停止网关。[gateway.toml](../../gateway.toml) 只为 blue 配置了观察连接。测试结束后单独终止 green 演示进程，它的 Ctrl+C 处理逻辑会等待观察端。

### 共享同一房间

按顺序在三个终端分别执行一行。再次运行最后一行即可加入第二名玩家。

```sh
cargo +stable run --locked -p liltwire-gateway --example room_backend
cargo +stable run --locked -p liltwire-gateway -- serve room.toml
cargo +stable run --locked -p liltwire-gateway --example room_client
```

[room.toml](../../room.toml) 将 TCP 7100 和 WebSocket 7102 转到 7101 上的同一局[首领战](examples/room_backend.rs)。每个[客户端](examples/room_client.rs)每十步发送一个递增的小端 u64，回包依次包含 tick 和剩余生命值两个小端 u64。后端按连接忽略重复输入。首领初始生命值为 100，每个连接每步最多造成一次伤害。重启后端可开始新一局。此示例使用匿名连接。

## 灰度、金丝雀、蓝绿切流与 A/B 测试

[发布策略](src/rollout.rs)按新连接选择版本。账号模式先验证身份，用稳定的 `account_id` 选版本，再在授权的区域、区服和业务路由内选择健康且有容量的实例。目标组不可用时拒绝接入，不跨版本重试。固定步长房间仍以权威归属为准。

### 选择一部分玩家

在开启 `liltwire-app/adapters` 的宿主中，用 `Server::gateway_with_routes` 绑定两个版本的后端，两个版本都要在相应的 `WorldRoutes` 组内。下面的 TOML 可直接反序列化成 `liltwire_gateway::rollout::Rollout`。示例仅让账号 42 和 73 试用绿色版本，账号 7 固定在蓝色版本。

```toml
experiment = "combat-v2"
by = "account"
stable = ["blue"]
candidate = ["green"]
candidate_bps = 0
include_accounts = [42, 73]
exclude_accounts = [7]
```

名单由服务端维护，使用非零账号 ID，两组不得重叠，合计最多 65,536 个。避免向日志和指标写入名单。其余账号按实验名和账号 ID 稳定分入 10,000 个桶，同一实验在不同网关、角色和连接间保持一致。修改实验名会重新分组。名单优先于比例。比例是账号抽样目标，活跃连接数和请求数可能不同。

假设初始路由版本为 1。以下各步独立执行，两步间观察错误率、时延、容量和业务结果。网关返回下一版号，并拒绝过期操作。

```rust
use liltwire_app::gateway::rollout::Variant;

let (server, control) = server.with_account_rollout(policy)?;
// 将 server 交给 run_until，宿主保留 control。
let rev = control.set_share(1, 500)?;                // 5% 金丝雀
let rev = control.set_share(rev, 5000)?;             // 50% A/B
let rev = control.cutover(rev, Variant::Candidate)?; // 全量切绿，清空两份名单
let rev = control.cutover(rev, Variant::Stable)?;    // 需要回滚时切蓝
```

- 签发进程内票据前，用 `control.resolve_account(Some(key), account_id, None)` 选定后端。通过 `GatewayAdapters::new_with_issuer` 校验完整首帧并从可信状态返回签发方。新登录只允许匹配分组的签发方。已验证的重连回原签发方，仍受路由、健康和容量约束。共享验证器可用 `GatewayAdapters::new`，此时重连也按当前规则选择。禁止用客户端自报的账号或后端名做决策。
- `set_share` 保留名单。`replace_rollout` 可替换名单和整个策略。`cutover` 清空名单，回滚到历史名单时用更高版本重新发布保存的策略。进程内变更不会写回文件或自动同步其他副本。由可信控制面保存策略、分发版本并核对各实例。自动刷新发现源与应用层手动版本控制不能同时启用。
- 用 `GatewayAdapters::subscribe_sessions` 监听 `Authenticated`，从 `GatewayEvent.rollout` 获取新登录时的路由版本和分组。重连不重复计入，关闭事件也不要重复计数。事件流可能滞后，正式实验要由业务层持久化曝光并按账号去重。

### 多副本共享账号策略

固定拓扑的应用网关可使用 [RolloutStore](../liltwire-app/src/rollout.rs) 按预期版本发布，启动先读持久记录，运行时独立轮询。每次读取验证完整策略。更新失败时保留上次有效值，超过陈旧期限后封停准入。共享模式只通过存储端修改策略，手动命令只改变当前进程。详见[发布步骤和恢复条件](../../docs/zh/production-readiness.md)。

应用网关按路由版本探测。在每个非空服务作用域中，所有启用的版本均需有健康、可接入且响应的 World。名单单独启用的版本也会参与探测。发布前的成功结果不能证明新版本就绪。未启用灰度时仍只需一个可接入的响应实例。

### 独立网关按连接切流

独立程序没有账号验证器。取消 [gateway.toml](../../gateway.toml) 中 `[rollout]` 段的注释，保留 `by = "connection"`。每次新连接独立抽样，重连可能换组。静态模式每组一个后端，开启发现后支持组内按容量分配。按上面的计数器示例启动两个后端与网关，然后依次在网关标准输入执行。

```text
rollout
split 1 5000
cutover 2 candidate
backends
cutover 3 stable
```

查看 `liltwire_gateway_route_revision`、`liltwire_gateway_rollout_candidate_bps` 和各实例的 `liltwire_gateway_backend_admitted_sessions_total` 增量。最后一项包含等待确认和失败的 Attach。启用策略后 `target` 仍显示基础配置，实际新流量以 `rollout` 和 `eligible` 为准。文件重载要保留发布段并提高 `routes.revision`，一次性发布后端、健康名单和分流规则。

**保留回滚窗口。** 切流仅影响后续准入。先保留旧实例及重连所需的状态。确认无需回滚后，独立且支持迁移的会话可执行 `drain blue green`，该操作永久封停源端。两侧都在接收流量时禁止跨版本迁移。已固定归属的会话拒绝单独迁移，共享房间需要整房迁移。

```sh
cargo +stable test --locked -p liltwire-gateway --test rollout
cargo +stable test --locked -p liltwire-gateway --test handoff rollout_cutover
cargo +stable test --locked -p liltwire-app --features adapters --test scoped_gateway account_canary
```

最后一条[双 World 测试](../liltwire-app/tests/scoped_gateway.rs)使用真实回环连接，核对指定账号、错发票据、全量切换、回滚、重连与曝光事件。

## 配置准入和路由

| 设置 | 行为 |
| --- | --- |
| `listen`、`[transports]` | 主入口使用长度帧 TCP。可选 UDP、二进制 WebSocket、QUIC 和 WebTransport。同类套接字需使用不同端点。未设置 `[tls]` 时只允许回环地址，QUIC 和 WebTransport 在 `[transports]` 配置 `cert` 和 `key`。浏览器使用 WebSocket 或 WebTransport 时应配置准确的 `origin`。 |
| `[limits]` | 所有前端共享 `max_sessions`，默认 5,000，包含等待后端确认的连接。可选正整数 `messages_per_second` 和 `bytes_per_second` 按会话允许一秒突发。首次超限即断开，超额输入不会转发。迁移保留限速预算。 |
| `[routes]` | `service` 标识服务池。重载时须递增 `revision`。静态路由使用 `target`。每个 `[routes.backends.NAME]` 都需要独立的 `addr` 和正整数 `capacity`。 |
| `[routes]` 下的 `window_ms`、`max_pause_ms`、`parallelism` | 分别限制单次或批量迁移总时长、冻结到激活的时长和一批迁移的并发数。暂停上限不得超过总时限。这些配置只表达预算，实际延迟需测量。 |
| `[discovery]` | 仅用于可互换实例。每次提供完整的 `healthy` 名单，空名单暂停准入。按已占槽位与容量之比从小到大选择实例，平局轮转。默认连续三次暂时性 Attach 故障会熔断 5,000 毫秒，可调整 `failure_threshold` 和 `cooldown_ms`。应用明确拒绝不计入传输故障。 |
| `[watch]` | 启动时为每对源端和目标端映射建立专用观察连接。观察连接失败需要人工处理。 |
| `shutdown_timeout_secs` | 网关收到 Ctrl+C 后关闭准入，等待所有前端退出。配置正整数后，超时会取消剩余会话并返回错误。省略时持续等待。 |

[UDP 适配器](src/frontends.rs)按对端地址建立临时会话，接收 1 至 1,200 字节的包，过载时丢包，空闲 30 秒后回收。UDP 地址不能证明玩家身份。禁止在未受保护的连接上传送凭据或票据。

### 管理命令

在网关标准输入中执行。只读查询写入标准错误，单次和批量迁移异步执行。

| 命令 | 作用 |
| --- | --- |
| `status` | 查看路由版本、配置目标和当前会话绑定。迁移前从这里读取会话 ID 和代次。 |
| `stats` | 查看进程计数器和准入状态。转发计数表示消息已进入下一跳队列，不代表客户端已经收到。 |
| `backends`、`backends blue` | 按名称排序查看所有实例，或精确查询一个名称。未知名称返回错误。查询不会触发探测。 |
| `rollout`、`split REV BPS`、`cutover REV stable|candidate` | 查看发布策略、调整万分比或全量切换新连接。修改时指定当前版本。 |
| `reload-tls` | 从原路径重新加载证书、私钥和受信根，供新连接使用。详见[换证步骤](#gateway-tls-与-mtls)。 |
| `reload` | 重读同一文件。允许更新路由、分流和已开启的发现策略。服务名和已有后端定义保持不变。地址或容量变化时需使用新实例名。其他设置需要重启。更新无效时保留原版本。 |
| `move 1 1 green` | 迁移会话 1 的第 1 代，请替换为实际绑定。过期代次会被拒绝。 |
| `drain blue green` | 封停 blue 的新准入，必要时调整静态目标，迁移现有会话。单独执行此命令不会给后端下发停机许可。 |

[后端统计](src/discovery.rs)在静态模式下显示 `route=target|standby`，在发现模式下显示 `route=healthy|unhealthy`。`occupied` 包含待确认的 Attach 和迁移预留。`free` 为容量减去已占槽位。普通未指定后端的新连接能否准入，查看 `eligible`。即使仍有空位，全局上限、`sealed` 封停、`uncertain` 归属不明或熔断也会阻止准入。冷却后的 `half_open` 允许一次试探性 Attach，`probing` 表示试探正在进行。静态模式显示 `disabled`。失败和熔断次数在进程内累计。

## 嵌入宿主

1. 使用 `Config::parse` 解析独立路由表，或从启动配置反序列化嵌套的 `routes`。通过 `Gateway::new`、`with_limits` 或 `with_discovery` 创建网关。克隆共享同一个注册表。
2. 将已准入的 `TcpSession` 传给 `serve_session`，或将有界消息通道传给 `serve_messages`。加入特定房间时，可信宿主先查询归属，再把 `Placement { backend, revision }` 交给 `serve_session_on` 或 `serve_messages_on`。指定路由无效时直接失败，后端仍需校验房间租约。
3. 可信后端可用 `room::serve` 发送公共快照，用 [`authenticated::serve`](src/authenticated.rs) 在认证后发送公共快照，或用 `serve_with_view` 按玩家生成下行数据。视图回调接收已验证的玩家 ID 和不可变快照。返回 `Ok(Some(bytes))` 发送完整非空视图，返回 `Ok(None)` 跳过本次更新。生成视图出错会关闭该连接。慢订阅者可能跳过中间 tick。需要逐条确认的交易应使用单独的可靠通道。
4. 自定义命令服务可使用 `authenticated::handshake` 获取[玩家会话](src/identity.rs)和应答字节。连接期间应持有该句柄。宿主校验凭据、房间成员资格并提供最后**已应用**的序号。回调应快速执行，避免阻塞。

认证业务协议的整数都使用小端编码，以下负载封装在上游 `Data` 消息内。

| 消息 | 布局 |
| --- | --- |
| 首包登录 | `0x01`，随后是 1 至 4,096 字节凭据 |
| 首包重连 | `0x02`、玩家号 u64、32 字节票据 |
| 成功应答 | `0x81`，随后是玩家号、房间号、连接代次、最后接纳序号四个 u64，再附 32 字节新票据 |
| 后续输入 | 正整数序号 u64、非零操作码 u16、业务负载 |

成功重连会轮换票据并撤销旧连接的写入资格。断线玩家在宽限期内仍占用注册表容量。应妥善保管票据，重连同一注册表和房间。序号允许跳跃，重复或过期输入会被忽略。成功入队后推进**已接纳**序号。已应用进度应随游戏状态保存，进程重启或整房迁移后需重新认证。

### 签发进程内登录票据

除凭据回调外，宿主也可以通过 [票据注册表](src/identity/tickets.rs)登录。调用 `SessionRegistry::ticketed(max_players, grace, policy)` 为一个非零区域和区服创建注册表。此模式禁用凭据回调，签发方和接入方必须共享同一注册表。待使用的登录票据和已占用的玩家席位分别受 `max_players` 限制，断线宽限期内的席位也占用名额。

1. 校验账号、角色归属、作用域和房间成员资格后，调用 `issue_login(identity, room, last_applied)`，经受保护的通道传送 `LoginTicket::as_bytes` 返回的 32 字节。`Identity.user_id` 标识本区服中的角色。
2. 调用 `login_ticket(bytes, room)` 一次性兑换登录票据。准入被拒绝后，仍有效的票据可在原期限内重试。默认 `DuplicateLogin::RejectNew` 拒绝替换在线连接，断线后允许同一账号凭新授权取回原房间内的角色席位。`KickExisting` 还允许替换在线连接。两种模式都拒绝账号代次回退，并保留较高的输入序号。
3. 登录票据默认有效 60 秒，独立的重连凭据默认有效 1,800 秒。两项策略均要求 1 至 3,600 的整秒数。断线宽限期最迟在重连凭据过期时结束。在线会话可以在到期前调用 `renew_ticket`，将轮换后的 `ticket()` 返回客户端。重连凭据到期不会主动关闭在线会话。
4. 使用 `revoke_before(account_id, generation)` 移除较旧的授权和席位，通过 `PlayerSession::revoked()` 等待会话被替换或撤销。宿主负责持久化账号最低有效代次，并在重启接入前恢复。该代次与玩家连接代次、网关绑定代次各自独立。参见[票据测试](tests/tickets.rs)。

### 按区域、区服和业务路由限制准入

[作用域路由接口](src/routing.rs)供宿主通过库接入，独立程序使用普通路由。宿主验证玩家身份后授权 `RouteKey { region_id, realm_id, route }`，区域和区服 ID 都必须非零。`WorldRoutes` 将每个键映射到一组已配置的后端名称。用 `Gateway::with_routes` 创建服务池，随后调用 `serve_session_for` 或 `serve_messages_for`。这个服务池拒绝不带路由键的入口。

| 查询条件 | 处理结果 |
| --- | --- |
| 存在精确匹配的组 | 从组内选择符合健康名单、熔断状态和可用容量要求的后端。空组明确暂停该路由。无可用实例时返回 `WouldBlock`，不会转向默认组。 |
| 路由键不存在 | 只在同一区域、同一区服尝试路由 0。两个组都不存在时返回 `NotFound`。 |
| 宿主提供 `Some(Placement)` | 必须匹配当前版本和选定组内的指定归属。版本过期或归属不在组内时返回 `InvalidInput`。 |

宿主通过 `reload_routes` 一次提交更新版本的配置、健康名单和完整路由表。现有连接保留原绑定。未固定归属的会话在迁移提交时重新校验路由。批量迁移会在封停前拒绝固定归属或跨组的迁移。标记为 `eligible` 的后端可能属于其他组。网关仅在准入时选择上游流，业务命令不会携带网关注入的路由键。游戏服仍需验证成员资格、允许的命令和当前归属。参见[路由测试](tests/routing.rs)。

### 使用票据前检查路由

身份验证后，在分区网关调用 `Gateway::check_route(key)`。找不到路由组时返回 `NotFound`，组不可用或网关满载时返回 `WouldBlock`，未配置分区路由时返回 `InvalidInput`。这次[预检](src/routing.rs)不占用容量，也不触发熔断试探。[应用网关](../liltwire-app/src/infrastructure.rs) 在预留防重放键前执行预检。正式准入会再次检查实时策略，预检成功无法保证届时仍有空位。

## 交接和失败处理

[上游协议](src/wire.rs)依次包含四字节小端总长度、`LWG\x01`、一字节消息类型和相应负载。完整帧上限为 262,144 字节。客户端只发送应用数据。

1. `Attach → Attached` 建立转发。`Reserve → Ready` 预留目标端资源，源端继续服务。
2. `Freeze → Snapshot` 划定源端输出边界。此前的回包按序进入原前端队列。目标通过 `Restore → Restored` 暂存状态。
3. 网关先提交新的绑定代次，再执行 `Activate → Active`。等待源端 `Release → Released` 时，网关可继续向新归属转发。
4. 观察连接使用 `Watch → Drain → SafeToStop → StopAccepted`。重复退役沿用首次期限。一批中某条迁移失败时，已经完成的迁移仍然生效。

[提交前](src/session.rs)恢复失败会尝试 `Resume → Resumed`。提交后激活结果未知时，网关关闭受影响的会话并隔离两个实例。丢失释放确认时，活动目标继续服务，源端无法获准停机。重试前应先核对绑定和实际归属。共享房间拒绝单玩家冻结。请使用[整房迁移](../liltwire-cluster/src/transfer.rs)，提供完整存档，重新查询归属并验证玩家身份。

## 诊断与验证

在所有 TOML 表之前设置顶层 `metrics = "127.0.0.1:7090"`，然后重启。[HTTP 监听器](src/metrics.rs)只接受 GET 请求。`/healthz` 返回 204。`/readyz` 在准入开放时返回 204，关闭后返回 503，与后端健康状态相互独立。`/metrics` 汇总网关和运行时计数。`/observability.pb` 需要运行时已初始化。其他方法和路径返回 404。

`serve` 会初始化[进程诊断](../liltwire-observability/src/lib.rs)，默认向标准输出记录 INFO 日志。可按需配置 `LILTWIRE_LOG_LEVEL` 或 `LILTWIRE_LOG_DIR`。远程导出需要同时启用 `otlp` 特性并配置 `LILTWIRE_OTLP_ENDPOINT`。性能采样需要受支持的 Linux 或 macOS 目标、`profiling` 特性和 `LILTWIRE_PYROSCOPE_URL`。本地测试无需启用远程导出或采样。

```sh
cargo +stable test --locked -p liltwire-gateway
cargo +stable test --locked -p liltwire-gateway --test authenticated --test player_views --test handoff
cargo +stable run --locked -p liltwire-gateway --example gateway_load -- 32 300 3000
cargo +stable rustdoc --locked -p liltwire-gateway --lib -- -D missing_docs -D warnings
```

测试需要回环套接字。[负载检查](examples/gateway_load.rs)使用 32 个本地客户端，每阶段各发 300 个请求，单次回复超时为 3,000 毫秒，检查迁移前、中、后的计数连续性。跨主机行为、故障恢复和持续负载能力仍需单独验证。

## Gateway TLS 与 mTLS

在[示例配置](../../gateway.toml)中按需启用下列顶层表。所有新增表的文件路径相对 TOML 所在目录解析。证书使用 PEM，叶证书在前，随后是中间证书。私钥文件只放一把匹配的未加密私钥，限制读取权限。根证书包不能为空。

| 方向 | 字段和作用 |
| --- | --- |
| 玩家 → Gateway `[tls]` | `cert`、`key` 为服务端身份。省略 `client_ca` 时使用单向 TLS，加上它则要求每个客户端提交受信证书。主 TCP 只接受 TLS 1.3，`transports.websocket` 自动使用 WSS，QUIC 和 WebTransport 共享策略。禁用原始 UDP，移除旧的 `transports.cert/key`。浏览器仍需通过 Origin 检查 |
| Gateway → World `[backend_tls]` | `ca` 验证服务端，`server_name` 匹配证书 SAN，与实际拨号地址分开。mTLS 同时设置 `cert` 和 `key`，并在 World 端设置 Gateway 的客户端 CA。所有后端共用预期服务名和信任根，探测、接入、交接与下线控制均使用相同策略 |
| 运维 → 管理接口 `[admin_tls]` | 先配置顶层 `metrics` 回环地址。必须设置 `cert`、`key`、`client_ca`。健康检查、就绪和指标请求改用 HTTPS 并携带运维证书。控制命令仍从标准输入读取 |

三个方向独立启用。只有配置对应 TLS 的入口和上游可使用非回环地址。示例计数器后端使用明文，启用上游 TLS 前先替换为受保护的 World。分别使用玩家、节点、运维信任根，避免不同角色的证书互通。mTLS 校验由 [rustls](https://docs.rs/rustls/latest/rustls/server/struct.WebPkiClientVerifier.html) 执行，业务还要核对账号、票据和权限。

1. 在仓库根目录执行 `cargo +stable run --locked -p liltwire-gateway -- check gateway.toml`，校验文件、密钥配对和端口约束。再用 `serve gateway.toml` 启动。实际连接时还会检查对端的证书链、服务名和有效期。
2. 换证前先部署同时信任新旧 CA 的信任包。在相同路径替换材料，再在运行中的进程输入 `reload-tls`。加载或配对失败会保留旧配置。该命令不发布路由，`reload` 也不会换证。QUIC 和 WebTransport 在原 UDP 地址更新证书和客户端信任根，已建立的会话继续有效。旧版 `transports.cert/key` 也可在原路径轮换。更改路径、监听地址或认证模式需要重启。
3. 用新身份逐条验证访问和就绪。已建立的会话及控制连接沿用旧身份，排空后再移除旧 CA。主 TCP 换证时会取消尚未完成的握手。测试覆盖[独立进程、迁移、证书和节点绑定](tests/tls.rs)及[上游切换](tests/handoff.rs)。

库接入使用 [`ServerTls`、`ClientTls`](src/tls.rs)。应用使用 `Server::with_tls`、`Server::with_backend_tls` 和 `Server::with_admin_tls`。自定义服务可用 `Gateway::set_backend_tls` 更新拨号策略，使用 `TlsListener` 接入 `World::serve_backend`。
