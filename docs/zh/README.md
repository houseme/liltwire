# Liltwire 核心实现与接入指南

[English](../en/README.md) · [仓库首页](../../README.zh-CN.md) · [开发路线图](../../ROADMAP.md) · [系统回归](regression.md)

[开发者指南](developer-guide.md) · [小规格 Spot 实机验证](spot-validation.md) · [五类模拟与真实验收](simulation.md)

[Gateway TLS 与双向认证实战](gateway-tls.md) · [上线检查、告警与故障恢复](operations.md)

[快速开发实战指南](quick-development.md) · [使用框架开发游戏](user-guide.md) · [参与框架开发](contributing.md)

两名玩家排队进入同一局，如何让他们看见不同的目标，同时只收到自己的背包数据？本文沿着这条路径说明匹配、连接、房间和跨服归属如何配合。运行命令时请使用仓库根目录和 [Rust stable](../../rust-toolchain.toml)。

| 接入目标 | 入口 | 可复现的行为 |
| --- | --- | --- |
| 限制排队时长 | [`Lobby::enqueue_with_timeout`](../../crates/liltwire-game/src/lobby.rs) | 到达截止时间的玩家不再参与匹配，空出的名额可立即复用 |
| 监督异步服务 | [`Routes::actor`](../../crates/liltwire-app/src/world/actors.rs) 和 [actor 运行指南](../../crates/liltwire-actor/README.zh-CN.md) | 重建时拒绝新工作，更新 World 与 Gateway 就绪状态，耗尽重启预算后停服 |
| 托管原生 Tellus 树 | [`Routes::tellus`](../../crates/liltwire-app/src/world/actors.rs) 和 [组队投票](../../crates/liltwire-app/examples/tellus_party.rs) | 开启 `tellus` 后按可信队伍 ID 创建子 actor，World 等待根节点启动并在停服时等待子树退出 |
| 按玩家下发状态 | [`authenticated::serve_with_view`](../../crates/liltwire-gateway/src/authenticated.rs) | 同一份房间快照可以生成不同的视野和私有数据 |
| 检查后端容量 | [`backends [NAME]`](../../crates/liltwire-gateway/src/main.rs) 和 [`Gateway::backend_stats`](../../crates/liltwire-gateway/src/discovery.rs) | 区分尚有空位、可接收新连接、正在熔断和已封停 |
| 按账号灰度与切流 | [发布策略](../../crates/liltwire-gateway/src/rollout.rs) 和 [双 World 测试](../../crates/liltwire-app/tests/scoped_gateway.rs) | 指定账号或按比例放量，核对新登录分组、重连归属和回滚 |

## 会话、路由与实现范围

对照 Elura 的[架构](https://elura.rustyspottedcat.dev/zh/concepts/architecture)、[会话与路由](https://elura.rustyspottedcat.dev/zh/concepts/sessions-and-routing)和[开发指南](https://elura.rustyspottedcat.dev/zh/guides/)，以下按实际调用路径列出 Liltwire 的实现和接入条件。Liltwire 沿用自己的帧格式、非零 `u16` 命令号和 Postcard 消息。Elura 的 ELR2、Protobuf 命令和 C++、C# SDK 不能直接接入。

| 目标 | 可用路径 | 接入条件与缺口 |
| --- | --- | --- |
| 登录与重连 | [票据注册表](../../crates/liltwire-gateway/src/identity/tickets.rs)绑定账户、区域、区服、角色和账户代次。登录、重连和在线续票分别校验用途与期限 | 通过 `World::ticketed` 启用。随机票据由签发方保存摘要。重启后须重新登录，并从可信存储恢复账户最低代次。尚无内置 HTTP Access/Refresh Token 服务 |
| 在线人数、重复登录和推送 | [GatewayAdapters](../../crates/liltwire-app/src/infrastructure.rs) 可配置租约、容量、防重放、推送和踢出。[在线目录](../../crates/liltwire-adapters/src/online.rs)分别统计连接和去重角色 | 多网关需要共享目录、防重放存储和消息通道。目录可允许多连接，单个 World 仍只为每个角色保留一个写入者。关闭事件可能来自旧连接，需按代次对账 |
| 分区选服与房间归属 | [路由表](../../crates/liltwire-gateway/src/routing.rs)先查同区域同区服的具体路由，缺项才查路由 0。[Authority](../../crates/liltwire-app/src/authority.rs) 在命令执行前核对房间租约 | 每条连接固定一个上游，不能按每条业务命令切换服务池。显式空组、不可用组和指定归属失败都拒绝准入。数据库提交仍须校验房间 epoch |
| 实时模拟 | [输入流](../../crates/liltwire-game/src/netcode/input.rs)、[固定步长](../../crates/liltwire-game/src/simulation.rs)、[观测视图](../../crates/liltwire-game/src/netcode.rs)、[插值和预测实体](../../crates/liltwire-game/src/netcode/presentation.rs)、[弱网模拟](../../crates/liltwire-game/src/net_sim.rs) 可独立组合 | 输入 ACK 只确认收到。宿主按目标 tick 调度，按实际执行进度纠正预测。单帧副本缺少基线时请求全量。[BufferedReplica](../../crates/liltwire-game/src/netcode/buffered.rs) 可按基线缓存并连续应用乱序增量，等待超时由宿主触发全量刷新 |
| 运维与部署 | [探针和指标](../../crates/liltwire-app/src/server.rs)、[服务发现与注册](../../crates/liltwire-adapters/src/discovery.rs)、[部署模板](../../tools/liltwire-cli/templates/deploy/DEPLOY.md) | 开发入口仅监听回环。生产还需保护 Gateway 到 World 的链路、隔离管理端口并演练跨机故障。业务 HTTP 路由和可审计的管理写操作由宿主接入 |

### 让同一角色号进入不同区服

1. 登录服务验证身份、角色归属和房间成员资格。用 `World::issue_login` 签发短期授权。使用集群目录时，`Authority::ticketed_world` 会拒绝与房间区服不一致的策略。
2. 启用 `liltwire-app/adapters`。通过 `Server::gateway_with_routes` 绑定固定路由快照、入口业务路由号和验证器。验证器可以调用签发方的 `World::verify_ticket` 检查完整首帧。跨进程时宿主需提供受保护的查询通道。只有验证成功的身份才能决定区域与区服，客户端不传后端名。
3. 网关在预留防重放记录前检查路由，在真正接入时再次核对容量和健康状态。World 复核原票据并在准入时消费。进程内票据应指向唯一签发方。共享防重放记录不能把票据或游戏状态复制给另一台 World。
4. 在客户端主动安排 `heartbeat` 和 `renew_ticket`。默认票据模式空闲期限为 90 秒，登录与重连票据分别有效 60 秒和 1,800 秒。续票不改变写入者代次或输入序号。重连要核对同一玩家和房间、更高的连接代次及不回退的接纳序号。换房需重新登录。

[双区服测试](../../crates/liltwire-app/tests/scoped_gateway.rs)让角色 5 分别进入房间 101 和 102，验证具体路由、默认路由、在线续票和重连。[迁移测试](../../crates/liltwire-app/tests/realm_world.rs)验证原连接仍可到达旧 World 时，过期房主也不能执行命令。

```sh
cargo +stable test --locked -p liltwire-app --features adapters --test scoped_gateway --test session_transport --test session_events --test realm_world
cargo +stable test --locked -p liltwire-gateway --test tickets --test routing
cargo +stable run --locked -p liltwire-game --example input_stream
cargo +stable run --locked -p liltwire-game --example interpolation
cargo +stable run --locked -p liltwire-game --example weak_link
```

## 排查玩家命令延迟

先运行[票据网关示例](../../crates/liltwire-app/examples/adapter_gateway.rs)，验证登录、类型化推送和登出后的目录清理。再运行[调度隔离测试](../../crates/liltwire-app/tests/dispatch_isolation.rs)，区分单个处理器阻塞和共享容量不足。

```sh
cargo +stable run --locked -p liltwire-app --features adapters --example adapter_gateway
cargo +stable test --locked -p liltwire-app --test dispatch_isolation
```

重连后，同一玩家需要等待旧连接正在执行的命令结束。不同玩家分别加锁，共享每个 World 的 64 个执行名额。两次等待都计入 5 秒命令期限。重试前对照 `liltwire_world_timeouts_total` 和 `liltwire_world_panics_total`，并核对已接纳命令的外部写入结果，即使客户端没有收到回复。

要进一步区分开销，可分别测量[在线目录与发件箱](../../crates/liltwire-adapters/README.zh-CN.md#测量本机性能)、[迁移期间的归属检查](../../crates/liltwire-cluster/README.zh-CN.md#测量本机性能)和[配置表索引与解码](../../crates/liltwire-tables/README.zh-CN.md#测量本机性能)。在同一主机上保持输入一致，重复运行 release 版本。以上局部耗时无法直接换算成在线玩家容量。

## 从匹配到下行

```mermaid
flowchart LR
    Lobby["Lobby 匹配"] --> Host["宿主选择房间"]
    Directory["集群目录"] -. "查询归属" .-> Host
    Host -. "指定 Placement" .-> Gateway
    Client["客户端"] --> Transport["liltwire 传输"]
    Transport --> Gateway["Gateway"]
    Gateway -->|"Attach / Data"| Backend["认证与解码"]
    Backend -->|"Input"| Room["Room 单写者"]
    Room -->|"每步发布快照"| View["按玩家编码"]
    View -->|"Data"| Gateway
    Gateway -->|"玩家视图"| Client
    Room -. "完整存档" .-> Store["SnapshotStore"]
```

图中虚线表示宿主按需接入的能力。大厅和集群目录各自管理状态。宿主负责分配跨实例唯一的房间号，把目录返回的节点映射到网关后端，并在节点上核对玩家资格与房间归属。默认网关不会自动发起匹配或查询目录。

### 1. 限时匹配

[`Lobby`](../../crates/liltwire-game/src/lobby.rs) 按模式维护先进先出队列，所有模式共享等待人数上限。每名玩家同时只能排一个队或加入一个房间。以下片段可放在返回 `std::io::Result<()>` 的函数内。

```rust
use liltwire_game::lobby::Lobby;
use std::time::Duration;

let mut lobby = Lobby::new(4, 64, 2)?;
lobby.enqueue_with_timeout(10, 7, Duration::from_secs(30))?;
lobby.enqueue(20, 7)?;
if let Some(room) = lobby.match_room(7)? {
    assert_eq!(lobby.members(room), Some([10, 20].as_slice()));
}
```

- `enqueue` 保留无限等待语义。`enqueue_with_timeout` 使用 Tokio 单调时钟，时长为零或截止时间溢出时返回 `InvalidInput`。
- 到达截止时间即过期。大厅按截止时间索引清理到期项，取消和匹配成功会移除对应索引。玩家再次排队不会继承旧期限。
- 入队、取消、匹配、直接建房和加入房间都会清理过期项。`waiting_count()` 只统计有效票。空闲时可调用 `purge_expired()`，返回本次实际清理的数量。没有后台定时任务，超时通知由宿主处理。
- 人数不足时 `match_room` 返回 `Ok(None)`。人齐但无空房时返回 `WouldBlock`，有效票保留原顺序并继续计时。匹配成功后由宿主启动模拟，启动失败可用 `close(room)` 释放成员。

[匹配测试](../../crates/liltwire-game/tests/gameplay.rs) 用虚拟时钟覆盖截止点、跨模式容量、取消后重排和房间已满的情形。

### 2. 建立连接与选择后端

[网络库](../../crates/liltwire/Cargo.toml) 默认启用 `legacy-rc4` 和 `udp`，前者包含 `tcp`。旧端密钥由宿主提供。按需选择特性可参照[网络示例](../../crates/liltwire/examples)。[开发网关](../../crates/liltwire-gateway/src/frontends.rs) 只监听回环地址。

| 传输 | 客户端与网关的消息边界 |
| --- | --- |
| [TCP](../../crates/liltwire/src/tcp.rs) / [TLS](../../crates/liltwire/src/tls.rs) | 4 字节小端总长包含长度头。默认开发模式使用回环 TCP，支持为[网关入口、上游和诊断](../../crates/liltwire-gateway/README.zh-CN.md#gateway-tls-与-mtls)分别配置 TLS 1.3 和客户端证书 |
| [WebSocket](../../crates/liltwire/src/websocket.rs) | 每条非空二进制消息对应一份负载。浏览器携带的 Origin 需要与配置一致 |
| [UDP](../../crates/liltwire/src/udp.rs) | 开发网关按来源地址维护临时会话，接受 1 至 1200 字节，入站空闲 30 秒后退出，过载可丢包 |
| [QUIC](../../crates/liltwire/src/quic.rs) / [WebTransport](../../crates/liltwire/src/webtransport.rs) | 网关使用可靠双向流和长度帧，需配置证书与私钥。QUIC 库另有需显式准入的数据报接口 |

[帧读写器](../../crates/liltwire/src/frame.rs) 在取消读取后保留部分帧进度。克隆 `TcpConfig` 会共享连接与字节预算。`try_send` 的 `Required` 在压力下关闭连接，`Try` 返回 `WouldBlock`，`Broadcast` 在共享字节不足时跳过、在单连接超限时关闭。`Queued` 仅表示进入本地写队列。

[网关](../../crates/liltwire-gateway/src/lib.rs) 为每个会话保留一个上游连接。静态模式按 `routes.target` 接入。启用[发现模式](../../crates/liltwire-gateway/src/discovery.rs) 后，网关从宿主提供的健康名单中按占用比例选择可互换的实例，比例相同时轮转。固定房间请用 `serve_session_on` 或 `serve_messages_on` 传入 `Placement { backend, revision }`。版本过旧或目标不可用时拒绝接入，避免把玩家送到另一局。

### 3. 认证、输入与玩家视图

[后端协议](../../crates/liltwire-gateway/src/wire.rs) 先交换 `Attach → Attached`，随后用 `Data` 包裹业务负载。`room::serve` 适合匿名公开广播，`authenticated::serve` 适合登录后全员共享相同的 `Bytes`。需要按玩家过滤时，在可信后端调用 `authenticated::serve_with_view(stream, room_id, &room, &registry, &router, verify, view)`。

| 阶段 | `Data` 内的布局，整数均为小端 |
| --- | --- |
| 首次登录 | `0x01` 和 1 至 4096 字节凭据 |
| 恢复连接 | `0x02`、玩家号 `u64`、32 字节票据 |
| 成功应答 | `0x81`、玩家号、房间号、连接代次、最后接纳序号（四个 `u64`），再附 32 字节新票据 |
| 后续输入 | 正序号 `u64`、非零操作码 `u16` 和业务负载 |
| 后续下行 | 本次编码生成的玩家视图，布局由游戏定义 |

凭据和票据需要保密传输。登录回调 `verify` 核对身份与本房间资格，返回 `VerifiedPlayer`。重连时[注册表](../../crates/liltwire-gateway/src/identity.rs) 校验票据和房间，轮换票据并撤销旧会话。输入经 [`Router`](../../crates/liltwire-game/src/router.rs) 解码后入队。序号允许跳跃，重复或更小的序号会被忽略。入队成功只推进接纳序号，游戏还要保存实际执行的序号。

[房间任务](../../crates/liltwire-game/src/lib.rs) 是游戏状态的唯一写入者。默认每 50 ms 从容量为 256 的队列按顺序取最多 64 条命令，依次调用 `apply`、`tick`、`snapshot`。订阅者共享不可变快照，慢连接可跳过中间版本。交易回执等逐条必达的事件需要单独的可靠通道。

`view` 是每条连接自己的同步回调，签名为 `FnMut(u64, &Snapshot<G::Snapshot>) -> io::Result<Option<Bytes>>`。收到成功应答后，从后续房间更新开始发送视图。

1. 用已认证的玩家号查询自己的私有字段。通过 [`Grid::visible`](../../crates/liltwire-game/src/aoi.rs) 选择范围内的实体。网格排除观察者，包含半径边界，结果按实体号排序。宿主决定哪些字段可以下发。
2. `Ok(Some(bytes))` 发送完整、非空的视图。`Ok(None)` 跳过本次发送。最后一个目标离开时仍需发送表示空集合的有效负载，否则客户端可能保留旧目标。`Err` 结束当前连接，不会回退到全房广播。
3. 回调应快速完成。网关在调用前及发送前检查会话是否仍有效，编码期间发生重连会丢弃旧连接的结果。已经进入网络的字节无法撤回。重连后重新建立每个观察者的视野缓存。

[双人测试](../../crates/liltwire-gateway/tests/player_views.rs) 用一个字节表示金币数，后续字节列出可见实体号。目标 30 从左侧移到右侧时，两个玩家收到的完整消息如下。

| 玩家 | 移动前 | 移动后 | 原因 |
| --- | --- | --- | --- |
| Alice（10） | `[111, 30]` | `[111]` | 保留自己的 111 枚金币，目标离开视野 |
| Bob（20） | `[222]` | `[222, 30]` | 保留自己的 222 枚金币，目标进入视野 |

下面的 `view` 可作为最后一个参数传给 `serve_with_view`。示例沿用测试的单字节格式。实体号超过 255 时会返回错误，实际游戏可改用 `put_u64_le` 并同步调整客户端解码。

```rust
use bytes::{BufMut, Bytes, BytesMut};
use liltwire_game::{Snapshot, aoi::Grid};
use std::{collections::BTreeMap, io};

struct World {
    grid: Grid,
    coins: BTreeMap<u64, u8>,
}

fn view(player: u64, snapshot: &Snapshot<World>) -> io::Result<Option<Bytes>> {
    let world = &snapshot.state;
    let coins = world.coins.get(&player).ok_or(io::ErrorKind::PermissionDenied)?;
    let mut body = BytesMut::new();
    body.put_u8(*coins);
    for id in world.grid.visible(player, 2)? {
        body.put_u8(u8::try_from(id).map_err(|_| io::ErrorKind::InvalidData)?);
    }
    Ok(Some(body.freeze()))
}
```

## 在运行中检查后端

使用 [`room.toml`](../../room.toml) 在两个终端依次运行以下两行。想观察占用变化，可在第三个终端执行 `cargo +stable run --locked -p liltwire-gateway --example room_client`。这个示例使用匿名共享房间，玩家视图由上面的双人测试演示。

```sh
cargo +stable run --locked -p liltwire-gateway --example room_backend
cargo +stable run --locked -p liltwire-gateway -- serve room.toml
```

在**网关终端的标准输入**中键入 `backends` 查看按名称排序的全部实例，或输入 `backends arena` 精确查询。无客户端时，[管理命令](../../crates/liltwire-gateway/src/main.rs) 会打印以下内容。

```text
backend="arena" revision=1 route=target capacity=64 occupied=0 free=64 eligible=true sealed=false uncertain=false circuit=disabled attach_failures_total=0 circuit_trips_total=0
```

| 字段 | 如何判断 |
| --- | --- |
| `revision`、`route` | 静态模式显示 `target` 或 `standby`。发现模式的 `healthy` 或 `unhealthy` 表示是否在健康名单内。查询只读取本地状态，不会主动连接后端 |
| `capacity`、`occupied`、`free` | 已占槽位包含等待 Attach 的会话和迁移预留。迁移时源、目标可能同时占用槽位 |
| `eligible` | 普通新连接当前能否选择该实例。即使有空位，达到网关总上限、停止准入、封停、归属不明或熔断也会阻止分配 |
| `sealed`、`uncertain` | 前者表示退役已开始，后者要求核对归属或清理结果。空闲槽位不能证明可以安全停机 |
| `circuit` | 静态模式为 `disabled`。发现模式下 `closed` 正常，`open` 冷却中，`half_open` 允许一次试探，`probing` 表示试探正在进行 |
| `attach_failures_total`、`circuit_trips_total` | 发现模式下的暂时性 Attach 失败和熔断累计次数。应用主动拒绝不计入链路失败 |

库调用 `Gateway::backend_stats(None)` 或 `backend_stats(Some("arena"))`。未知名称在库中返回空列表，在命令行报告 `unknown backend`。可选的 [`GET /metrics`](../../crates/liltwire-gateway/src/metrics.rs) 复用同一采样逻辑，`circuit_half_open` 同时覆盖等待和执行试探两种状态。

- `stats` 查看总量，`status` 查看逐连接归属。注册量包含等待后端确认的连接，消息计数按下一跳入队统计。可选的消息和字节限流按会话执行，迁移保留额度。
- `reload` 要求增加 `routes.revision`，可更新路由和已开启的发现配置。已有实例名、地址和容量保持不变。更换监听、限额或发现模式需重启。Ctrl+C 关闭准入，`shutdown_timeout_secs` 可限制等待时间。

## 迁移与恢复

| 场景 | 操作顺序 | 失败处理 |
| --- | --- | --- |
| [独立会话交接](../../crates/liltwire-gateway/src/session.rs) | `move ID EPOCH TARGET` 预留目标，冻结源端，恢复快照，提交新代次，再激活目标并清理源端。成功时保留前端连接 | 提交前可尝试 `Resume`。提交后未收到 `Active` 时关闭受影响的连接并隔离不确定实例。仅丢失 `Released` 时目标可继续服务，仍需核对源端 |
| [整房迁移](../../crates/liltwire-cluster/src/transfer.rs) | 共享房间拒绝单人 `Freeze`。暂停输入并清空收件箱，`Room::freeze` 排空队列，等待存档完成。`prepare` 后两端并行 `send / receive`，目标校验并保存后 `ready`，源端 `commit`，目标 `Staged::start` 核对归属。玩家重连并重新认证 | 提交前失败需 `abort` 并核对旧归属，再 `FrozenRoom::resume`。提交结果未知时用独立连接查询目录。旧房间句柄保持关闭 |

[`gateway.toml`](../../gateway.toml) 的 `watch` 使用单独的下线确认协议。手动 `drain SOURCE TARGET` 会封停源端并批量迁移会话。只有观察连接完成 `SafeToStop → StopAccepted` 才能确认后端接受停机许可。

- [存档](../../crates/liltwire-game/src/storage.rs) 保留当前和上一份完整状态，校验房间号、代次、tick 与内容。`record` 允许跳过中间 tick。`restore` 返回的 `used_previous` 表示需要核对进度，迁移恢复拒绝直接启用回退副本。存档应包含成员、已执行序号和随机状态，玩家视图通常不足以恢复整局。
- [回放](../../crates/liltwire-game/src/simulation.rs) 按窗口保留有序输入和快照，包括空步骤。`ReplayLog::replay` 校验起点及每步结果。游戏需固定随机种子、逻辑版本与遍历顺序，回放期间禁用外部副作用。
- [协调器](../../crates/liltwire-cluster/src/lib.rs) 默认节点租约 30 秒、迁移预留 10 秒。只有 `heartbeat` 续租。租约失效后停止写入，在外部存储提交点校验房间代次。计划重启可在排空后[封存目录](../../crates/liltwire-cluster/README.zh-CN.md#计划重启)。意外停机仍需隔离旧写入者并从可信记录恢复归属。
- [跨服投递](../../crates/liltwire-cluster/src/directory.rs) 按发送租约和目标房间代次去重。`poll` 在 `ack` 前可重复返回队首，未确认消息会阻止正常迁移。默认每房间 64 条，全局负载 8 MiB，单条上限 16 KiB。内存模式接管时丢弃未确认消息。[持久模式](../../crates/liltwire-cluster/README.zh-CN.md#持久目录与异常恢复)保留信箱，消费端仍需按业务号去重。

## 数据库与连接池

[根 Cargo.toml](../../Cargo.toml) 的 `[workspace.dependencies]` 统一声明工作区依赖的版本、路径、默认特性与共享特性。各成员通过 `workspace = true` 继承，按需启用特性并区分正式、开发和可选依赖。[项目生成器](../../tools/liltwire-cli/src/main.rs) 把模板用到的第三方依赖复制到新项目的工作区清单中，生成后可独立维护。`--framework` 仍决定本地框架路径。

默认构建保留文件快照。要使用数据库，在应用的 `liltwire-app` 依赖上启用下表中的特性，可同时启用多项。生成的项目可在现有路径声明旁加 `features = ["postgres", "redis"]`。直接使用 [`liltwire-storage`](../../crates/liltwire-storage/Cargo.toml) 时特性名相同。

| 后端与特性 | 打开方式 | 适用场景和约束 |
| --- | --- | --- |
| PostgreSQL · `postgres` | `Database::postgres` | 共享玩家进度、房间存档。用 BYTEA 主键和条件更新，SQLx 按需建立连接 |
| MySQL · `mysql` | `Database::mysql` | InnoDB 二进制键值记录。使用大快照时为新旧两份值预留足够的请求包大小 |
| Redis · `redis` | `Database::redis` | 多路复用连接，单键 Lua 脚本原子比较和替换。适合高频状态。作为权威存档前需验证持久化、禁止淘汰并演练恢复 |
| 嵌入式 KV · `fjall` | `Database::fjall` | 使用本地目录、单写者事务和 `SyncAll`。有界阻塞任务隔离磁盘 I/O，适合单机或节点本地数据 |

### 让玩家共享数据库

在服务启动时打开一次 [`Database`](../../crates/liltwire-storage/src/lib.rs)，由异步业务处理器克隆句柄。避免在每次登录时建池，也不要在同步的 `Game::apply` 或 `tick` 中等待 I/O。下例向已认证玩家的积分加一，调用者从受信上下文取得玩家号。连接地址由宿主的密钥配置提供。

```rust
use liltwire_app::storage::{Database, PoolConfig};
use std::io;

async fn award(db: &Database, player: u64) -> io::Result<bool> {
    let key = format!("player:{player}:score");
    let old = db.get(&key).await?;
    let score = match old.as_deref() {
        None => 0,
        Some(bytes) => u64::from_le_bytes(
            bytes.try_into().map_err(|_| io::ErrorKind::InvalidData)?
        ),
    };
    let next = score.checked_add(1).ok_or(io::ErrorKind::InvalidData)?;
    db.compare_exchange(&key, old.as_deref(), &next.to_le_bytes()).await
}

async fn open(url: &str) -> io::Result<Database> {
    Database::postgres(url, "world_1", PoolConfig::default()).await
}
```

`compare_exchange` 的 `None` 表示仅允许首次创建。`Ok(false)` 表示值与预期不符，先重读再决定是否重试。对可能恢复到旧值的数据，把单调版本一起编码。超时或取消后写入结果可能未知，涉及付费、奖励等业务还需持久化操作号并核对结果。该接口只保证单键原子更新，跨账户转账需要单独的事务设计。

[驱动实现](../../crates/liltwire-storage/src/backend.rs) 将业务键和房间键分开。命名空间为 1 至 64 个 ASCII 字母、数字、下划线或连字符，业务键为 1 至 128 字节。SQL 默认创建 `liltwire_kv` 表，预先建表或使用只读账户时设置 `create_table: false`。部署时启用服务器身份验证，限制账户权限，不要把连接地址写进源码或日志。

### 房间快照和迁移

[`CheckpointStore`](../../crates/liltwire-game/src/storage.rs) 连接文件与数据库两种存储。用 `storage::record(db.clone(), room_id, epoch, room.subscribe(), every_ticks, encode)` 记录初始、周期和最终完整状态，监督返回结果。可用 `save_checkpoint` 和 `load_checkpoint` 单独存取。同一房间的代次和 tick 均不得回退，相同位置仅允许完全相同的重试。写入会原子保留前一版。检测到损坏并读到上一版时，`used_previous` 为真，须核对后再恢复写入。键被删除或淘汰时，两版都可能丢失。

[跨服迁移](../../crates/liltwire-cluster/src/transfer.rs) 直接接受上述存储。**源节点与目标节点必须使用不同的命名空间或独立存储**，避免目标预写的新代次阻止源端回滚。目录确认、续租和外部写入时的归属校验仍由宿主负责。迁移恢复会拒绝回退副本、错误代次和过旧的 tick。

### 容量与过载

| `PoolConfig` 字段 | 默认值 | 调整依据 |
| --- | --- | --- |
| `max_connections` | 4 | 每个 SQL 池的上限、Redis 复用连接数或 Fjall 阻塞工作数。所有实例的 SQL 连接预算之和应为管理、迁移及故障切换留出余量 |
| `max_in_flight` | 64 | 克隆句柄共享的执行中和等待中操作总上限。超限立即返回 `WouldBlock`，由宿主限流或延迟非关键请求 |
| `acquire_timeout` | 1 s | SQL 取连接、Redis 建连、Fjall 等待工作槽的时限 |
| `operation_timeout` | 5 s | 含等待时间的整次调用时限。应短于上层请求期限。已启动的磁盘任务在实际结束后归还额度 |
| `max_payload` | 4 MiB | 单个业务值或房间负载上限。结合并发数、旧版和编码副本估算内存，单独限制大型存档的并发 |

从 `db.stats()` 观察 `connections`、`in_flight`、`peak_in_flight`、`rejected` 与 `timed_out`。先按“每秒玩家操作数 × 每次数据库访问数 × 平均访问秒数”估算并发需求，再测尾延迟和数据库负载。大快照与登录请求互相影响时，分别设置预算并计入总连接数。

### 复现读写负载

[玩家积分示例](../../crates/liltwire-storage/examples/player_store.rs) 的参数依次是后端、玩家数、轮数、连接或工作数、并发任务数。Fjall 使用临时目录。服务型后端从 `LILTWIRE_DATABASE_URL` 读取地址，可将下方两处 `postgres` 一起换成 `mysql` 或 `redis`。[外部集成测试](../../crates/liltwire-storage/tests/storage.rs) 需分别设置 `LILTWIRE_TEST_POSTGRES`、`LILTWIRE_TEST_MYSQL`、`LILTWIRE_TEST_REDIS`。示例和测试会写入独立命名空间，请只使用可丢弃的测试库。

```sh
cargo +stable run --locked --release -p liltwire-storage --features fjall --example player_store -- fjall 512 4 4 32
cargo +stable run --locked --release -p liltwire-storage --features postgres --example player_store -- postgres 512 4 4 32
cargo +stable test --locked -p liltwire-storage --all-features -- --include-ignored
```

本机 release 试跑使用 512 个逻辑玩家、32 个并发任务，每轮按玩家读取积分并条件写入，4 轮共 2,048 次更新。各后端依次使用 1、4、4、1 个连接或工作槽。表中为两次观测的范围，P95 包括一次读取和一次条件写入。

| 后端 | 1 个槽位，更新/秒 | 4 个槽位，更新/秒 | 4 个槽位，P95 毫秒 |
| --- | ---: | ---: | ---: |
| PostgreSQL | 504–536 | 1,537–1,640 | 22.41–29.87 |
| MySQL | 128–189 | 679–691 | 52.95–58.12 |
| Redis | 110,406–141,452 | 139,673–155,484 | 0.31–0.34 |
| Fjall | 269–286 | 290–299 | 120.04–127.91 |

16 次试跑均无拒绝或超时。SQL 使用本机容器，Redis 使用未启用持久化的本机 Unix 套接字，Fjall 每次写入同步落盘。MySQL 和 Redis 的单连接结果波动较大。各后端的传输、持久化和测试时长不同，数据只用于复现和调参。在线人数上限还需结合真实玩家行为、网络、长时间负载与故障注入测量。

## 日志与可观测性

[网关](../../crates/liltwire-gateway/src/main.rs) 的 `serve` 命令和新生成的 `monolith`、`world`、`gateway` 都在进程入口调用 [`liltwire_observability::run`](../../crates/liltwire-observability/src/lib.rs)。**未启用远端遥测时，默认仍向标准输出打印 INFO 及以上日志。** 仅设置日志目录即可启用文件轮转。

```sh
LILTWIRE_LOG_DIR="$HOME/liltwire-logs" LILTWIRE_LOG_MAX_FILE_BYTES=1048576 \
  cargo run --locked -p liltwire-gateway -- serve room.toml
```

| 环境变量 | 默认值 | 行为 |
| --- | --- | --- |
| `LILTWIRE_LOG_LEVEL` | `info` | 设置 tracing 的级别过滤 |
| `LILTWIRE_LOG_DIR` | 未设置 | 设置后使用可信目录并以服务名作为文件前缀 |
| `LILTWIRE_LOG_STDOUT` | `true` | 文件模式下同时输出到 stdout。设为 `false` 仅写文件 |
| `LILTWIRE_LOG_MAX_FILE_BYTES` | 67,108,864 | 单个分段最多 64 MiB，写入前检查完整记录是否放得下 |
| `LILTWIRE_LOG_MAX_FILES` | 64 | 同一前缀下的文件上限，包含当前分段 |
| `LILTWIRE_LOG_RETENTION_DAYS` | 7 | 按 UTC 自然日保留，包含当天 |
| `LILTWIRE_LOG_QUEUE_RECORDS` | 8,192 | 等待写入的记录数上限 |
| `LILTWIRE_LOG_QUEUE_BYTES` | 8,388,608 | 同一队列的总字节上限 |

### 单独使用文件日志

[`liltwire-logging`](../../crates/liltwire-logging/src/lib.rs) 可以独立接入已有 tracing subscriber。以下示例在同步主线程上运行。直接构造 `Settings::new` 时，`mirror_stdout` 默认关闭。`flush_interval` 默认一秒。

```rust
use liltwire_logging::{Settings, start};

fn main() -> std::io::Result<()> {
    let mut settings = Settings::new("logs", "world");
    settings.max_file_bytes = 16 * 1024 * 1024;
    settings.max_files = 12;
    settings.mirror_stdout = true;
    let (writer, guard) = start(settings)?;
    let subscriber = tracing_subscriber::fmt().with_writer(writer.clone()).finish();
    tracing::subscriber::with_default(subscriber, || tracing::info!("world ready"));
    guard.shutdown()?;
    println!("{:?}", writer.stats());
    Ok(())
}
```

- 每个目录和前缀由一个文件锁保护。所有 `LogWriter` 克隆共用队列和同一个后台线程。锁文件可在退出后保留，请勿在运行中删除它。多个进程写同一个目录时使用不同前缀。
- [轮转实现](../../crates/liltwire-logging/src/files.rs) 在 UTC 日期变化或下一条记录将超过文件上限时打开新分段，例如 `world.2026-12-19.0000000000.log`。重启后从该日期的下一个序号继续。创建新分段时只清理符合本前缀和命名规则的旧文件。
- 队列满、超出字节预算、单条记录过大或写入已经关闭时，整条记录被丢弃。`LogWriter::stats()` 提供 `dropped`、`io_errors` 和 `queued_bytes`。刷新会把用户态缓冲写给操作系统，掉电持久性需要另外保障。
- 停止业务与遥测导出后，在阻塞线程调用 `LogGuard::shutdown`。即使 subscriber 仍持有 writer 克隆，后台线程也会排空已接收的记录并刷新。使用 `liltwire_observability::init` 的宿主可直接等待 `guard.shutdown().await`。每个进程只安装一次全局 subscriber。

### 指标、追踪和 CPU 性能采样

网关配置顶层的 `metrics` 设置独立回环地址，生成的项目使用对应的管理地址。`GET /metrics` 保留原服务指标，并增加 `liltwire_log_records_dropped_total`、`liltwire_log_io_errors_total` 及按 `session`、`command` 分类的完成数、失败数和累计耗时。`GET /observability.pb` 返回相同运行时计数器的 [Protobuf 快照](../../crates/liltwire-observability/proto/runtime.proto)。[构建脚本](../../crates/liltwire-observability/build.rs) 通过 `protox 0.10.0` 编译描述符，交给 `prost-build` 生成 Rust 类型，无需安装系统 `protoc`。

下例假定两个本地接收器都已启动。每项导出都需要相应 Cargo 特性和运行时地址。通过环境变量请求未编译的功能时，初始化会返回错误。只需其中一项时，移除另一项的特性和地址即可。

```sh
LILTWIRE_OTLP_ENDPOINT=http://127.0.0.1:4318 \
LILTWIRE_PYROSCOPE_URL=http://127.0.0.1:4040 \
  cargo run --locked -p liltwire-gateway --features otlp,profiling -- serve room.toml
```

- [`otlp`](../../crates/liltwire-observability/src/otlp.rs) 使用 HTTP/Protobuf，在 `LILTWIRE_OTLP_ENDPOINT` 后附加 `/v1/metrics`、`/v1/logs` 和 `/v1/traces`。批量导出日志与 span，周期导出操作数、失败数和耗时直方图。会话内的命令可关联同一进程的 trace。当前不会向游戏协议注入跨进程 trace 上下文。
- [`profiling`](../../crates/liltwire-observability/src/profiling.rs) 使用 `pyroscope 2.2.0` 和 `backend-pprof-rs`。`LILTWIRE_PYROSCOPE_URL` 配置上传地址，`LILTWIRE_PYROSCOPE_HZ` 默认 99，可设 1 至 1,000。当前开放 Linux 和 macOS 的 x86_64、aarch64。采样会占用进程级 `SIGPROF` 和 `ITIMER_PROF`，避免同时运行使用相同资源的分析器。停止时尝试上传最后一批样本，远端入库结果需在接收端核对。
- 服务启动时配置 HTTP 或 HTTPS 基址，避免将凭据放入 URL。请勿把登录凭据、票据或玩家负载写入日志或 span。业务退出后依次停止采样、刷新遥测并排空日志。

```sh
cargo test --locked -p liltwire-logging
cargo test --locked -p liltwire-observability --test local
cargo test --locked -p liltwire-observability --all-features
cargo test --locked -p liltwire-gateway --test observability
```

## 本地验证

```sh
cargo +stable test --locked -p liltwire-game --test gameplay
cargo +stable test --locked -p liltwire-gateway --test player_views --test authenticated
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway --test discovery --test handoff
cargo +stable run --locked -p liltwire-game --example arena
cargo +stable run --locked -p liltwire-cluster --example cluster_match
cargo +stable test --locked --workspace --all-features
```

[房间示例](../../crates/liltwire-game/examples/arena.rs) 验证视野变化和回放。[三进程示例](../../crates/liltwire-cluster/examples/cluster_match.rs) 在本机完成整房迁移和收件箱确认。真实身份服务、跨机网络分区、掉电恢复和生产容量仍需在部署环境单独验证。

## 从对局结果到奖励到账

按[业务模块索引](../../README.zh-CN.md#按需接入业务服务)在 app 上启用功能。保持同步模拟循环只产生权威结果，由宿主在 tick 外提交。使用区域、区服和角色三元组区分玩家。

1. 按区服管理匹配队列。宿主保留全局房间号，目录调用结果未知时核对原房间归属，避免另开一局。
2. 持久化结果及稳定事件 ID 后发布。SQL 可在同一事务写 Outbox。单键存储将待发布意图随结果共同保存，按可恢复索引重发。每个必达订阅使用独立队列。消费端在业务写入时去重。
3. [周期任务](../../crates/liltwire-progression/README.zh-CN.md)使用事件发生时间和原始规则版本。赛季先排空已接纳分数，再由[调度器](../../crates/liltwire-scheduler/README.zh-CN.md)提交结算窗口结果。工作任务只计算结果，提交后再以相同窗口号通知下游。
4. [账本](../../crates/liltwire-economy/README.zh-CN.md)按业务键发放。超时后核对原号，保留未完成的邮件和结算意图。先恢复账本再恢复派发。补偿使用经审计的新操作号。跨库转账需宿主另行协调。
5. 通过[重启用例](../../crates/liltwire-app/tests/settlement.rs)检查事件重放、奖励入账与最终余额。上线前演练持久化恢复、跨机故障、撤销广播、时钟回拨与容量耗尽。
