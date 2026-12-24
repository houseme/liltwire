# liltwire-app 应用开发

[English](README.md) · [工作区首页](../../README.zh-CN.md) · [进阶集成指南](EVOLUTION.md) · [功能清单](Cargo.toml)

`liltwire-app` 把认证会话、类型化命令、服务端推送和运行入口组合在一起。同一套玩法既能通过内存连接测试，也能运行在单进程服务或分离的 Gateway 和 World 中。`World` 管理一个认证作用域内的路由和玩家会话。宿主决定房间归属、玩法规则和持久化策略。

## 不启动监听器，先验证一条命令

下面所有命令都从仓库根目录执行。使用工作区指定的 Rust stable。以下两条命令无需数据库、凭据文件或开放端口。

```sh
cargo +stable test --locked -p liltwire-app --doc
cargo +stable run --locked -p liltwire-app --example reward
```

第一条运行[库文档示例](src/lib.rs)。第二条运行[首胜奖励示例](examples/reward.rs)，它在临时目录重建 World，重复提交同一操作并校验收据、余额和待确认事件。预期输出为 `player=42 coins=100 version=1 event=1`。

奖励处理器通过 `liltwire_app::actor` 使用[受监督的 actor](../liltwire-actor/README.zh-CN.md)。在 `Routes::actor` 注册，路由保留地址，排队后用 `ctx.is_current()` 复核会话。含 actor 的 World 需要在本地登录前调用 `start().await`，所有会话退出后调用 `stop().await`。Server 自动完成这两步。通过 `world.actor("first_win")` 或 World、单体管理端口上的 `liltwire_actor_ready{actor="first_win"}` 检查状态。

要复用下面的示例，在应用中依赖本地 `liltwire-app`，并为 Tokio 启用 `macros` 和 `rt`。示例中的验证器只接受测试凭据。真实验证器需要检查身份和作用域内的成员资格，从可信游戏状态恢复最后执行的输入序号。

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

`World::local_client` 走与网络客户端相同的握手、编解码、校验和命令派发流程。示例把玩家 42 绑定到作用域 7，从已执行的第 5 条输入继续。客户端请求为空，身份完全来自服务端的 `Context`。

## 生成可编辑的双人游戏

[CLI](../../tools/liltwire-cli/src/main.rs) 的 `all` 模式同时生成两种部署入口。也可以选 `monolith` 或 `split`。请使用新目录或空目录。第一条命令只预览将生成的文件。

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game --dry-run
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game
(cd ../my-game && cargo +stable test)
```

生成项目通过本地路径依赖框架。需要指定其他位置时使用 `--framework /path/to/liltwire-app`。移动项目后检查生成的 `Cargo.toml`。也可在工作区根目录执行 `cargo install --locked --path tools/liltwire-cli` 安装 `liltwire`。

| 生成文件 | 职责 |
| --- | --- |
| [`src/lib.rs`](../../tools/liltwire-cli/templates/lib.rs) | `Combat` 注册 `Inspect` 和 `Hit`。`Encounter` 每 50 毫秒结算一次，每名玩家每步最多贡献一次伤害。`Hit` 等待权威结果 |
| `src/bin/monolith.rs`、`world.rs`、`gateway.rs`、`play.rs` | 服务入口和登录、查询、攻击、注销流程 |
| `game.toml`、`rules.toml` | 启动时读取端口和连接容量，运行中按版本更新伤害规则 |
| `config/players.key` | 两份随机开发凭据，自动忽略，Unix 下以 0600 创建。不要提交、记录或分发 |
| `Dockerfile`、`compose.yaml`、`kubernetes.yaml`、`DEPLOY.md` | 本地镜像和容器部署示例，参阅[部署说明](../../tools/liltwire-cli/templates/deploy/DEPLOY.md) |

克隆生成项目后，如缺少开发凭据，执行 `cargo +stable run --locked -p liltwire-cli -- dev-keys --dir ../my-game`。该命令拒绝覆盖已有密钥。

### 选择运行方式

| 模式 | 启动命令 | 使用的默认端口 |
| --- | --- | --- |
| 单进程 | `(cd ../my-game && cargo +stable run --bin monolith)` | 客户端 17000，管理 17001 |
| 分离部署第一步 | `(cd ../my-game && cargo +stable run --bin world)` | 可信上游 18000，管理 18001 |
| 分离部署第二步 | 在另一终端执行 `(cd ../my-game && cargo +stable run --bin gateway)` | 客户端 17000，管理 17001 |

单进程和 Gateway 共用入口，切换前先用 Ctrl+C 停止旧进程。服务启动后另开一个终端，从工作区根目录执行以下命令。

```sh
curl -i http://127.0.0.1:17001/healthz
curl -i http://127.0.0.1:17001/readyz
(cd ../my-game && cargo +stable run --bin play -- 1)
(cd ../my-game && cargo +stable run --bin play -- 2)
curl -fsS http://127.0.0.1:17001/metrics
```

`/healthz` 返回 204 表示管理服务可响应。`/readyz` 在就绪时返回 204，排空时返回 503。分离模式的网关还需要在当前路由版本下探测到至少一个可准入并响应协议的 World。就绪检查不预留玩家席位。在默认规则下，两次攻击使生命值从 100 降到 99，再降到 98。重启示例模拟会重置状态。

## 应用接口与执行顺序

1. 在 [`Route`](src/world.rs) 中定义非零 `u16` 编号、唯一的诊断名称及实现 Serde 的请求和响应。用 `Module::register` 和 `Routes::register` 绑定异步函数。`WorldBuilder::mount` 检查重复编号和名称，`build` 再核验路由中间件的编号与名称。Postcard 按类型布局编码，改动字段顺序时需同步升级客户端。
2. `World::builder(scope, verify)` 的同步回调应快速完成。`build(capacity, grace)` 设置玩家注册表上限与掉线保留期。注册表容量包含保留席位。`AppConfig::capacity` 另行限制连接数，合法范围为 1 至 65,535。开发服务器仅允许回环地址，并拒绝冲突的固定端口。
3. [命令链](src/middleware.rs) 顺序为 `guard` → 全局中间件 → 路由中间件 → 类型化处理器，结果逆序返回。中间件可直接返回，也可调用一次 `Next::run`。处理器使用 `Context` 中的玩家、代次、作用域和序号。把共享状态变更交给 `game::Room` 的单写者任务。
4. [`Client::call`](src/client.rs) 在每条连接上串行发送请求。`Event` 使用独立编号空间。`Context::push` 只能排入同一 World 的在线玩家队列，业务负责授权。用 `Client::next_event` 和 `Push::decode` 读取。交易回执应单独持久化和去重。
5. `Routes::lifecycle` 或 `WorldBuilder::lifecycle` 注册启停钩子。[`Server::run_until`](src/server.rs) 负责启动和清理 World。直接嵌入带钩子的 World 时，显式调用 `start`，完成会话排空后调用 `stop`。启动按注册顺序，关闭与回滚逆序。每个钩子各限 5 秒。启动失败的钩子需自行清理未完成的工作。外部取消 `stop` 后再次调用会从中断的钩子继续，该钩子要允许重试。

通过 `world.route_name(id)` 查询命令名称。中间件可用 `ctx.route_name` 和 `ctx.started_at.elapsed()` 记录名称和包含排队时间的调度耗时。调用 `next.run_with(payload, Bonus(3)).await` 后，下游通过 `ctx.extension::<Bonus>()` 复用计算结果。同类型取最近一次传入的值，外层中间件看到的值保持不变，每条命令都从空集合开始。详见[中间件测试](tests/middleware.rs)。

### 超时、重连与容量

| 边界 | 行为和恢复 |
| --- | --- |
| 编码大小 | 每个请求、响应和事件的 Postcard 正文上限为 32 KiB，包含长度前缀。客户端本地编码失败保留连接和序号 |
| 命令期限 | 同一玩家跨重连串行执行，每个 World 最多同时执行 64 条命令。服务端 5 秒期限包含等待前一条命令、等待并发名额、过滤器和处理器执行。客户端最多等待回复 8 秒 |
| 失败回复 | `Invalid`、`UnknownRoute`、`Denied`、`Busy`、`Timeout`、`Internal`、`Stale` 通过 `io::Error` 包装。有效失败回复也消耗序号。客户端不会自动重试 |
| 传输中断 | 发送途中取消或收到无效回复会关闭该请求使用的连接。用 `disconnect` 取得一次性 `Resume`，再用 `Client::resume` 连接同一注册表并核对接纳进度。`logout` 主动撤销票据 |
| 事件压力 | 服务端每个在线玩家可排队 16 条推送，队列满返回 `Busy`。客户端等待回复时最多暂存 32 条推送，溢出时返回 `WouldBlock` 并停用连接，需恢复并同步状态 |

接纳序号只记录服务端已经接收的命令。游戏应独立保存实际执行的序号与业务操作号，超时后先查证结果。注册表无法跨进程重启保存票据。共享 World 拒绝单会话冻结，整房迁移遵循[集群协议](../liltwire-cluster/README.zh-CN.md)。

### 登录、心跳与重连票据

[客户端](src/client.rs) 支持两种欢迎应答。回调认证的 World 返回 65 字节，不声明重连票据的有效期。69 字节版本额外携带以整秒计的有效期。使用受保护的连接传递凭据和两种票据，避免将它们写入日志。

如果要求一次性登录授权，用 `World::ticketed(scope, TicketPolicy::default())` 替代 `World::builder`，再挂载相同的模块。票据模式的应用层空闲超时默认为 90 秒，回调模式默认关闭此超时。两种模式都可通过 `WorldBuilder::idle_timeout` 设置正时长。成功执行命令、心跳和成功续票都会重置空闲期限。

1. 核对成员资格后，通过 `world.issue_login(identity, last_sequence)` 提交授权后的账号、角色、地区、区服和已执行进度。默认策略要求地区和区服均为 1。待兑换授权和玩家席位的容量独立计算，各自上限均为配置的玩家容量。
2. 在签发授权的 World 上通过 `Client::login(stream, grant.as_bytes())` 兑换。处理器从 `Context::player` 读取角色号，从 `Context::identity` 读取已核验的身份记录。重复登录策略默认为 `DuplicateLogin::RejectNew`。选择 `KickExisting` 时，符合要求的同账号授权可以替换旧写入者。
3. 要撤销旧账号版本，调用 `world.revoke_before(account_id, generation)` 提高最低允许代次。宿主应在外部持久化该下限，并在重启后开放准入前恢复。撤销操作无法回滚已经产生的影响，需在持久化提交点再次核对权限。

| 场景 | 客户端处理 |
| --- | --- |
| World 没有空余席位 | 登录返回的 `WouldBlock` 错误可能包含 `RoomFull`。从 `error.get_ref()` 向下转型，遵守 `retry_after` 指定的等待时间。当前服务端建议等待一秒，期间不会预留席位 |
| 空闲玩家需要保持在线 | 在空闲期限前调用 `Client::heartbeat`。心跳不消耗游戏输入序号，也不延长票据有效期。仅接收推送不会重置服务端空闲计时器 |
| 重连票据即将到期 | `ticket_ttl()` 返回签发时的有效时长，无倒计时功能。提前调用 `renew_ticket().await`。成功轮换不会改变当前会话代次或输入序号 |
| 续票失败 | 旧版连接返回 `Unsupported`。明确拒绝时返回 `PermissionDenied`，当前连接仍可用。若应答丢失、格式错误或调用被取消，原票据可能已消耗，可能需要重新登录 |

[票据策略](../liltwire-gateway/src/identity/tickets.rs) 分别管理一次性登录授权（默认 60 秒）、重连票据（默认 1,800 秒）和断线席位的保留期。签发登录授权不会预留玩家席位。成功重连会替换写入者并轮换重连票据。账号代次独立用于撤销旧授权。参见[会话传输测试](tests/session_transport.rs)，其中覆盖空闲到期、推送交错和通过分离部署的网关续票。

启用 `identity` 后，[提供方接入模块](src/login.rs) 将已有账号的凭据换成游戏登录授权。在可信宿主中调用 `provider_login`，仅将签发的游戏票据交给 `Client::login`。已有认证主体可通过 `issue_for_principal` 重新执行授权策略。每次都应核对账号代次、角色归属、地区、区服和房间成员资格，并从可信存储返回最后执行的序号。注册和绑定账号需单独操作。[提供方登录测试](tests/provider_login.rs) 使用本机测试数据覆盖授权及并发兑换。

### 票据模式的线协议

下表列出应用帧，整数均为小端。登录首帧为 `0x01` 加 32 字节登录票据，重连为 `0x02` 加角色号 `u64` 和 32 字节重连票据。两者都必须发给签发方。客户端的 `Resume` 保留原房间、角色、连接代次、接纳序号和票据模式。房间或角色变化、代次没有提高、序号回退或模式变化都会使重连失败。

| 操作 | 请求 | 应答 |
| --- | --- | --- |
| 登录或重连成功 | 上述首帧 | `0x81`，角色号、房间号、连接代次、接纳序号各 `u64`，新重连票据 32 字节、有效秒数 `u32` |
| 席位已满 | 上述首帧 | `0x88`，建议等待毫秒数 `u32` |
| 心跳 | 单字节 `0x04` | 单字节 `0x85` |
| 在线续票 | 10 个零字节、`0x05`、当前 32 字节重连票据 | `0x86`、有效秒数 `u32`、新票据 32 字节。拒绝时仅返回 `0x87` |
| 注销 | 单字节 `0x03` | 单字节 `0x83` |

命令链捕获可展开的 panic，向客户端返回 `Internal`。已确认的失败回复仍占用序号。可用 `liltwire_world_panics_total` 和 `liltwire_world_timeouts_total` 区分 panic 和派发超时。外部副作用需单独对账。

## 规则、归属与可选功能

- [`ConfigCenter`](src/config.rs) 发布完整且不可变的版本。每个 tick 只读取一次 `ConfigReader::current`。`changed` 允许跳过中间版本。使用原子替换发布最大 256 KiB 的 TOML 文件，读取限时 3 秒。示例每秒轮询一次，修改 `values.damage` 时将 `revision` 提高，伤害范围为 1 至 100。旧版本、同版本冲突和校验失败均保留上一份有效规则。
- 在生成的 Gateway 上通过 `LILTWIRE_DISCOVERY` 指向可信的文件快照，或直接调用 `Server::gateway_with_source`。开发模式最多允许 64 个不同的回环后端。仅对可互换实例自动均衡，已接入的会话继续使用原有归属。参见[服务发现](../liltwire-providers/README.zh-CN.md)。
- [`Authority::world`](src/authority.rs) 在启动和应用中间件执行前校验房间租约。宿主仍要验证玩家资格，维护心跳并在外部写入时核对归属代次。多个房间复用同一节点连接时集中续约。普通 TCP 示例只用于受信本机。跨主机接入时，由宿主建立并验证 TLS、QUIC 或 WebTransport 有序会话，再使用 `World::serve` 和 `Client::login`。

| Cargo 特性 | 能力 |
| --- | --- |
| 默认 | 提供 `prelude`、`network`、`game`、`gateway`、`cluster`、`tables`、`providers` 和 `observability`。无外部数据库要求 |
| `postgres`、`mysql`、`redis` | 启用共享存储及相应发现适配器。见[连接池与存档](../liltwire-storage/README.zh-CN.md) |
| `sql`、`fjall`、`sqlite` | `sql` 同时启用 PostgreSQL 和 MySQL。Fjall 支持嵌入式存储及服务发现。SQLite 仅用于服务发现 |
| `adapters`、`kubernetes` | 提供[基础设施接口](../liltwire-adapters/src/lib.rs)和可选的 Kubernetes 支持，具体实现与配置由宿主提供 |
| `providers`、`identity`、`otp`、`notification-alisms` | 按需选择服务提供方接口、身份登录、一次性验证码或短信接入 |
| `payment-alipay`、`payment-apple`、`payment-douyin`、`payment-quicksdk`、`payment-wechat-mini`、`payment-wechat-pay` | 分别启用支付渠道。宿主负责核对订单、去重和发放权益 |
| `full` | 包含身份登录、验证码、短信和上述全部支付渠道。存储、基础设施和遥测特性需单独选择 |
| `otlp`、`profiling` | 启用 OTLP 或 CPU 采样。还需配置运行时地址。默认保留本地日志。见[可观测性](../liltwire-observability/README.zh-CN.md) |

### 接入 Gateway 和 World 基础设施

启用 `adapters` 后，通过 `Server::with_gateway_adapters` 安装一次 [GatewayAdapters](src/infrastructure.rs)。为每个网关实例指定唯一 ID，在准入前校验完整的登录或重连帧。校验器返回可信身份信息，配置重放存储时还需返回票据 ID 和过期时间。World 仍会校验原始消息。允许新连接接管旧连接时，同时配置在线目录与控制通道，以便关闭原连接。

对可互换的 World，使用 `Server::gateway_with_discovery` 接入自定义目录。独立 World 可以通过 `with_registrar` 在启动后发布地址，续租失败时停止服务。通过 `readiness_probe` 添加快速依赖检查。全部检查通过后才会就绪，存活检查保持独立。

通过 `World::subscribe_sessions` 接收会话变化通知。如果消费者落后或玩家已重连，在处理旧连接的关闭事件前，请用 `online_generation` 核对当前代次。参见[会话事件测试](tests/session_events.rs)、[分离服务测试](tests/adapters.rs)和[适配器指南](../liltwire-adapters/README.zh-CN.md)。

对同一区域内的多个区服，用 `Server::gateway_with_routes` 绑定快照、路由表、入口路由号和适配器。验证器可在签发方调用 `World::verify_ticket`。参见[双区服接入测试](tests/scoped_gateway.rs)及[实现范围与剩余工作](../../docs/zh/README.md#会话路由与实现范围)。有状态房间使用 `Authority::ticketed_world` 校验区服与目录归属。

按账号发布时，通过 `GatewayAdapters::new_with_issuer` 返回已验证身份和签发后端，再调用 `Server::with_account_rollout` 获取运行服务和控制句柄。新登录按账号分组，重连保持已验证的原归属。见[名单、比例、A/B 曝光和回滚](../liltwire-gateway/README.zh-CN.md#灰度金丝雀蓝绿切流与-ab-测试)及[双 World 切流测试](tests/scoped_gateway.rs)。

### 排查命令等待

[调度器](src/world.rs) 先等待同一玩家的前一个处理器退出，再申请 World 并发名额。重连后的命令不会与旧处理器重叠，等待旧处理器时也不会占用全局名额。两次等待结束后会重新检查会话。如果连接钩子发生 panic，登录会在发送欢迎消息前失败，只有已完成连接回调的钩子会执行断开清理。参见[调度隔离测试](tests/dispatch_isolation.rs)。

## 验证与参考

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

[框架测试](tests/framework.rs) 覆盖内存连接、实际回环端口、编码边界和分离部署。[中间件测试](tests/middleware.rs) 覆盖过滤顺序、取消与生命周期。[配置测试](tests/config.rs) 覆盖规则更新和订阅关闭。[跨区测试](tests/realm_world.rs) 覆盖迁移期间的归属校验。网络测试需要本机回环监听权限。

设计参考了 Elura 的[快速开始](https://elura.rustyspottedcat.dev/zh/guide/quick-start)、[World 模块注册](https://github.com/Arion-Dsh/elura/blob/main/crates/elura-world/src/module.rs)、[单进程组装](https://github.com/Arion-Dsh/elura/blob/main/crates/elura-monolith/src/lib.rs)和[业务测试入口](https://github.com/Arion-Dsh/elura/blob/main/crates/elura-world/src/testing.rs)。Liltwire 使用自己的登录、分帧和 Gateway 上游协议，两者的线协议不兼容。

## 可选业务路由

在票据 World 调用 `.mount(profile_store)?` 注册 `profile.get`（60001）。启用 `api` 后改用 `.mount(services.clone())?`，其中 services 为 `Arc<business::Services>`，额外注册 `mail.claim`（60002）和 `leaderboard.page`（60003）。两种入口共用同一个档案路由，选择其一。分数视图仅含角色三元组和分数。每个服务实例使用独立榜单授权范围。

[HTTP 适配器](../liltwire-api/README.zh-CN.md)使用同一组服务。宿主实现 `Authorize`，在每次请求核对账号代次与处罚。启用 `moderation` 后向 WorldBuilder 的 `moderation` 传入服务，并在 GatewayAdapters.admission 添加相同服务。IP 由网关检查，设备由签发方校验。对在线账号执行撤销时同步提高所有签发方的最低代次。参考[跨通道测试](tests/business.rs)。

性能示例用 release 构建运行 `dispatch_perf`，以及启用 `matchmaking,economy,eventbus` 的 `business_perf`。后者只测内存队列与账本，无法推算外部数据库或公网容量。

[多玩家混合请求压测](examples/service_load.rs)支持配置客户端数和每人轮数。参数、指标和验收说明见[用户指南](../../docs/zh/user-guide.md#9-压测与结果判读)。

```sh
cargo +stable run --locked --release -p liltwire-app --features api --example service_load -- 32 200
```
