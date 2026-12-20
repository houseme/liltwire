# Liltwire

[English](README.md) · [实现分析与接入指南](docs/zh/README.md) · [Apache-2.0](LICENSE)

Liltwire 是面向多人在线游戏的 Rust 服务端框架。在 World 中定义类型化命令，由房间任务统一修改游戏状态，再把每名玩家可见的内容发给对应客户端。开发时可运行单进程服务，之后可将同一套玩法部署为独立的 Gateway 和 World。网络库、房间运行时和集群目录也可单独使用。

[框架用户指南](docs/zh/user-guide.md) · [贡献者开发指南](docs/zh/contributing.md)

## 在本机跑通一局游戏

使用 [Rust stable](rust-toolchain.toml) 和 Cargo。[工作区](Cargo.toml) 声明 Rust 1.100.1 和 edition 2024。TLS 依赖需要本机编译工具链。Protobuf 构建使用 `protox`，无需安装系统 `protoc`。示例无需外部账号服务、数据库或遥测接收器。

在仓库根目录执行以下命令，生成一个可编辑的双人协作游戏。请选择全新或空目录。在第一条命令末尾加上 `--dry-run` 可预览文件清单。启动后保持当前终端运行。

```sh
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game
cd ../my-game
cargo +stable test
cargo +stable run --bin monolith
```

在另一个终端进入生成的 `my-game` 目录。检查就绪状态，然后让两名玩家依次攻击同一个目标。

```sh
curl -i http://127.0.0.1:17001/readyz
cargo +stable run --bin play -- 1
cargo +stable run --bin play -- 2
```

默认规则下应返回 HTTP 204，并依次输出 `health=100 -> 99` 和 `health=99 -> 98`。伤害由服务端决定。[玩法模板](tools/liltwire-cli/templates/lib.rs) 中的 `Combat` 负责注册命令，`Encounter` 每个 tick 最多为每位玩家结算一次攻击。调整 `rules.toml` 中的伤害时需要提高版本号。重启示例将重置这一局。

要切换为分离部署，先按 Ctrl+C 停止单进程服务，再在游戏目录的两个终端依次执行 `cargo run --bin world` 和 `cargo run --bin gateway`。客户端命令保持不变。两种模式的客户端入口和管理端口分别为 17000 和 17001。分离模式下 World 使用 18000 和 18001。端口需要在启动前通过 `game.toml` 修改。

生成的项目以本地路径引用 `liltwire-app`。移动任一目录时请同步更新依赖路径。`config/players.key` 保存两个仅用于开发的凭据，已从 Git 排除。克隆生成项目后，可以用[已安装的 CLI](tools/liltwire-cli/README.zh-CN.md) 运行 `liltwire dev-keys --dir .` 补建缺失的凭据。

## 验证票据登录与网关推送

在仓库根目录运行[独立示例](crates/liltwire-app/examples/adapter_gateway.rs)。它在临时回环端口启动 World 和 Gateway，使用内存目录与消息总线，无需生成游戏项目或启动外部服务。

```sh
cargo +stable run --locked -p liltwire-app --features adapters --example adapter_gateway
```

预期输出为 `room=42 queued=1 players=1 sessions=1`。客户端校验类型化推送后登出，示例随后检查目录中的会话数是否归零。多区服归属与失败处理见[会话路由](docs/zh/README.md#会话路由与实现范围)。

## 工作区导航

| 项目 | 用途 |
| --- | --- |
| [liltwire-app](crates/liltwire-app/README.zh-CN.md) | 在 World 中定义类型化命令、中间件、生命周期钩子和版本化规则 |
| [liltwire-cli](tools/liltwire-cli/README.zh-CN.md) | 创建游戏、增加模块和路由、打包或查询配置表 |
| [liltwire](crates/liltwire/README.zh-CN.md) | 选择传输协议，设置帧及队列上限，使用负载编解码器 |
| [liltwire-game](crates/liltwire-game/README.zh-CN.md) | 运行固定步长房间、匹配玩家、计算视野、回放操作 |
| [liltwire-tables](crates/liltwire-tables/README.zh-CN.md) | 编译表格、建立索引，在 tick 边界切换不可变数据 |
| [liltwire-gateway](crates/liltwire-gateway/README.zh-CN.md) | 接入和恢复会话、选择后端、查询容量、迁移连接 |
| [liltwire-providers](crates/liltwire-providers/README.zh-CN.md) | 从文件、DNS 或存储更新网关路由，按需集成身份、通知与支付服务 |
| [liltwire-adapters](crates/liltwire-adapters/README.zh-CN.md) | 选择准入、在线状态、服务发现、消息总线与发件箱的实现 |
| [liltwire-cluster](crates/liltwire-cluster/README.zh-CN.md) | 调度房间、续租、整房迁移和跨服投递 |
| [liltwire-storage](crates/liltwire-storage/README.zh-CN.md) | 共享有界数据库连接池、保存快照、按条件更新业务数据 |
| [liltwire-logging](crates/liltwire-logging/README.zh-CN.md) | 异步写入和轮转本地日志，监控丢弃数量及 I/O 错误 |
| [liltwire-observability](crates/liltwire-observability/README.zh-CN.md) | 初始化日志、指标、OTLP 链路追踪和可选的 CPU 采样 |

开发玩法可从[应用开发指南](crates/liltwire-app/README.zh-CN.md)和[端到端测试](crates/liltwire-app/tests/framework.rs)入手。[脚手架代码](tools/liltwire-cli/src/scaffold.rs) 展示了 CLI 如何更新模块。另见[进阶框架指南](crates/liltwire-app/EVOLUTION.md)和[容器化部署](tools/liltwire-cli/templates/deploy/DEPLOY.md)。

## 按需接入业务服务

从 [15 个独立示例](docs/zh/user-guide.md#7-独立示例索引)选一个模块运行，再参考[多玩家并发与埋点队列压测](docs/zh/user-guide.md#9-压测与结果判读)验证运行行为。

在 `liltwire-app` 或生成工程中按表内名称启用功能，默认关闭。协议生成通过 CLI 使用。启用功能后仍需挂载服务、校验身份并提供持久化配置。[业务路由](crates/liltwire-app/src/business.rs)展示 HTTP 和长连接如何共用档案、榜单及邮箱。[结算测试](crates/liltwire-app/tests/settlement.rs)演示发奖前后重启及重放。

| 领域 | 模块 |
| --- | --- |
| 玩家服务 | [profile](crates/liltwire-profile/README.zh-CN.md) · [economy](crates/liltwire-economy/README.zh-CN.md) · [matchmaking](crates/liltwire-matchmaking/README.zh-CN.md) · [leaderboard](crates/liltwire-leaderboard/README.zh-CN.md) |
| 运营治理 | [trust](crates/liltwire-trust/README.zh-CN.md) · [moderation](crates/liltwire-moderation/README.zh-CN.md) · [ops](crates/liltwire-ops/README.zh-CN.md) |
| 持续运营 | [eventbus](crates/liltwire-eventbus/README.zh-CN.md) · [progression](crates/liltwire-progression/README.zh-CN.md) · [mailbox](crates/liltwire-mailbox/README.zh-CN.md) · [scheduler](crates/liltwire-scheduler/README.zh-CN.md) · [flags](crates/liltwire-flags/README.zh-CN.md) |
| 客户端与数据 | [api](crates/liltwire-api/README.zh-CN.md) · [protocol](crates/liltwire-protocol/README.zh-CN.md) · [analytics](crates/liltwire-analytics/README.zh-CN.md) |

```sh
cargo +stable test --locked -p liltwire-app --features api,moderation --test business
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement
cargo +stable run --locked -p liltwire-cli -- protocol tools/liltwire-cli/templates/lib.rs target/encounter-sdk --version 1
```

## 编译游戏配置表

回到仓库根目录。[表格工具和运行时](crates/liltwire-tables/README.zh-CN.md) 支持从 CSV、XLS、XLSX、XLSM、XLSB 和 ODS 构建可校验的二进制数据。请使用尚不存在的输出文件名。下列命令保留文本主键 `001`，查询示例会打印 `001` 和 `003` 的生命值加成。

```sh
cargo +stable run --locked -p liltwire-cli -- table pack crates/liltwire-tables/examples/items.csv items.bin
cargo +stable run --locked -p liltwire-cli -- table get items.bin items id 001 name
cargo +stable run --locked -p liltwire-tables --example lookup -- items.bin
```

游戏可以按列建立内存索引，在 tick 边界切换配置表版本。网络载荷可显式启用 [LZMA2 和 CRC32C](crates/liltwire/src/codec.rs)。双方需约定使用相同的负载格式，外层帧保持不变。旧客户端兼容路径可通过 `simd` 启用 `fearless_simd`，或选择 `simd-wide` 使用 `wide`。

## 运行网络示例

以下每个示例都会在本机临时端口启动客户端和服务端，校验回包后退出。TLS、QUIC 和 WebTransport 在内存中生成临时证书，客户端验证服务端身份。无需额外启动网关。

```sh
cargo +stable run --locked -p liltwire --no-default-features --features tcp --example tcp_echo
cargo +stable run --locked -p liltwire --no-default-features --features udp --example udp_echo
cargo +stable run --locked -p liltwire --no-default-features --features websocket --example websocket_echo
cargo +stable run --locked -p liltwire --no-default-features --features tls --example tls_echo
cargo +stable run --locked -p liltwire --no-default-features --features quic --example quic_echo
cargo +stable run --locked -p liltwire --no-default-features --features webtransport --example webtransport_echo
```

| 示例 | 演示内容 |
| --- | --- |
| [TCP](crates/liltwire/examples/tcp_echo.rs) | 有序长度帧、排空写队列和 EOF |
| [UDP](crates/liltwire/examples/udp_echo.rs) | 固定对端客户端和按来源地址回包的服务端 |
| [WebSocket](crates/liltwire/examples/websocket_echo.rs) | HTTP 升级、二进制消息和关闭帧 |
| [TLS](crates/liltwire/examples/tls_echo.rs) | TLS 1.3 握手、证书链和服务名验证 |
| [QUIC](crates/liltwire/examples/quic_echo.rs) | 可靠控制流和准入后的数据报 |
| [WebTransport](crates/liltwire/examples/webtransport_echo.rs) | HTTP/3 会话和客户端发起的双向流 |

## 持久化与诊断

依赖版本与共享特性由[根清单](Cargo.toml)统一管理。按需在 `liltwire-app` 上启用 `postgres`、`mysql`、`redis` 或 `fjall`。服务启动时创建连接池并跨玩家共享，同时控制各实例的连接总数。参见[数据库与连接池](docs/zh/README.md#数据库与连接池)及[玩家积分读写示例](crates/liltwire-storage/examples/player_store.rs)。

网关和新生成的服务默认向标准输出打印日志。设置 `LILTWIRE_LOG_DIR` 可在源码目录之外启用文件轮转。以下命令启动开发网关。如需实际游玩，请先在另一个终端运行[房间后端](crates/liltwire-gateway/examples/room_backend.rs)。

```sh
LILTWIRE_LOG_DIR="$HOME/liltwire-logs" cargo +stable run --locked -p liltwire-gateway -- serve room.toml
```

[日志与可观测性指南](docs/zh/README.md#日志与可观测性)涵盖日志保留、Prometheus、Protobuf 诊断、OTLP 和 Pyroscope。远端导出需要同时启用 Cargo 特性和对应的目标地址。请勿记录凭据或玩家消息负载。

## 验证工作区

在仓库根目录执行。集成测试会使用本机回环端口和临时目录。外部数据库测试需要显式启用，请按照[存储](crates/liltwire-storage/README.zh-CN.md)、[服务发现](crates/liltwire-providers/README.zh-CN.md)和[适配器](crates/liltwire-adapters/README.zh-CN.md)的说明配置一次性测试库。

```sh
cargo +stable test --locked --workspace --all-features
cargo +stable fmt --all --check
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable doc --locked --workspace --all-features --no-deps
cargo +stable run --locked -p liltwire-game --example arena
cargo +stable run --locked -p liltwire-cluster --example cluster_match
cargo +stable run --locked -p liltwire-gateway -- check gateway.toml
cargo +stable run --locked -p liltwire-gateway --example gateway_load -- 32 300 3000
```

[房间示例](crates/liltwire-game/examples/arena.rs) 验证匹配、移动和回放。[三进程示例](crates/liltwire-cluster/examples/cluster_match.rs) 验证整房迁移和收件箱确认。[回环压测](crates/liltwire-gateway/examples/gateway_load.rs) 启动 32 个客户端，每阶段各发送 300 次请求，单次超时为 3,000 毫秒，检查切换后端前后的回复是否连续。

## 部署边界

示例使用可信回环环境。开放公网访问前需要接入真实身份验证、受保护的传输和持久化存储。RC4 仅用于旧端兼容。单会话交接可保持前端连接。共享房间需要整房迁移，之后玩家按新归属重连并重新认证。协调器在内存中保存目录和信箱。上线前还需演练权威目录恢复、外部写入代次隔离与跨机故障。
