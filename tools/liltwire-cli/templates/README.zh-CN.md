# 双人协作游戏

[English](README.md)

两名认证玩家共同攻击一个目标。房间状态驻留内存，初始生命值为 100，重启模拟会重置这一局。示例使用明文回环连接和本机开发身份。请使用 Rust stable，在生成项目的根目录执行以下命令。

## 启动游戏

保留 Liltwire 框架源码目录。项目的 `Cargo.toml` 通过本地路径引用 `liltwire-app`，移动框架后请更新路径。若克隆游戏后缺少 Git 忽略的 `config/players.key`，测试前执行一次 `liltwire dev-keys --dir .`。需要安装 CLI 时，在框架仓库根目录执行 `cargo install --locked --path tools/liltwire-cli`。

先运行 `cargo test`。Rust 测试使用进程内的双工流，不占用监听端口。首次构建会生成 `Cargo.lock`。以下服务均在前台运行，按 Ctrl+C 停止。

<!-- all -->
**选择一种运行模式。** 两种模式共用客户端端口，切换前先停止当前服务。项目附带的部署清单采用分离模式。

<!-- end -->
<!-- monolith -->
### 单进程

模拟进程直接接受客户端连接。运行玩家时请保持此终端开启。

```sh
cargo run --bin monolith
```

<!-- end -->
<!-- split -->
### 分离运行 World 和 Gateway

先启动 World，再在另一个终端启动 Gateway。World 监听 `127.0.0.1:18000`，管理端口为 `18001`。Gateway 默认转发到 `game.toml` 指定的 World。仅在后端可互换时，才将 `LILTWIRE_DISCOVERY` 设为可信 TOML 发现快照的路径。

```sh
cargo run --bin world
cargo run --bin gateway
```

<!-- end -->
## 验证结果

客户端连接 `127.0.0.1:17000`。另开终端，确认就绪检查返回 HTTP 204 后依次运行两个玩家。

```sh
curl -i http://127.0.0.1:17001/readyz
cargo run --bin play -- 1
cargo run --bin play -- 2
```

使用默认规则且没有其他攻击时，应依次看到 `health=100 -> 99` 和 `health=99 -> 98`。tick 编号随运行时间变化。客户端读取最新状态、发起一次攻击，然后登出。端口冲突时，修改 `game.toml` 中的地址，同步更新探针后重启服务。

## 启用 TLS 与双向认证

默认使用回环明文。将每个进程的环境变量指向独立的 TOML 文件，使用顶层字段。PEM 文件路径相对该 TOML 文件，私钥只读挂载。服务端证书链以叶证书开头。修改后重启进程。

- 服务端 `LILTWIRE_LISTENER_TLS=config/tls/edge.toml`，填写 `cert`、`key` 路径。再加 `client_ca` 即要求客户端证书。
- 玩家进程 `LILTWIRE_CLIENT_TLS=config/tls/player.toml`，填写 `ca` 和服务端证书中的 `server_name`。启用 mTLS 时同时提供玩家的 `cert` 和 `key`。登录仍需玩家凭据。
- 管理接口 `LILTWIRE_ADMIN_TLS=config/tls/admin.toml`，填写 `cert`、`key` 和独立的 `client_ca`。上述 HTTP 探针需替换为带运维证书的 HTTPS 探针。

<!-- split -->
分离部署时，先在 World 进程设置 `LILTWIRE_LISTENER_TLS=config/tls/world.toml`，其中 `client_ca` 信任 Gateway 节点。Gateway 进程同时设置入口 `LILTWIRE_LISTENER_TLS` 和上游 `LILTWIRE_BACKEND_TLS=config/tls/upstream.toml`。上游配置沿用客户端字段，校验 World 的服务名，使用 Gateway 专属证书和私钥。

<!-- end -->
## 修改游戏规则

- `src/lib.rs` 定义 `Encounter` 和 `Combat`。客户端发送空的 `Hit` 请求，由服务端从已验证的会话中取得玩家身份。每 50 毫秒结算一次，每位玩家每步最多贡献一次伤害。同一步内的请求都收到本步的最终结果。`Inspect` 读取最新发布的状态。
- 模拟进程每秒检查一次 `rules.toml`。从初始规则开始，将顶层 `revision` 提高到 2，把 `[values]` 下的 `damage` 改为 3。建议用临时文件原子替换。日志确认更新后，每次命中消耗 3 点生命值。伤害范围为 1 到 100，非法、过期或同版本冲突的规则会保留上一份有效配置。
- `game.toml` 中的地址和容量在启动时读取。默认容量为 64，示例只提供两个账号。`config/players.key` 包含两份不同的 32 字节开发凭据，已从 Git 排除。请限制文件读取权限。对外提供服务前需接入真实账号校验、受保护的传输和持久化游戏状态。

## 增加业务模块和路由

在当前目录使用已安装的 CLI。先预览变更，再执行生成。

```sh
liltwire module inventory --dir .
liltwire route inventory.list_items --id 100 --dir . --dry-run
liltwire route inventory.list_items --id 100 --dir .
cargo test
```

新增第一条路由时，生成器在 `src/lib.rs` 挂载模块。在 `src/inventory/list_items.rs` 修改请求、响应、处理逻辑和测试。保留 Combat 挂载行和 `liltwire:routes` 标记，以便后续生成。模块与路由使用小写 snake_case，ID 必须唯一且在 1 到 65535 之间。示例已占用 1 和 2。CLI 检查 `Route` 字面量，宏和计算常量的冲突由 World 注册时检查。

## 可观测性和部署

Unix 上单体、World 和 Gateway 收到 SIGTERM 或 Ctrl+C 时进入正常停服流程。保留足够时间让会话和模块退出。需要固定路由的共享灰度策略时可启用 `adapters` 和一个存储特性，使用 `liltwire_app::rollout::RolloutStore`。宿主需要提供可信的首次登录和重连验证。

默认向 stdout 输出 INFO 日志。设置 `LILTWIRE_LOG_DIR` 可启用按 UTC 日期和大小轮转的文件日志，`LILTWIRE_LOG_STDOUT=false` 仅写文件。管理地址提供 `GET /metrics` 和 `GET /observability.pb`。需要远端导出时启用 `--features otlp` 并设置 `LILTWIRE_OTLP_ENDPOINT`，或在支持的目标平台启用 `--features profiling` 并设置 `LILTWIRE_PYROSCOPE_URL`。

Docker BuildKit、Compose 与本地 Kubernetes 的用法见生成项目中的 `DEPLOY.md`。部署清单只使用回环通信，在运行时挂载开发凭据。这一局保存在内存中，请保持单副本。

## 验证业务模块与生成 SDK

需要原生 Tellus actor 树时，在模块中通过 `liltwire_app::tellus` 实现 actor，用 `routes.tellus("parties", 64, root)?` 注册根节点。用 `cargo +stable test --features tellus` 验证项目。此特性默认关闭。使用本地客户端时先调用 `world.start().await?`，退出所有会话后调用 `world.stop().await?`。Server 自动管理生命周期。

在生成工程根目录运行 `cargo +stable test --features profile` 验证票据登录和档案路由。使用已安装的 CLI 运行 `liltwire protocol src ../game-sdk --version 1`，输出目录需与源码分离。只传入本次应用使用的静态协议声明。SDK 不会自动发现通过依赖挂载的路由。
