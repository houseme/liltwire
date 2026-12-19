# 使用 Liltwire 开发第一款游戏

[English](../en/user-guide.md) · [实现指南](README.md) · [贡献指南](contributing.md)

本指南面向用框架开发游戏的人。你将创建一个独立的 Cargo 项目，让两名玩家攻击同一个目标，在线调整伤害，再添加一条自定义命令。完成基本流程只需本机，无需数据库、网关集群或遥测服务。

## 1. 从源码创建项目

准备 Git、Rust stable 和 Cargo。[工作区](../../Cargo.toml) 要求 Rust 1.100.1 或更高版本。TLS 依赖可能需要本机 C 编译工具链和 CMake。以下命令使用终端执行。如果已有源码，请直接从仓库根目录执行第三条命令。

```sh
git clone https://github.com/houseme/liltwire.git
cd liltwire
rustc +stable --version
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game --dry-run
cargo +stable run --locked -p liltwire-cli -- init all --dir ../my-game
cd ../my-game
cargo +stable test
```

`--dry-run` 只列出计划写入的文件。选择全新或空目录。`all` 同时生成两种启动方式，也可以只选 `monolith` 或 `split`。第一次测试会生成游戏自己的 `Cargo.lock`。后续命令均在 `my-game` 目录执行，除非另有说明。

| 生成的文件 | 用途 |
| --- | --- |
| `Cargo.toml` | 通过本地路径依赖框架。移动目录后同步更新 `liltwire-app` 路径 |
| [`src/lib.rs`](../../tools/liltwire-cli/templates/lib.rs) | `Combat` 注册命令，`Encounter` 维护游戏状态并结算攻击 |
| [`src/bin/play.rs`](../../tools/liltwire-cli/templates/play.rs) | 登录、查询状态、攻击并登出 |
| [`game.toml`](../../tools/liltwire-cli/templates/game.toml) | 启动时读取监听地址与容量，默认容量 64 |
| [`rules.toml`](../../tools/liltwire-cli/templates/rules.toml) | 运行时可更新的规则和版本 |
| `config/players.key` | 两个本地测试身份，已从 Git 排除。请勿打印、提交或用于线上账号 |

## 2. 验证两名玩家共享一局

终端 A 启动服务并保持运行。

```sh
cargo +stable run --locked --bin monolith
```

终端 B 进入同一个游戏目录，依次执行。

```sh
curl -i http://127.0.0.1:17001/readyz
cargo +stable run --locked --bin play -- 1
cargo +stable run --locked --bin play -- 2
curl -fsS http://127.0.0.1:17001/metrics
```

就绪时返回 HTTP 204。默认规则下，第一名玩家看到 `health=100 -> 99`，第二名看到 `health=99 -> 98`。tick 数随运行时间变化。每个客户端先发 `Inspect` 再发 `Hit`，因此在只有这两次游玩时，`liltwire_world_commands_total` 应为 4。客户端退出后比赛继续，重启模拟才会重置生命值。

## 3. 不停服调整伤害

在服务运行期间将 `rules.toml` 的完整内容替换为下方配置。初始版本是 1，若已修改过，请选用更大的版本号。

```toml
revision = 2

[values]
damage = 3
```

服务每秒检查一次。看到 `applied rules revision 2` 后，再运行 `cargo +stable run --locked --bin play -- 1`。接续上一局且无其他攻击时，生命值应从 98 降至 95。有效伤害为 1 到 100，配置无效或同版本内容冲突时保留上一版。示例每 50 毫秒结算一次，同一玩家在同一步最多贡献一次伤害。

## 4. 添加自己的命令

按 Ctrl+C 停止服务。下面假定框架和游戏目录相邻，使用原仓库的 CLI，无需全局安装。

```sh
cargo +stable run --locked --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- module inventory --dir .
cargo +stable run --locked --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- route inventory.list_items --id 100 --dir . --dry-run
cargo +stable run --locked --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- route inventory.list_items --id 100 --dir .
cargo +stable test --locked registered_command
```

第一条路由会挂载模块。打开 [`src/inventory/list_items.rs` 的模板](../../tools/liltwire-cli/templates/route.rs)，生成的测试通过真实的内存客户端提交 `value = 42`，检查回包的玩家号与数值。把 `Request` 换成查询条件，`Response` 换成物品列表，处理器从 `ctx.player` 获取身份，随后同步改测试。若命令修改共享状态，按 `Hit` 的方式入队并等待房间确认。

命令号必须是唯一的非零 `u16`，示例已使用 1 和 2。保留生成标记。客户端和服务端必须同步更新 Postcard 消息结构。更多用法见 [CLI](../../tools/liltwire-cli/README.zh-CN.md) 和 [应用框架](../../crates/liltwire-app/README.zh-CN.md)。

## 5. 切换部署方式与排错

停止单进程服务，在两个终端依次运行 `cargo run --bin world` 和 `cargo run --bin gateway`。World 使用 18000 和管理端口 18001，Gateway 继续使用 17000 和 17001。复用第 2 步的客户端命令。若保留了新规则，重启后的首击应从 100 降至 97。

| 现象 | 处理 |
| --- | --- |
| 无法绑定端口 | 停止占用相同端口的旧实例，或修改 `game.toml` 并重启相关进程 |
| `/healthz` 返回 204，`/readyz` 返回 503 | 检查 World 是否已启动、网关目标地址是否一致、依赖探针是否通过 |
| 克隆游戏后缺少凭据 | 在游戏目录运行 `cargo run --manifest-path ../liltwire/Cargo.toml -p liltwire-cli -- dev-keys --dir .`。已有文件不会被覆盖 |
| 伤害没有变化 | 查看运行模拟的终端，确认编辑的是正确文件，版本递增且值合法 |
| 需要日志文件 | 启动前设置 `LILTWIRE_LOG_DIR`。默认输出到终端，无需远端收集器 |

示例仅用于可信本机回环。正式部署前请接入真实身份校验、受保护的传输与持久化，验证断线恢复。下一步可阅读[会话路由](README.md#会话路由与实现范围)、[存档与连接池](README.md#数据库与连接池)和[可观测性](README.md#日志与可观测性)。
