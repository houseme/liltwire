# 使用 Liltwire 开发第一款游戏

[English](../en/user-guide.md) · [实现指南](README.md) · [贡献指南](contributing.md)

[添加狂暴提示实战](quick-development.md) · [开发者指南](developer-guide.md) · [小规格 Spot 实机验证](spot-validation.md)

[Gateway TLS 与双向认证实战](gateway-tls.md) · [上线检查、告警与故障恢复](operations.md)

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

按请求处理的服务可以参考[奖励 actor](../../crates/liltwire-app/examples/reward.rs)。用 `Routes::actor` 串行处理多名玩家的修改，通过 `ask` 等待结果。超时前变更可能已经提交，需要在账本保存业务操作号，重试前核对收据。另见[背压、停服和压测](../../crates/liltwire-actor/README.zh-CN.md)。

需要 Tellus 原生监督树时，用 `cargo +stable test --features tellus` 验证新生成的项目。已有项目可在自己的 `[features]` 中添加 `tellus = ["liltwire-app/tellus"]`。把[组队示例](../../crates/liltwire-app/examples/tellus_party.rs)中的 `Party` 模块挂载到 World。注册后，本地测试需在登录前调用 `world.start().await?`，在客户端全部登出后调用 `world.stop().await?`。固定步长战斗与组队服务可同时运行。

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

## 6. 从一个角色开始接入业务

以下命令都在 **Liltwire 工作区根目录** 执行。先运行档案、邮件和转账示例。三个程序各自创建内存状态，退出即释放。要观察模块共用一个 World 时的行为，运行第四条命令。

```sh
cargo +stable run --locked -p liltwire-profile --example edit_character
cargo +stable run --locked -p liltwire-mailbox --example welcome_mail
cargo +stable run --locked -p liltwire-economy --example trade
cargo +stable test --locked -p liltwire-app --features api,moderation --test business
```

第一次档案更新后应看到 `revision=2 stale_write=false`。旧版本提交失败时，重新加载最新状态再计算差异。转账和邮件示例会重放同一业务请求并核对初次回执。网络异常时先查证原操作，换新请求号可能重复发奖。

接入自己的工程时，依次完成以下步骤。

1. 在生成工程中启用 `profile` 并执行 `cargo +stable test --features profile`。模板中的测试会创建票据 World，写入档案、签发一次性票据并读取自己的角色。默认对局仍使用本地开发凭据。
2. 用服务端已校验的区域、区服、角色三元组定位数据。启用 `api` 后，参考[跨通道用例](../../crates/liltwire-app/tests/business.rs)，把同一份 `Arc<Services>` 挂进 World 并传给 GameApi。它已注册档案、领奖和排行榜，不能再单独挂载同一档案路由。
3. 为部署接入真实 HTTP 会话验证、撤销和受保护的传输。仅将一次性票据用于长连接登录。使用持久化 Store 时，在启动阶段创建共享数据库池，独立经济体使用独立命名空间。
4. 在 tick 外持久化对局结果和待发意图，消费端按事件去重。参考[重启后恢复结算](../../crates/liltwire-app/tests/settlement.rs)，分别在发奖前后重开 Fjall，核对任务奖励和赛季奖励各生效一次。

### 跑通队伍、赛季和商城

在框架根目录执行一次离线联调。不需要真实玩家凭据、支付账户或数据库。示例会自行退出。

```sh
cargo +stable run --locked -p liltwire-app --features social,commerce,leaderboard --example live_services
```

预期输出为 `members=2 partitions=2 settled=1 purchases=1 notifications=1`。它验证两名玩家组队、两个分区完成结算，以及一笔购买只产生一次通知。示例退出后内存状态会消失。自己的游戏需要显式接入服务，并为持久数据选择存储后端。

| 你要确认的问题 | 操作与预期 |
| --- | --- |
| 网关和 World 是否可用 | 先查 World 的 18001，再查网关的 17001，最后用 play 发起实际攻击。启用管理端 mTLS 后改用[带运维证书的探针](gateway-tls.md) |
| 已付款但还未到账 | 保留订单号，交由受权运营人员核对原流水。避免重复下单。争议暂停时不自动补发，见[争议处理](production-readiness.md#支付争议与发货拦截) |
| 成绩暂时无法提交 | 扩容期间仍可查榜。保存原始结果及修订号，待新分区发布后按顺序重试。不要自行修改达成时间 |
| 聊天关闭后怎样举报 | 已收到的消息在留存期内仍可按消息号举报。角色仍可屏蔽或退出群组，复核只向授权员工开放 |
| 如何在小机器上验证 | 先在构建机生成目标程序，按[实机步骤](spot-validation.md)校验并串行执行。用独立压测评估目标在线人数 |

## 7. 独立示例索引

使用 `cargo +stable run --locked -p liltwire-模块名 --example 示例名`。这些样例都能独立退出，无需外部数据库。HTTP 示例需要允许回环监听，协议示例使用临时目录。

| 模块名 | 要验证的行为 | 示例名 |
|---|---|---|
| [profile](../../crates/liltwire-profile/README.zh-CN.md) | [并发修改档案](../../crates/liltwire-profile/examples/edit_character.rs) | `edit_character` |
| [economy](../../crates/liltwire-economy/README.zh-CN.md) | [转账与重放核对](../../crates/liltwire-economy/examples/trade.rs) | `trade` |
| [matchmaking](../../crates/liltwire-matchmaking/README.zh-CN.md) | [按位置整队匹配](../../crates/liltwire-matchmaking/examples/party.rs) | `party` |
| [leaderboard](../../crates/liltwire-leaderboard/README.zh-CN.md) | [冻结赛季并结算](../../crates/liltwire-leaderboard/examples/close_season.rs) | `close_season` |
| [mailbox](../../crates/liltwire-mailbox/README.zh-CN.md) | [离线投递与附件领取](../../crates/liltwire-mailbox/examples/welcome_mail.rs) | `welcome_mail` |
| [progression](../../crates/liltwire-progression/README.zh-CN.md) | [日常任务与奖励](../../crates/liltwire-progression/examples/daily_goal.rs) | `daily_goal` |
| [flags](../../crates/liltwire-flags/README.zh-CN.md) | [发布和回滚开关](../../crates/liltwire-flags/examples/rollout.rs) | `rollout` |
| [analytics](../../crates/liltwire-analytics/README.zh-CN.md) | [脱敏采集与排空](../../crates/liltwire-analytics/examples/export_session.rs) | `export_session` |
| [protocol](../../crates/liltwire-protocol/README.zh-CN.md) | [从路由源码生成 SDK](../../crates/liltwire-protocol/examples/inspect_schema.rs) | `inspect_schema` |
| [eventbus](../../crates/liltwire-eventbus/README.zh-CN.md) | [事件去重与顺序](../../crates/liltwire-eventbus/examples/consume_score.rs) | `consume_score` |
| [trust](../../crates/liltwire-trust/README.zh-CN.md) | [行为预算与证据](../../crates/liltwire-trust/examples/review_input.rs) | `review_input` |
| [moderation](../../crates/liltwire-moderation/README.zh-CN.md) | [处罚与解除](../../crates/liltwire-moderation/examples/lift_ban.rs) | `lift_ban` |
| [scheduler](../../crates/liltwire-scheduler/README.zh-CN.md) | [幂等调度窗口](../../crates/liltwire-scheduler/examples/daily_window.rs) | `daily_window` |
| [ops](../../crates/liltwire-ops/README.zh-CN.md) | [预演、确认与审计](../../crates/liltwire-ops/examples/preview_reward.rs) | `preview_reward` |
| [api](../../crates/liltwire-api/README.zh-CN.md) | [回环 HTTP 查询](../../crates/liltwire-api/examples/local_profile.rs) | `local_profile` |

## 8. 自动化验证

```sh
cargo +stable test --locked --workspace
cargo +stable test --locked --workspace --all-features
cargo +stable test --locked -p liltwire-app --features api --example service_load
cargo +stable test --locked -p liltwire-analytics --example ingest_load
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall,matchmaking,flags --test settlement
cargo +stable test --locked -p liltwire-protocol --test generate -- --include-ignored
RUSTDOCFLAGS="-D missing-docs" cargo +stable doc --locked --workspace --all-features --no-deps
```

压测程序自身的测试用 `--example` 单独执行。协议互通需要 Node.js、tsc 及已缓存的 Rust 依赖。工作区测试中被忽略的外部服务用例仅在可丢弃环境逐项启用，详见[验证说明](README.md)。不要对整个工作区直接启用全部忽略用例。

## 9. 压测与结果判读

```sh
cargo +stable run --locked --release -p liltwire-app --features api --example service_load -- 32 200
cargo +stable run --locked --release -p liltwire-analytics --example ingest_load -- 4 50000 1024
```

**[业务请求](../../crates/liltwire-app/examples/service_load.rs)** 的参数为客户端数（1–256）和每客户端轮数（至少 2），合计不超过 100 万次请求。每个玩家完成登录和一次预热后，在屏障处同时起跑。每轮依次读取自己的档案、榜单首页和领取同一份附件。首次领奖是写入，其后是重放。程序检查每人的回执稳定且最终只到账 7 个单位，120 秒后超时。输出吞吐和三类调用合并后的 P50、P95、P99。使用内存 World，排除了登录和退出开销，不能据此估算公网容量。

**[埋点采集](../../crates/liltwire-analytics/examples/ingest_load.rs)** 的参数为生产线程数（1–64）、每线程事件数（总计最多 1,000 万）和队列容量（1–65,536）。导出线程执行 JSONL 编码并丢弃输出字节。核对 `accepted + dropped = attempts`、成功导出数与接收数相同。比较容量 64 和 65,536，观察丢弃比例以及生产线程退出后的排空时间。丢弃量随调度变化，不要求每次出现丢弃。

其他负载依次测量即时和积压匹配、账本和发件箱，命令延迟与房间步长，TCP 网关，集群目录，在线目录与消息，临时 Fjall 和配置表。

```sh
cargo +stable run --locked --release -p liltwire-app --features matchmaking,economy,eventbus --example business_perf
cargo +stable run --locked --release -p liltwire-app --example dispatch_perf
cargo +stable run --locked --release -p liltwire-gateway --example gateway_load -- 32 300 3000
cargo +stable run --locked --release -p liltwire-cluster --example directory_load
cargo +stable run --locked --release -p liltwire-adapters --example adapter_perf
cargo +stable run --locked --release -p liltwire-storage --features fjall --example player_store -- fjall 512 4 4 32
cargo +stable run --locked --release -p liltwire-tables --example table_perf
```

比较改动时将同一个压测源码用于两版，固定工具链、特性、负载和机器，分开构建 release 程序。预热后交替运行 A1、B1、B2、A2，记录每轮吞吐、尾延迟、错误和积压，先确认两次基线稳定。若压测返回非零，先排查超时、端口权限和业务断言，失败样本不能当成有效吞吐。
