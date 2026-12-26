# Liltwire 开发路线图

[项目首页](README.zh-CN.md) · [实现与接入](docs/zh/README.md) · [贡献与验证](docs/zh/contributing.md)

本次核查基于 `0.1.0-beta.1`、`6520d75` 及本轮模拟验证改动。按 Cargo 元数据，27 个库或服务包和 1 个 CLI 共包含 102 个集成测试目标、57 个示例目标。测试目标和实际执行的用例数分开统计。

**尚未全部验收。** 按[原验收条件](#3-实施结果与验收边界)逐项核对，M1–M4 已有完整的本地验证，R1–R6、灰度和 P2 都有可运行实现。S1–S5 本地模拟基线已通过，双机 Spot 已验证跨主机接管和持续请求。真实支付、通知、移动设备和长时间容量仍需按下方计划独立验收。

### 下一阶段 S1–S5 模拟验证与真实验收

新增功能、重构和发布候选按[系统回归指南](docs/zh/regression.md)执行。开发时可调用 [`$liltwire-regression`](.agents/skills/liltwire-regression/SKILL.md)。PR、main 推送、`v*` 标签推送和手动运行共用[自动化工作流](.github/workflows/ci.yml)。跨机和真实渠道的证据另行核对。

按[本地模拟、跨机验证和真实验收方案](docs/zh/simulation.md)执行。先在本机检查业务不变量，再用隔离的双机 Spot 检查网络与进程边界。最终验收独立记录外部渠道和真实设备证据。

| 编号 | 验收场景 | 失败判据 |
| --- | --- | --- |
| S1 仲裁 | 单主 PostgreSQL 决定任期，模拟续租中断、并发接管和提交取消 | 旧任期仍能写入，未提交迁移生效，已确认状态或待投消息丢失 |
| S2 支付 | 本地渠道验证、百次回调、乱序、退款、履约与账本恢复 | 未核验订单入账、重复发放、流水或通知数量错误 |
| S3 移动端 | 固定种子弱网、后台中断、重连与过期后重登、浏览器 SDK | 副本回退、旧代次重新进入、恢复后状态不一致 |
| S4 通知 | 回环 Webhook、限流、服务端异常、丢失应答、重试和死信 | 同一事件产生重复效果，失败后无重试或无终态 |
| S5 持续负载 | 真实 TCP World、定时虚拟玩家、半程重连、跨机延迟分位数 | 应答序号、身份或重连数错误，进程异常或内存不足 |

2026-12-26 验证记录见[模拟报告](docs/zh/simulation.md)。本地 PostgreSQL 17 完成双进程自然过期与 4 项仲裁专项。100 次重复回调仅首次受理，6 档弱网均恢复到 tick 600，Chrome 和 iOS 模拟器通过两套 SDK，Webhook 重试后只产生一次效果。两台 1 核 512 MiB Spot 在 PostgreSQL 15 上完成任期切换，300.036 秒内 10 名玩家全部重连，29,480 次应答无错误，P99 为 0.9 毫秒。云资源已释放。

在 `e4a42ae` 上另做[双机 Spot 常驻服务复验](docs/zh/resident-operations.md#2026-12-26-上海双机-spot-复验)。两机交换主备完成四轮接管，首次新归属检查用时上界为 4.243–4.608 秒。强制退出原常驻进程后账本回执仍可核对。同期独立 World 完成 29,510 次应答，10 人全部重连，不能据此推断切换中的房间可无感迁移。

下一验收窗口以测试环境可用日为 T。T 验证支付宝和微信支付，T+1 验证 Apple IAP 和测试 Webhook，T+2 验证一台 Android 与一台 iPhone，T+3 复查证据。Android AVD 下载受阻，真实账号和设备尚未验收。72 小时虚拟时钟只验证协议时序。高并发短测不能替代长稳压测。

[CI](.github/workflows/ci.yml)增加 10 人重连冒烟和双进程 PostgreSQL 自然接管。基线 `55474ed` 加本轮变更的独立副本通过 647 项。依赖升级合入后，在 `6520d75` 加本轮变更上复跑，通过 648 项、失败 0 项、默认忽略 59 项。上述计数不能相加，外部后端和模拟器专项单独记录。远程 CI 未触发。

### 本次逐项核查

| 计划 | 核查结果与本次补齐 | 仍需完成 |
| --- | --- | --- |
| M1–M4 | 已实现计划停服封存、邮件双入口、有界乱序缓冲、协议变更检查。[首期清单](#2-首期交付与设计)列出失败用例 | 随变更持续回归 |
| R1 | 已实现单权威日志、增量模式、进程故障恢复及房间值代次检查。已补[独立最低修订号](crates/liltwire-cluster/README.zh-CN.md#独立最低修订号)，拒绝回退的全量与增量目录。[房间业务记录](docs/zh/production-readiness.md#房间业务记录的提交隔离)按同一修订号发布 | 单主 PostgreSQL 已验证双机租约仲裁。还需验证数据库自身故障转移、绕过房间索引的独立写入隔离、独立卷和掉电演练 |
| R2 | 独立 Gateway 与应用入口已接入 TLS 1.3、客户端证书、节点名册授权、管理面 mTLS 和独立网关换证。已测双网关离线撤销与重开、QUIC 和 WebTransport 原端口换证与会话连续性 | 实际网络分区、旧证书排空及运维证书权限审计 |
| R3 | 订单、核销、账本、邮件、Outbox 和死信审计已实现。[冲正](crates/liltwire-app/src/commerce/reversal.rs)支持同一订单多笔金额退款和履约中登记，完成履约并核实入账后审核扣回。[发货前争议](crates/liltwire-app/src/commerce/dispute.rs)支持暂停、放行或永久拦截 | 真实渠道核对、无法精确折算的金额、已启动履约的补偿及外部争议裁决 |
| 灰度 | 双人审批、历史记录、版本条件更新、错误率回滚和逐实例确认已有测试 | 在真实审批系统和多主机环境验证隔离、恢复时间和数据丢失窗口 |
| R4 | [只读归档迁移](crates/liltwire-leaderboard/src/league.rs)支持原分区数的整数倍扩分区，最后发布清单。验证并发重试、冲突拒绝、损坏检测与[独立 Fjall 重开](crates/liltwire-app/tests/settlement.rs) | [进行中赛季](crates/liltwire-leaderboard/README.zh-CN.md#进行中赛季扩分区)可扩容，迁移时计分与结算暂停。需实测目标规模下的暂停窗口和结算耗时 |
| R5 | 当前生成器和[历史生成器样本](crates/liltwire-protocol/tests/fixtures/f222a39)均已验证。[基线 CI](https://github.com/houseme/liltwire/actions/runs/51709962167) 成功，下载的 release-proof.toml 与本地记录逐字节一致 | iOS 模拟器已通过。补历史发行客户端、Android 浏览器和实机弱网测试 |
| R6 | [容量告警](crates/liltwire-app/src/capacity.rs)支持五类指标和[告警变化投递](docs/zh/operations.md#投递容量告警)，失败后用原 UUID 和序号补发 | 实测目标值班渠道接收和恢复通知，按[固定负载](#5-容量实测与后续工作)复测吞吐和尾延迟 |
| P2 | 在原有 `social`、`commerce` 基础上补充 [`SocialFeatures`](crates/liltwire-app/src/social.rs)，可单独关闭好友、队伍、公会和聊天。停用后仍可退出、屏蔽、举报和复核。已支持[按时间清理聊天及归档举报](docs/zh/operations.md#聊天留存与举报归档) | 同步同一区服策略、制定证据到期处置方案、验证大区服吞吐 |

### TLS 接入路径

- 独立网关参考 [gateway.toml](gateway.toml) 和[配置说明](crates/liltwire-gateway/README.zh-CN.md#gateway-tls-与-mtls)。`[tls]` 保护 TCP、WSS、QUIC 和 WebTransport。`client_ca` 要求客户端证书。原始 UDP 与该模式互斥。`[backend_tls]` 单独保护上游。`[admin_tls]` 要求运维证书并保持回环监听。
- 应用与生成工程参考[按进程配置](tools/liltwire-cli/templates/README.zh-CN.md#启用-tls-与双向认证)。证书验证和账号登录分别执行。集群以 `TlsListener::accept_authenticated` 返回的节点号调用 `serve_as`，由宿主维护允许的证书和区服名册。
- 独立进程的 `reload-tls` 从原路径读取配置，新材料解析或密钥配对失败时保留旧策略。更换证书后需验证新连接，再排空旧连接。应用模板换证使用重启。初始示例仍为回环明文，开启一段 TLS 不会自动保护另一段。

## 1. 当前架构与能力边界

在分离部署中，Gateway 完成准入和选服，World 核实身份与路由，再交给房间或业务服务。接入 `Authority` 的 World 还会在命令派发前检查房间租约。房间在固定步长内独占模拟状态。异步 I/O、发奖和跨服投递独立执行。输入被接收、在模拟中生效、业务数据持久化、客户端收到应答是四个不同的时点。恢复时必须分别核对。

| 领域及源码 | 已具备的能力 | 基线缺口和后续动作 |
| --- | --- | --- |
| [liltwire](crates/liltwire/src/lib.rs) | TCP、UDP、WebSocket、TLS、QUIC、WebTransport，帧及队列预算 | 传输库覆盖面大于应用入口。补浏览器实机、慢读、断流与连接回收矩阵 |
| [gateway](crates/liltwire-gateway/src/lib.rs) · [app](crates/liltwire-app/src/server.rs) | 票据、重连、会话交接、健康探测、灰度切流、单体和分离运行 | 多实例可共享撤销水位。原有重连票据仍绑定签发实例，实例永久丢失时重新登录 |
| [actor](crates/liltwire-actor/src/lib.rs) · [World](crates/liltwire-app/src/world/actors.rs) | 受监督的异步处理器、可选 Tellus 子树、限流与停止 | 持久状态需业务自行恢复。补崩溃时在途请求、重放与重启预算的联合演练 |
| [game](crates/liltwire-game/src/lib.rs) | 大厅、场景、固定步长、AOI、回放、输入冗余、预测、插值和弱网模拟 | 单帧副本遇到基线不符即请求全量。M3 支持有界缓冲，R6 记录固定丢包模型下的回退次数与视图滞后 |
| [cluster](crates/liltwire-cluster/src/directory.rs) · [storage](crates/liltwire-storage/src/lib.rs) | 区服目录、租约、整房迁移、信箱、房间存档及多后端 CAS | M1 用于排空重启。R1 增加持久模式和存档指针校验。独立数据库的其他业务提交仍需单独隔离 |
| [adapters](crates/liltwire-adapters/src/lib.rs) · [providers](crates/liltwire-providers/src/lib.rs) | 在线租约、发现、准入、推送、Outbox、身份、通知和支付适配 | 需要独立的部署配置、回调核对和跨节点故障验证。支付回调去重不能替代订单与发货核对 |
| [profile](crates/liltwire-profile/src/lib.rs) · [economy](crates/liltwire-economy/src/lib.rs) | 角色归属、版本迁移、条件写、资产、账本、转账和恢复 | 通用账本单命名空间串行。可按业务键对账并归档终态订单。后续按热点和容量评估分片 |
| [matchmaking](crates/liltwire-matchmaking/src/lib.rs) · [leaderboard](crates/liltwire-leaderboard/src/lib.rs) | 队伍、分段、位置与等待放宽，赛季冻结、排名和结算 | 保留内存匹配和单榜模式。R4 可选持久队列和分区结算，每分区最多 16,384 人，写入仍要处理整份分区记录 |
| [eventbus](crates/liltwire-eventbus/src/dispatch.rs) · [scheduler](crates/liltwire-scheduler/src/executor.rs) | 订阅水位、死信、定时窗口、失败重试及离线结算 | R3 增加待履约扫描、缺号查询和死信重放审计。处理成功到确认之间仍可能重复 |
| [progression](crates/liltwire-progression/src/lib.rs) · [mailbox](crates/liltwire-mailbox/src/lib.rs) · [api](crates/liltwire-api/src/lib.rs) | 任务、成就、邮件附件、HTTP 会话校验和共用账本 | M2 已补齐[应用路由](crates/liltwire-app/src/business.rs)的列表、阅读、删除和宿主侧领取核对。可选收件人索引支持跨玩家巡检，失败项需要告警 |
| [trust](crates/liltwire-trust/src/lib.rs) · [moderation](crates/liltwire-moderation/src/lib.rs) · [ops](crates/liltwire-ops/src/lib.rs) | 风险证据、处罚、权限、确认与审计 | 补人工复核、执行失败补偿和跨 World 撤销回执。风险分数仅用于复核 |
| [tables](crates/liltwire-tables/src/lib.rs) · [flags](crates/liltwire-flags/src/lib.rs) | 表格编译、版本切换、开关、实验分流 | 配置、业务实验与网关分组独立。补联合发布清单和兼容检查，回滚用更高修订号 |
| [logging](crates/liltwire-logging/src/lib.rs) · [observability](crates/liltwire-observability/src/lib.rs) · [analytics](crates/liltwire-analytics/src/lib.rs) | 日志轮转、本地指标、OTLP、采样和有界埋点 | 可按上游连接与代次关联，R6 支持队列年龄和采样时效。仍需演练告警路由。尽力投递的埋点不能用于财务对账 |
| [protocol](crates/liltwire-protocol/src/lib.rs) · [CLI](tools/liltwire-cli/src/main.rs) | 生成 Rust / TypeScript 客户端、工程、模块、路由和部署文件 | M4 提供静态契约比较，R5 固定旧版声明并验证生成 SDK。平台原生客户端仍需单测 |

## 2. 首期交付与设计

以下四项互相独立。优先级按数据恢复风险、用户可达性和变更成本排序。各项沿用现有 crate，不改变默认传输协议、持久化业务键或原有命令号。

| 编号 | 设计和接入点 | 验收条件 | 状态 |
| --- | --- | --- | --- |
| M1 计划重启 | 在目录锁内禁止继续受理操作并复制归属，锁外编码。保留已分配的最大代次、内部序号和区服。由宿主保管最新快照 | 迁移中或有未确认消息时拒绝封存。重开后同名节点无权写入，核对存档并接管后才能恢复。损坏、错区服和旧代次区间均拒绝 | 已实现 · [封存与恢复](crates/liltwire-cluster/tests/directory.rs) · [重开存档](crates/liltwire-cluster/tests/transfer.rs) |
| M2 玩家邮箱 | 在 `api` 特性下共用 HTTP 与 World 的列表、标记已读、领取和删除操作。只从认证上下文取角色 | 跨入口状态一致，越权失败，分页受限，未领附件不能删除，重复领取只入账一次，删除重试不复活邮件 | 已实现 · [双入口](crates/liltwire-app/tests/business.rs) · [批量核对](crates/liltwire-mailbox/tests/mailbox.rs) |
| M3 弱网视图 | 给有乱序需求的客户端提供独立的有界缓冲。仅应用基线与当前 tick 一致的增量，保留原来的单帧接口 | 倒序链补齐、重复不回退、超限请求全量、旧代次拒绝、坏帧不破坏已验证状态。确认只取已应用 tick | 已实现 · [顺序与异常](crates/liltwire-game/tests/netcode.rs) |
| M4 协议发布检查 | 在 CLI 复用静态描述，分别按命令和推送 ID 比较两个源码版本。只读检查可接入 CI | 只新增 ID 时通过。删除、改名、字段顺序或嵌套类型变化时列出受影响的 ID，进程非零退出。解析失败不可视为通过 | 已实现 · [CLI 回归](tools/liltwire-cli/tests/protocol.rs) |

### 首期接入约束

- **M1** 在停服窗口关闭准入，停止业务写入，排空信箱和迁移，冻结各房间并同步完整存档。调用 [`Coordinator::seal` 或 `Realm::seal`](crates/liltwire-cluster/README.zh-CN.md#计划重启) 后，宿主原子保存 `DirectorySnapshot::encode()` 的结果及对应的存档版本。新代次区间必须高于快照中的水位，至少为每个房间预留一个代次。重建时用 `inspect` 核对归属，再走 [recover_expired](crates/liltwire-cluster/src/transfer.rs) 和激活检查。遇到不确定状态保持停写。该路径不承诺掉电恢复、自动选主或跨进程排他。
- **M2** 挂载 `Arc<Services>` 前检查自定义路由号。`mail.list`、`mail.read`、`mail.delete` 分配 60004–60006。旧 HTTP 路由实现默认对新增入口返回 404。[玩家接口](crates/liltwire-api/README.zh-CN.md)每页最多 4 封，领取超时保持原邮件号。宿主用 [`Mailbox::reconcile_pending`](crates/liltwire-mailbox/README.zh-CN.md#恢复中断的领取) 对已知玩家每批核对 1–128 封，逐封检查结果，保留冲突的预留并处理后续邮件。新接入可开启 `Mailbox::indexed`，历史收件人需回填。
- **M3** 每个玩家可见范围和代次单独创建 [`BufferedReplica`](crates/liltwire-game/src/netcode/buffered.rs)。`push` 返回 `None` 时等待基线，只确认 `replica().tick()`。宿主限制解码字节数，超时清空等待队列并请求全量。输入 ACK 和视图 ACK 分开处理。
- **M4** 固定同一应用和功能组合，执行 [`liltwire protocol check BASELINE CANDIDATE`](crates/liltwire-protocol/README.zh-CN.md#发布前检查兼容性)，第一个路径是已发布版源码。静态扫描只覆盖解析器支持的类型。宏、别名、跨文件推导、业务语义和客户端实机兼容仍需独立验证。

## 3. 实施结果与验收边界

| 优先级与依赖 | 规划目标 | 验收条件 |
| --- | --- | --- |
| P0 · R1，依赖 M1 | **非计划重启与写入隔离**。在单个权威存储中记录代次分配、迁移决定和归属变更。先落盘再应答。外部写入在提交时校验代次和租约 | 在预留、落盘、提交、应答各点终止进程，恢复结果唯一。旧节点迟到写入被拒，消息可由持久日志补投。没有可靠仲裁时保持单一权威 |
| P0 · R2，可并行 | **会话与部署**。持久化账号撤销下限，建立多签发方失效通知及核对机制，接入受保护的节点链路、凭据轮换和管理面访问控制 | 两个 Gateway、两个 World 演练撤销、重连、旧节点离线再加入、灰度回滚，旧代次无法重新进入。日志无票据和玩家正文 |
| P0 · R3，依赖 M2 | **发奖、订单与事件恢复**。打通支付核对、订单状态、账本、邮件和 Outbox。按原请求号追踪待处理项，为死信重放留审计记录 | 在扣款后、发货后和确认前分别中断并重放，最终余额和流水一致。冲突、漏单、积压能按业务号定位，人工补偿可追溯 |
| P0 · 发布与演练，依赖 R1、R2 | **灰度审批和故障演练**。为共享发布策略保留操作者、目标、历史版本和结果，按业务错误率决定何时撤回 | 模拟灰度组故障、单副本失联和上次策略过期。滞后副本停止准入，健康节点能以更高版本回滚。对照恢复时间和允许丢失的数据窗口验收 |
| P1 · R4，依赖 R1、R3 | **匹配与赛季**。保留队伍票据和成局意图，重启先查原房间，补赛季分区、迟到结果和归档工具 | 重试不重复开房，整队只入一局。满分区无静默丢分，重开存储后重放结算不重复发奖 |
| P1 · R5，依赖 M3、M4 | **客户端与发布**。加入新旧 SDK 互通、浏览器端弱网测试、配置与协议版本联合检查。在现有默认、单特性、全特性和生成工程检查基础上，加入固定基线的兼容性检查 | 旧客户端仍可登录、收推送和重连。破坏性变更阻断发布。每次候选版本保留可复现的配置和回滚结果 |
| P1 · R6，贯穿各期 | **容量与观测**。聚合租约剩余时间、队列年龄、重放次数、满载拒绝及视图全量率。先测量再改热点 | 固定工作负载、机器与构建参数，记录吞吐、P50/P95/P99、RSS、失败与丢弃。基线漂移过大时重测，不做提速归因 |
| P2 · 按游戏需求选用 | **业务扩展**。候选模块包括好友和屏蔽关系、持久队伍与公会、聊天与举报、商品目录和库存。先明确角色范围、容量、保留期限与审计责任 | 每个模块独立开启。聊天接处罚和限流，商店接 R3，组队接 R4。先提供可运行示例和失败用例，再决定是否提取独立包 |

### 已落地的功能与使用顺序

| 计划 | 代码及实测依据 | 接入和恢复限制 |
| --- | --- | --- |
| R1 单一权威 | [持久目录](crates/liltwire-cluster/src/directory/journal.rs) · [提交边界](crates/liltwire-cluster/tests/directory.rs) · [大存档恢复](crates/liltwire-app/tests/crash_recovery.rs) | 使用独占目录，首次显式 `Create`，重启用 `Resume(可信最低修订号)`。所有旧租约失效，已提交迁移保留目标，预留未提交则保留源端。读取 `owners()`，逐房核对、接管，再按可信最低 tick 读取 `RoomArchive`。发布失败后保持停写 |
| R2 账号和链路 | [撤销与通知](crates/liltwire-app/src/infrastructure.rs) · [多网关测试](crates/liltwire-app/tests/scoped_gateway.rs) · [静默连接与故障](crates/liltwire-app/tests/session_governance.rs) · [上游 TLS](crates/liltwire-gateway/tests/handoff.rs) | 所有签发方和 Gateway 使用同一个 `AccountVersionStore`。设置 `account_versions` 后改用 `issue_checked`。先持久化撤销下限再通知，失败按原代次重试。新连接可切换 TLS 身份，已建立的连接需排空。管理端口保持回环或独立管理网络 |
| R3 账本和履约 | [商户状态](crates/liltwire-app/src/commerce.rs) · [渠道测试](crates/liltwire-app/tests/checkout.rs) · [原生 SQL](crates/liltwire-economy/tests/payment_atomic.rs) · [重放审计](crates/liltwire-app/src/repair.rs) | 使用 `commerce`。先预留库存和价格，核对签名、渠道、交易、金额、环境与付款人后记为已付款。再以原订单号完成账本、回执邮件和 Outbox。独立效果可重放。死信先查 `Subscription::next_sequence`，再由运营人员通过 `ReplayBook` 重放，未知结果交独立管理员核对 |
| 灰度发布 | [审批和历史](crates/liltwire-app/src/rollout.rs) · [失联、降级与回滚](crates/liltwire-app/tests/rollout_store.rs) | 所有读端升级后再启用 `publish_approved`。操作人与审核人必须不同，宿主将审批单绑定到目标环境和完整策略。先保存旧记录，再按修订号替换当前版本。已审计的版本不允许普通发布覆盖。错误率达到阈值时按同一观测版本回滚，拒绝迟到的窗口 |
| R4 接管和结算 | [持久匹配](crates/liltwire-matchmaking/src/durable.rs) · [队列重开](crates/liltwire-matchmaking/tests/matchmaking.rs) · [分区赛季](crates/liltwire-leaderboard/src/league.rs) · [全局排名测试](crates/liltwire-leaderboard/tests/leaderboard.rs) | 在同一作用域中使用单调票据号和预留的全局房间号。先保存成局意图，重开后查原房间。角色号取模分区，迟到宽限期只允许补交赛季内达成的分数。先冻结全部分区，再按全局名次发奖，结算后逐分区导出 |
| R5 发布门禁 | [固定版本样本](crates/liltwire-protocol/tests/fixtures) · [配置联合校验](tools/liltwire-cli/src/release.rs) · [浏览器测试](crates/liltwire-app/tests/browser.rs) · [CI](.github/workflows/ci.yml) | 在相同功能组合下比较源码，核对协议号、规则修订、必需接口和回滚版本。生成校验记录随构建保存。旧版声明生成的客户端与当前 World 互通。规则取值还需业务校验，版本号本身不会替换线上配置 |
| R6 容量观测 | [指标采样](crates/liltwire-app/src/capacity.rs) · [管理端口测试](crates/liltwire-app/tests/framework.rs) · [模拟](crates/liltwire-game/examples/view_load.rs) | 后台采集目录、发件箱、副本与重放计数，通过 `Server::with_capacity_metrics` 暴露在已有的 `/metrics`。监控采样是否过期，禁止把玩家号、订单号或正文作为指标标签 |
| P2 社交和商城 | [社交模块](crates/liltwire-app/src/social.rs) · [持久化回归](crates/liltwire-app/tests/social.rs) · [联动示例](crates/liltwire-app/examples/live_services.rs) | `social` 和 `commerce` 默认关闭。社交使用经核验的角色，同区服好友、屏蔽、队伍、公会、私聊和群聊共享一份有界记录。举报保留证据和处理结果。商城使用独立商户存储，禁止客户端直接指定发放数额 |

### 生产准备阶段的新增能力

| 目标 | 入口与状态 | 上线约束 |
| --- | --- | --- |
| 缓解目录写放大 | [增量存储](crates/liltwire-cluster/src/directory/journal.rs)和[故障测试](crates/liltwire-cluster/tests/directory.rs)已落地 | 默认仍为原全量格式。可在新目录启用 `Coordinator::incremental` 或 `Realm::incremental`，使用匹配的基础快照和增量文件进行恢复。升级前核对[格式和备份边界](crates/liltwire-cluster/README.zh-CN.md#可选增量模式) |
| 商户归档 | [归档与容量](crates/liltwire-app/src/commerce/archive.rs)提供 `stats`、`terminal_orders`、`archive` 和 `archive_record` | 1,024 个名额只计算活跃日志内订单。归档前升级所有读写进程。已取消、已完成履约或已裁决永久拦截的订单可移出，原始订单、库存、去重索引和收据需一致保留 |
| 退款和拒付 | [业务号对账](crates/liltwire-economy/src/lib.rs) · [冲正审核](crates/liltwire-app/src/commerce/reversal.rs) · [并发及重开测试](crates/liltwire-app/tests/commerce.rs) | `commerce,ops` 支持整单退款、按件退款、逐笔金额退款和最终拒付的游戏币回收。宿主核实渠道结果，另一名管理员批准。余额不足时保留拒绝流水并人工复核。不会发起外部退款或自动回补库存 |
| 发布回执 | [逐副本确认](crates/liltwire-app/src/rollout.rs) · [换实例和错误策略测试](crates/liltwire-app/tests/rollout_store.rs) | 使用每次启动唯一的实例名。发布端检查 `missing_replicas`，再以同一预期修订号做条件发布。安装回执和当前健康检查分别验收 |

### 最短联调路径

以下示例在内存中完成建队、公会邀请、聊天、匹配、分区结算和订单重试。离线付款结果只用于示例。预期输出为 `members=2 partitions=2 settled=1 purchases=1 notifications=1`。

```sh
cargo +stable run --locked -p liltwire-app --features social,commerce,leaderboard --example live_services
cargo +stable test --locked -p liltwire-app --features social,commerce,ops,fjall --test commerce --test social --test checkout --test session_governance --test rollout_store --test crash_recovery
cargo +stable test --locked -p liltwire-matchmaking --features fjall
cargo +stable test --locked -p liltwire-leaderboard
cargo +stable test --locked -p liltwire-app --test browser -- --include-ignored
cargo +stable run --locked -p liltwire-cli -- protocol release crates/liltwire-protocol/tests/fixtures/encounter_v1.rs tools/liltwire-cli/templates/lib.rs tools/liltwire-cli/templates/rules.toml tools/liltwire-cli/tests/fixtures/encounter-release.toml
```

浏览器测试需要 `tsc` 和本机 Chrome，可设置 `LILTWIRE_CHROME` 指定可执行文件。使用隔离的临时用户目录，WebSocket 仅接受测试页面的 Origin。真实支付和公网部署的接入顺序见[生产验收说明](docs/zh/production-readiness.md)。

## 4. 验证与发布门槛

在仓库根目录使用 Rust stable。回环测试需临时端口，文件测试使用临时目录。默认套件验证特性隔离，全特性套件验证组合。零个测试不计为行为验证。

```sh
cargo +stable test --locked -p liltwire-cluster
cargo +stable test --locked -p liltwire-api
cargo +stable test --locked -p liltwire-mailbox --test mailbox
cargo +stable test --locked -p liltwire-app --features api --test business
cargo +stable test --locked -p liltwire-game --test netcode
cargo +stable test --locked -p liltwire-protocol -p liltwire-cli
cargo +stable fmt --all --check
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable test --locked --workspace
cargo +stable test --locked --workspace --all-features
RUSTDOCFLAGS="-D warnings -D missing_docs" cargo +stable doc --locked --workspace --all-features --no-deps
git diff --check
```

外部数据库按[存储](crates/liltwire-storage/README.zh-CN.md)、[适配器](crates/liltwire-adapters/README.zh-CN.md)及[服务提供方](crates/liltwire-providers/README.zh-CN.md)的说明使用独立一次性实例。区分本机回环、外部后端、跨主机故障和真实客户端结果。任何一组通过都不能替代其他组。

### 社交归档和容量告警验证（57506e1）

[基线远程 CI](https://github.com/houseme/liltwire/actions/runs/51850716629) 已通过，覆盖 `aabbbd7`。在该基线加本轮两个功能提交的独立副本中，全特性测试 637 项通过、0 失败、52 项默认忽略。格式、严格 Clippy 和严格 Rustdoc 通过。未重跑外部数据库专项或实际通知服务。

- P2 [社交测试](crates/liltwire-app/tests/social.rs)填满 512 个举报名额后，验证仅已复核且消息已退出历史的记录可归档。通过 Fjall 重开、冲突中断、并发重试、跨区服隔离和去重绑定损坏检查。清理聊天不会删除留存的举报证据。
- R6 [容量测试](crates/liltwire-app/tests/framework.rs)覆盖初始健康静默、告警变化、采样过期、队列满、应答丢失与重开后重放。发布成功代表事件总线已接收。宿主仍需配置通知接收方和去重策略。

```sh
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
cargo +stable test --locked -p liltwire-app --features eventbus,fjall --test framework capacity_
```

### 发货争议与拦截验收（1c2f621）

本地全特性回归 632 项通过、0 项失败、52 项默认忽略。另行运行 PostgreSQL 17、MySQL 8.4 的 2 项支付测试，其他 50 项忽略用例本轮未跑。已通过格式、严格 Clippy、严格 Rustdoc 与 Git 差异检查。本轮使用离线渠道验证器和本机隔离数据库，未接入真实支付渠道或运行远程 CI。

- R3 通过商户日志条件写在暂停争议与首次发货之间确定唯一结果。争议暂停后不自动补发。独立管理员放行后按原订单号履约，永久拦截后仍保留交易和通知绑定。已开始发货时必须按原流水对账，不能再承诺拦截成功。
- [商城测试](crates/liltwire-app/tests/commerce.rs)覆盖并发竞争、重开、审核权限、冲突决定、归档去重与未入账退款结案。[SQL 测试](crates/liltwire-app/tests/checkout.rs)核对永久拦截后无新增购买入账、邮件或 Outbox 事件。升级前阅读[操作说明](docs/zh/production-readiness.md#支付争议与发货拦截)。

```sh
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test commerce --test checkout
cargo +stable test --locked -p liltwire-app --features commerce --test commerce --test checkout
```

### 房间业务记录验收（9c48c7b）

本地全特性回归通过 626 项、失败 0 项、默认忽略 52 项。已另行执行 PostgreSQL、MySQL 和 Redis 的 3 项房间业务记录测试，其他 49 项本轮未重跑。格式、严格 Clippy、严格 Rustdoc 和 Git 差异检查通过。未运行远程 CI。

- R1 [提交实现](crates/liltwire-app/src/recovery.rs)支持单房间最多 64 个命名值。先上传不可变数据，再在目录中同时发布多个业务值与可选快照。单独更新快照保留已有记录。接入前升级所有读写端，首次发布命名记录后切换到 LWA2。
- [恢复测试](crates/liltwire-app/tests/crash_recovery.rs)在 Fjall、PostgreSQL 17、MySQL 8.4 和 Redis 上核对旧数据可见性、竞争提交、重复发布、迁移预留与旧持有者拒绝。Fjall 另测租约过期、子进程异常退出、内容损坏、记录数量和字节预算。外部数据库使用本机临时实例，尚未覆盖跨机分区和真实断电。

```sh
cargo +stable test --locked -p liltwire-app --features fjall --test crash_recovery
```

### 多笔退款与履约核对验收（6fc37c6）

本地全特性回归通过 622 项、失败 0 项、默认忽略 49 项。本轮未重跑忽略项、真实渠道和远程 CI。格式、严格 Clippy、严格 Rustdoc 和 Git 差异检查通过。

- R3 对同一订单的每笔已核实退款分配独立案例号。按冻结订单的金额比例精确折算游戏币，无法整除时拒绝自动扣回。所有案例共享同一累计额度，已人工结案的退款仍占额度。审批、重放和巡检游标使用案例号。
- 已测同一订单多笔独立审批、归档后并发超额、应答丢失与 Fjall 重开、错误金额及币种、等待发货与通知队列阻塞。履约中登记不会中止发货。原账本尚未确认时不允许扣回。见[操作与升级步骤](docs/zh/production-readiness.md#同一订单多笔退款与履约中登记)。

```sh
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test commerce --test checkout
```

### 赛季扩容与历史 SDK 验收（2418532）

本地全特性回归通过 618 项、失败 0 项、默认忽略 49 项。忽略项中另行验证 5 项，剩余 44 项本轮未执行。格式、严格 Clippy、严格 Rustdoc 和 Git 差异检查通过。尚未推送或执行本轮远程 CI。

- R4 新增 `League::expand` 和 `League::partitions`。开放赛季可以扩到原分区数的整数倍，最多 256 个分区。迁移时保留旧榜查询，暂停写入与结算。已测连续扩容、冲突中断后重开、旧写入者隔离、版本兼容、计分及结算竞争，以及迁移后的归档和奖励去重。升级和输入重试见[运维手册](docs/zh/operations.md)。
- R5 使用历史提交 `f222a39` 的生成器产出并固定两份 SDK 样本。浏览器直接编译历史 TypeScript 编解码器。Rust 旧路由绑定复用当前运行时。单独执行 Chrome 和 SDK 的 5 项测试均通过。样本来源及复验步骤见[协议文档](crates/liltwire-protocol/README.zh-CN.md#固定历史生成器的互通测试)。还需验证实际发行包、移动端和真实网络条件。

```sh
cargo +stable test --locked -p liltwire-leaderboard
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement
cargo +stable test --locked --workspace --all-features --test browser --test generate -- --ignored
```

### 网关换证与按件冲正验收（66a5771）

本地全特性测试 614 项通过、0 失败、47 项默认忽略。QUIC 单特性测试 6 项通过。格式、严格 Clippy、严格 Rustdoc 和 Git 差异检查均通过。本轮只验证本地环境，未重新运行忽略项、外部支付或远程 CI。

- R2 新增[传输层换证用例](crates/liltwire-gateway/src/frontends/tests.rs)。QUIC 和 WebTransport 换证后，已建立的连接能继续操作原计数器，新连接拒绝原客户端证书和旧服务端信任根。独立 Gateway 同时开启 TCP、WSS 和两种 UDP 传输时可执行 `reload-tls`。不同入口依次切换，仍需排空旧连接。见[操作手册](docs/zh/gateway-tls.md)。
- R3 [按件部分退款](crates/liltwire-app/tests/commerce.rs)要求渠道终态已由宿主核实，使用冻结订单计算金额和游戏币，独立管理员批准后才回收。已验证归档、金额不符、重复提交、并发、应答丢失和 Fjall 重开。当时的按件接口使用订单号作为案例号，后续多笔退款使用独立案例号。见[冲正操作](docs/zh/production-readiness.md)。

```sh
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway --test tls
cargo +stable test --locked -p liltwire --no-default-features --features quic --test quic
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test commerce --test checkout
```

### 独立修订号、归档与告警验收（60b8248）

基于 `50b84ab` 的本地改动执行全特性测试，612 项通过、0 失败、47 项忽略。通过格式、严格 Clippy、严格 Rustdoc 和 Git 差异检查。远程 CI 证据仅对应 `50b84ab`，不覆盖工作区新增代码。

```sh
cargo +stable test --locked -p liltwire-cluster independent_floor
cargo +stable test --locked -p liltwire-leaderboard
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement partitioned_awards
cargo +stable test --locked -p liltwire-app --features adapters --test framework capacity_
```

- R1 验证已应答的增量写入不能通过恢复旧快照回退。独立记录损坏会封停目录。每次启动均需在提供服务前接入保护，同时回滚两份存储仍有风险。
- R4 归档使用独立键空间，目标分区数最多 256。保留源数据直至复核完成。未发布分片可能占用空间，清理前需要核对引用。
- R6 通过真实 HTTP 抓取及虚拟时钟核对告警出现、过期与恢复。见[监控接入](docs/zh/operations.md)。

### TLS 与业务模块验收记录（50b84ab）

```sh
cargo +stable run --locked -p liltwire-gateway -- check gateway.toml
cargo +stable test --locked -p liltwire-gateway --test tls
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway shared_client_ca
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement partitioned_awards
cargo +stable test --locked -p liltwire-app --features adapters --test framework capacity_
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
```

| 核查对象 | 本轮本地证据 |
| --- | --- |
| 工作区 | 默认特性 484 通过、0 失败、3 忽略。全部特性 608 通过、0 失败、47 忽略。两组有重叠。严格 Clippy、rustfmt、严格 rustdoc 及 Git 差异检查通过 |
| [独立进程与集群](crates/liltwire-gateway/tests/tls.rs) | TLS、WSS、上游 mTLS、控制连接与迁移、换证失败保留旧证书、新连接使用新证书、节点冒用被拒绝。[QUIC 和 WebTransport](crates/liltwire-gateway/src/frontends/tests.rs) 验证无证书被拒绝、合法证书收发成功 |
| [应用入口](crates/liltwire-app/tests/tls.rs) | 入口拒绝明文、缺证和错误 CA，管理接口拒绝无证书请求。上游缺证导致就绪状态 503。双网关和双 World 验证旧代次无法重连，离线节点在持久存储重开后拒绝旧身份 |
| 生成工程 | `init all` 生成后离线构建各二进制，2 个库测试通过。单独启动 World 与 Gateway，两个 HTTPS 管理端点均可读取指标。明文登录失败，两个合法玩家依次使生命值从 100 降至 99、98 |
| [社交模块](crates/liltwire-app/tests/social.rs) | 使用同一份存储切换运行策略。关闭好友和队伍后，公会可继续邀请与聊天。关闭聊天后仍可举报历史消息，已停用的功能不会清空关系和证据 |
| 客户端与发布 | 单独启用 TCP、TLS、WebSocket 分别通过 15、6、7 项。额外运行 Chrome 和 SDK 的 3 个忽略项，全部通过。旧协议检查通过，本地生成发布校验记录，协议从 1 到 2，回滚修订为 1 |

47 个默认忽略项中另行执行了上述 3 个客户端测试，其余 44 项本轮未重跑。没有触发远程 CI 或上线。以下历史记录单列。

### 上一轮本地验收

以下结果保留自 `8557931` 的验收记录，使用 Rust stable 1.101.0。默认和全特性有重叠。

| 验证 | 本地结果 |
| --- | --- |
| 工作区默认特性 | 475 通过，0 失败，3 忽略 |
| 工作区全部特性 | 595 通过，0 失败，47 忽略 |
| 另行执行 47 个忽略项 | 41 项独立数据库、队列、连接池、计时及相关测试，3 项 Redis Cluster，2 项 SDK 工具链，1 项 Chrome。全部通过 |
| 后端 | PostgreSQL 17、MySQL 8.4 使用独立临时容器，独占用例使用新数据库。Redis 单机使用临时 Unix 套接字，三节点集群绑定回环，集群总线启用 TLS。测试后停止临时服务 |
| 故障 | 子进程分别在预留、提交同步前、应答前退出。另测增量文件错配、损坏拒绝回退、跨 32 个脏房间合并、归档中断及冲正应答丢失后的恢复 |
| 客户端 | 旧版协议声明生成的 Rust 客户端调用当前 World。Chrome 通过真实 WebSocket 测试登录、推送、延迟应答、断线重连和登出。覆盖了固定延迟及断线，未覆盖移动端实机 |
| 工程与发布 | 从 CLI 新生成的独立工程启用 `commerce,social,ops,fjall,tellus` 后 2 项库测试通过。旧版 3 条业务接口兼容。发布检查生成源码和配置摘要。严格 Clippy、rustfmt、严格 rustdoc 与 Git 差异检查通过 |

## 5. 容量实测与后续工作

### 固定输入下的视图恢复

[view_load](crates/liltwire-game/examples/view_load.rs) 比较普通 `Replica`（A）和 `BufferedReplica`（B，最多 8 个等待基线）。每组 50,000 步，每步 20 毫秒，64 个实体。随机种子 17，固定延迟 15 毫秒，抖动 8 毫秒，18% 的包额外延迟 60 毫秒。每 32 步固定发送一个全量帧，其他帧依赖前一步。为保持发送计划一致，`NeedFull` 不触发额外发送。该计数是请求信号次数，不能换算为实际节省的字节数。

在 macOS 本机使用同一个 release 二进制。首次单次采样无丢包的 A1 和 A2 吞吐相差约 32%，舍弃该轮计时归因。预热后按 A1、B1、B2、A2 复测，每组连续运行 7 次。下表为各列中位数。循环吞吐包含模拟与编码，接收耗时包含解码和应用。视图滞后按模拟时间计算。峰值常驻内存是同一进程依次执行三种丢包率的最大值。全部测试均无容量拒绝和运行错误。

```sh
cargo +stable build --locked --release -p liltwire-game --example view_load
target/release/examples/view_load plain
target/release/examples/view_load buffered
for mode in plain buffered buffered plain; do
  for i in 1 2 3 4 5 6 7; do
    /usr/bin/time -l target/release/examples/view_load "$mode"
  done
done
```

| 组 | 模拟丢包率 | 步/秒 | 接收 P50/P95/P99（ns） | 视图滞后 P95（ms） | 已应用 | 其中全量 | NeedFull | 模拟丢弃 | 峰值 RSS（字节） |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A1 | 0% | 3703075 | 42/84/1333 | 580 | 8962 | 1563 | 40456 | 0 | 3751936 |
| A1 | 2% | 3879315 | 42/83/1292 | 600 | 8034 | 1539 | 40417 | 979 | 3751936 |
| A1 | 10% | 3985559 | 42/83/1292 | 980 | 5503 | 1403 | 38939 | 5102 | 3751936 |
| B1 | 0% | 3300003 | 42/167/1375 | 100 | 49055 | 1563 | 0 | 0 | 3817472 |
| B1 | 2% | 3488535 | 42/167/1375 | 460 | 35289 | 1539 | 1175 | 979 | 3817472 |
| B1 | 10% | 3792500 | 42/125/1375 | 880 | 12482 | 1403 | 2961 | 5102 | 3817472 |
| B2 | 0% | 3342041 | 42/167/1375 | 100 | 49055 | 1563 | 0 | 0 | 3784704 |
| B2 | 2% | 3505932 | 42/167/1375 | 460 | 35289 | 1539 | 1175 | 979 | 3784704 |
| B2 | 10% | 3770336 | 42/125/1375 | 880 | 12482 | 1403 | 2961 | 5102 | 3784704 |
| A2 | 0% | 3649990 | 42/84/1334 | 580 | 8962 | 1563 | 40456 | 0 | 3817472 |
| A2 | 2% | 3803728 | 42/83/1333 | 600 | 8034 | 1539 | 40417 | 979 | 3817472 |
| A2 | 10% | 3917638 | 42/83/1292 | 980 | 5503 | 1403 | 38939 | 5102 | 3817472 |

复测的三档 A1/A2 吞吐偏差均低于 2%。在 2% 丢包下，应用帧数从 8,034 增至 35,289，视图滞后 P95 从 600 降至 460 毫秒，接收耗时 P95 同时从 83 增至 167 纳秒。需要等待乱序增量的连接可以用额外计算换取较新视图。有序链路继续使用单帧副本。该实验没有测量公网吞吐、在线玩家上限或真实断网恢复时间。

### 持久目录写入与重开

[durable_load](crates/liltwire-cluster/examples/durable_load.rs) 通过进程内双工流执行真实目录 RPC。每组建立独立临时目录，除热点房间外，每个房间最多预放一条 4,096 字节消息。连续更新同一房间的 64 字节值，预热 10 次，测量 100 次。每组完成后核对最后的值、重开修订号、房间数和排队字节数。

```sh
cargo +stable build --locked --release -p liltwire-cluster --example durable_load
for mode in full incremental incremental full; do
  target/release/examples/durable_load "$mode"
done
```

两轮 A1、B1、B2、A2 中的文件长度一致。A 使用全量模式，B 使用增量模式。表中仅比较热点更新最后写入的当前文件长度，基础快照、上一份备份、元数据与文件系统同步开销另计。

| 房间数 | 排队字节 | 全量快照字节 | 增量快照字节 |
| --- | --- | --- | --- |
| 1 | 0 | 150 | 177 |
| 64 | 0 | 528 | 177 |
| 64 | 258,048 | 258,954 | 4,286 |
| 256 | 1,044,480 | 1,048,080 | 4,290 |

256 间房的全量基线，首轮从 77 变为 63 次写入/秒，复测从 70 变为 57 次写入/秒。复测两组增量为 75 和 76 次写入/秒。两轮基线漂移均超过 18%，本次只确认热点更新文件变小，不对吞吐或尾延迟作提速归因。在单房间下增量格式还有额外元数据成本。切换前应使用真实消息大小、脏房间分布和目标文件系统复测。

### 上线前仍需完成

1. **单权威故障边界**。全量模式重写整份快照，增量模式最多重写 32 个脏房间。需要按实际拓扑变更频率和信箱负载评估写放大。主机故障转移要独立验证仲裁、隔离、可信版本下限、掉电和备份恢复。已接入房间索引的外部业务记录由目录发布。独立 SQL 表、账本与第三方服务仍需各自校验写入权限。
2. **运营与支付**。按真实渠道测试凭据轮换、退款、拒付、通知延迟与对账差异。无法精确折算的金额、已开始履约后的撤销和渠道争议裁决仍需独立处理。按实际审批系统验证审核人身份和每台网关的版本结果。模拟供应商只用于测试。仍需演练告警、限流、止损和人工补偿。
3. **业务数据容量**。小区服社交、商户账本和持久匹配各有单键串行更新点。先建立按区服和商户的容量预算，临近上限时实施带审计的归档与迁移，保留去重水位。社交内容的展示转义、投诉复核和保留时长由宿主负责。
4. **多环境验证**。按目标机型和流量分布开展跨主机分区、持续负载、移动浏览器和滚动重启演练，记录可接受的恢复时间与数据丢失窗口。基线远程 CI 已通过，仍需部署环境验证。
