# Liltwire 生产能力与验收清单

[English](../en/production-readiness.md) · [项目首页](../../README.zh-CN.md) · [接入指南](README.md) · [验证约定](contributing.md)

[开发者指南](developer-guide.md) · [小规格 Spot 实机验证](spot-validation.md)

[Gateway TLS 与双向认证实战](gateway-tls.md) · [上线检查、告警与故障恢复](operations.md)

[双机演练、渠道账单与统一监控](resident-operations.md)

本清单涵盖 27 个库或服务包及一个 CLI。下文区分已有实现、本机验证和上线前仍需完成的演练。未启用的支付或赛季路径可按实际范围验收。

## 1. 先解决哪些问题

| 优先级 | 能力缺口 | 建议实施位置和验收方法 |
| --- | --- | --- |
| P0 | 非计划停机后的权威归属与写入隔离 | 可选 PostgreSQL 租约接管，文件目录支持[独立最低修订号](../../crates/liltwire-cluster/README.zh-CN.md#独立最低修订号)。需部署独立受保护的存储，并演练跨机隔离、存储掉电和旧节点延迟写入 |
| P0 | 多节点接入与账号撤销 | 已支持共享代次、持久补送和静默会话复核。部署时验证各入口使用同一主存储，演练跨机断链、撤销、旧签发方重新上线和通知补送 |
| P0 | 订单、账本与履约对账 | 已有订单预留、回调校验、整单主动查单、SQL 入账绑定及待履约补发。上线前仍须验证真实渠道、退款与拒付流程、人工补偿审计和归档 |
| P0 | 灰度发布的审批与故障处置 | 已提供双人审批、版本历史、错误率回滚和过期保护。逐副本确认发布结果。演练一台副本无法读存储，确认它停止准入，其他副本可按更高版本回滚 |
| P0 | 环境验收和恢复演练 | 使用真实流量模型跑持续负载、滚动重启、节点断网及备份恢复。事先约定延迟、失败率、恢复时间与可接受的数据丢失窗口。保存配置版本、流量分布、结果与回滚证据 |
| P1 | 业务任务接管及事件修复 | 持久匹配、消费水位查询、积压时长和重放审计已有接口。为缺号配置告警。暂停任一消费者后追平，原业务号只产生一次效果 |
| P1 | 发布兼容性与故障定位 | CI 已加入旧版协议、无头 Chrome 与配置联合校验。核对网关与 World 的连接号、代次和服务实例，补多浏览器与实机测试 |
| P2 | 按玩法补充独立领域 | [社交与商城](../../crates/liltwire-app/README.zh-CN.md#持久服务与业务扩展)提供好友、屏蔽、聊天、举报、队伍、公会、商品目录与库存。跨服交易和补丁分发需另按游戏需求评估 |

### 下一轮交付顺序

以多 World、多网关、真实付费的部署为目标。优先打通前三项的进程生命周期，再验收发布、备份和容量。这里的“宿主”指启动框架、提供业务授权及运维策略的游戏服务。启用 Cargo 特性只会提供相应接口。

| 优先级 | 现有实现与缺口 | 建议交付物与可复验的通过条件 |
| --- | --- | --- |
| P0 集群接管 | [PostgreSQL 目录](../../crates/liltwire-cluster/src/directory/postgres.rs)可仲裁任期，[房间存档](../../crates/liltwire-app/src/recovery.rs)可隔离迟到发布。服务发现、就绪和逐房恢复仍由宿主编排 | 联动续约、撤销就绪、World 重新注册、逐房核验及放量。在独立主机隔离旧进程后让它恢复连通。旧任期写入全部被拒，已确认修订号与 tick 不回退，未确认消息可重放。记录从失联到首个正常请求的时间及丢失窗口 |
| P0 支付履约 | [主动查单](../../crates/liltwire-app/src/commerce/lookup.rs)、[待发恢复](../../crates/liltwire-app/src/commerce.rs)和[冲正](../../crates/liltwire-app/src/commerce/reversal.rs)已有接口。[常驻对账](#三个常驻服务)可按单核验。已支持[渠道账单导入](resident-operations.md#渠道账单只读对账)，真实商户导出和人工复核流程仍待验收 | 按渠道限速扫描预留单，独立扫描待履约单，按商户单号、渠道交易号及入账回执核对。渠道账单有款无单、金额不符或证据不足时保留差异并转复核。重复回调、查单和进程退出交错后只增加一次余额，保留一封回执及可去重的事件 |
| P0 会话治理 | [代次与通知](../../crates/liltwire-app/src/infrastructure/revocations.rs)持久化了补送意图。[登录票据](../../crates/liltwire-gateway/src/identity/tickets.rs)仍属于签发实例 | 启动和定时补送，跟踪最老请求、失败目标和实际退出延迟。跨两个网关和两个 World 测试旧签发方离线再加入。旧代次不能重连、续票或取得成功回包，新代次继续可用。签发方永久丢失时明确重新登录和恢复进度的路径 |
| P0 灰度与切流 | [共享发布](../../crates/liltwire-app/src/rollout.rs)将版本与基准拓扑绑定，安装回执只证明曾安装。网关账号分组与玩法实验的分桶依据不同 | 接入真实审批身份，维护当前实例名单并关联健康、暴露和业务错误率。增加后端时先验证新拓扑和版本交接，旧会话按归属排空。断开一台副本后验证超时停准入、其余副本按更高版本回滚，检查指定账号和对照组 |
| P0 数据恢复 | [目录修订下限](../../crates/liltwire-cluster/src/directory/journal.rs)、房间指针、账本、商户日志和消息水位分开保存 | 输出同一恢复点的备份清单及核对工具。用空环境恢复后逐项核对归属、存档引用、入账回执和消息水位。故意遗漏一个已引用对象或使用旧备份时必须阻止放量。禁止按最新文件名推断已提交状态 |

### 先测量再优化

| 重点 | 采集与决策 |
| --- | --- |
| P1 目录写放大 | PostgreSQL 每次持久变更重写整份目录，编码上限 64 MiB。文件增量模式单独评估。固定房间数、信箱深度与变更比例，测每次提交字节数、P99、数据库等待和续约余量。确认瓶颈后再选择拆池或增量提交，重跑接管测试 |
| P1 商户与队列容量 | [商户日志](../../crates/liltwire-app/src/commerce/archive.rs)最多 1,024 个活跃订单。撤销队列每组最多 512 个账号，每账号最多 64 个网关。测剩余名额、最老待办、条件写冲突与扫描耗时。先验证归档、分组和重试节流，保留永久交易绑定 |
| P1 运行与运维 | [容量告警](../../crates/liltwire-app/src/capacity.rs)覆盖样本、租约和发件箱。常驻任务已上报上次成功时间和连续失败，仍需按实际流量监控积压。将[死信审计](../../crates/liltwire-app/src/repair.rs)与业务回执关联。告警投递失败后恢复，核对首次告警和恢复通知可追踪且可去重 |
| P1 客户端与发布 | 在现有历史 SDK 验证之外，保留旧压缩报文、旧配置表和存档样本。以相同输入比较升级前后读取结果，生成独立工程编译新增路由。移动端另测休眠、换网和票据过期 |
| P2 玩法与运营扩展 | 已有[好友、公会、聊天和举报](../../crates/liltwire-app/src/social.rs)。跨服交易、通用物品实例与背包、资源补丁分发按玩法立项。涉及资产时先定义唯一归属、容量上限、补偿和审计，再开放交易 |

由部署方在演练前写明允许的恢复时间、可丢失的数据窗口、请求延迟和错误率。目录、订单和撤销分别检查业务结果。只要出现旧任期成功写入、重复入账或旧代次再次获准，就停止放量并保留对应修订与回执。相关命令见[验证入口](#4-可复查的测试入口)。

## 2. 模块盘点

链接指向各包实现。表中同时标出宿主必须提供的业务能力和下一步适合在框架中完善的部分。

| 模块 | 当前可用 | 剩余工作和优化重点 |
| --- | --- | --- |
| [网络](../../crates/liltwire/src/lib.rs) · [Gateway](../../crates/liltwire-gateway/src/lib.rs) | 六种传输、帧预算、容量、熔断、分组、会话交接 | 传输库与开发入口能力不同。公网终止、证书轮换、跨机探测、慢客户端回收及真实网络模拟要单独验收 |
| [World](../../crates/liltwire-app/src/server.rs) · [actor](../../crates/liltwire-actor/src/lib.rs) | 认证派发、会话代次、排空、异步 actor 和可选 Tellus 树 | 存档需由业务提供。按键创建实体要限制总数。阻塞回调、超时后的外部写入和子节点重启要按业务回执核对 |
| [游戏房间](../../crates/liltwire-game/src/lib.rs) · [集群](../../crates/liltwire-cluster/src/lib.rs) | 固定步长、可见性、预测、回放、迁移、租约、收件箱、文件日志与 PostgreSQL 任期接管 | 集成恢复后的就绪检查与外部写入隔离。测量每 tick 工作量、全量回退率和冻结暂停 |
| [存储](../../crates/liltwire-storage/src/lib.rs) · [基础设施](../../crates/liltwire-adapters/src/lib.rs) | 有界连接池、条件写、检查点、在线目录、发现、重放与发件箱 | 补迁移脚本、版本回退、归档与恢复工具。持续检查连接等待、租约剩余时间、存储失败和队列年龄 |
| [外部服务](../../crates/liltwire-providers/src/lib.rs) · [HTTP API](../../crates/liltwire-api/src/lib.rs) | 身份、验证码、支付渠道、HTTP 路由和授权接口，应用层提供商户订单与履约 | 宿主管理 HTTP 会话签发与失效、密钥轮换和账单对账。验证渠道沙箱和真实代理边界 |
| [档案](../../crates/liltwire-profile/src/lib.rs) · [经济](../../crates/liltwire-economy/src/lib.rs) | 乐观并发、档案迁移、资产、幂等流水、转账恢复 | 同一经济命名空间存在串行写入点。分别测独立玩家、热点玩家与跨账户交易的尾延迟、冲突与恢复代价，再决定是否分区 |
| [匹配](../../crates/liltwire-matchmaking/src/lib.rs) · [榜单](../../crates/liltwire-leaderboard/src/lib.rs) | 分段匹配、整队编组、冻结赛季与结算 | 可选 DurableQueue 和 League 支持恢复与分区合榜。每个榜单分区最多 16,384 人，更新需要处理整份分区记录。按实际分布验证热点 |
| [任务](../../crates/liltwire-progression/src/lib.rs) · [邮箱](../../crates/liltwire-mailbox/src/lib.rs) | 去重、进度、奖励领取、附件处理 | 跨玩家扫描使用 Mailbox::indexed，逐人调用 reconcile_pending，另设清理监控和归档。删除标记与收据保留期需覆盖所有重试窗口 |
| [事件](../../crates/liltwire-eventbus/src/lib.rs) · [调度](../../crates/liltwire-scheduler/src/lib.rs) | 订阅水位、重试与死信、租约、周期窗口和离线结算 | 业务提交和队列确认之间仍可能中断。补待发扫描、缺号修复、跨版本任务定义保留及租约失效演练 |
| [风控](../../crates/liltwire-trust/src/lib.rs) · [治理](../../crates/liltwire-moderation/src/lib.rs) · [运营](../../crates/liltwire-ops/src/lib.rs) | 检查预算、证据、处罚、预演、确认与审计 | 标注回放校准规则，监控跳过检查，补复核、申诉、跨节点执行回执和失败补偿。管理入口由宿主隔离 |
| [配置表](../../crates/liltwire-tables/src/lib.rs) · [开关](../../crates/liltwire-flags/src/lib.rs) | 表格索引、tick 切换、版本化实验 | Gateway 使用账号分组，玩法实验按角色和密钥分组。二者分别记录版本，同名实验不能推断同组。补联合发布及回退清单 |
| [协议](../../crates/liltwire-protocol/src/lib.rs) · [CLI](../../tools/liltwire-cli/src/main.rs) | Rust 与 TypeScript 代码生成、游戏骨架、容器模板 | 维护旧客户端样本、兼容性门禁、生成项目升级策略。容器模板使用回环和开发凭据，需提供真实部署清单 |
| [日志](../../crates/liltwire-logging/src/lib.rs) · [可观测性](../../crates/liltwire-observability/src/lib.rs) · [分析](../../crates/liltwire-analytics/src/lib.rs) | 异步轮转、本地指标、OTLP、受限业务埋点 | 补跨进程关联、告警规则、脱敏复核和数据保留策略。记录埋点丢弃及导出失败，财务对账只使用权威流水 |

## 3. 本轮可用的发布与运行流程

### 三个常驻服务

以下三个入口都需要宿主启动并持续轮询。按业务范围分别部署，或像[双进程示例](../../crates/liltwire-app/examples/resident.rs)一样将后台任务绑定到当选任期。每个目录只允许一个写主库，每个商户日志和撤销分组安排一个活跃扫描者。多副本并发仍须依靠业务幂等，可能增加查单和通知次数。

| 入口与特性 | 启动和停止 | 验收重点 |
| --- | --- | --- |
| [TakeoverController](../../crates/liltwire-cluster/src/takeover.rs) · `postgres` | 用 `new(pool, name, limits, minimum, policy)` 创建，先 `subscribe()`，再执行 `run` 或 `run_realm`。只以 Resume 竞选。恢复回调收到本任期句柄和历史房间列表，返回拥有监听器和任务的服务 future | 只有 `Serving` 可以对玩家放量。恢复期间只允许注册、心跳、检查历史归属、接管和读取房间值。宿主逐房 `recover` 并校验存档和最低 tick。缺失、损坏、未完成接管时停止。续租失败、恢复超时或服务中断时撤销原任期，关闭旧连接，按策略重新竞选 |
| [PaymentReconciler](../../crates/liltwire-app/src/commerce/reconciler.rs) · `commerce` | 传入与回调相同的商户、渠道注册表、账本、邮箱和发件箱。每个白名单渠道独立查单，待发和终态核对各自扫描。空白名单只运行后两项 | 仅允许可信整单查询渠道，最多 16 个。扫描该渠道所有未归档订单。预留单按原校验绑定，其他订单检查渠道状态、交易号、金额和付款人。退款、取消后成功和账本差异上报复核，不自动扣回、补发或放库存。[账单核对](resident-operations.md#渠道账单只读对账)覆盖已归档和渠道有款无本地单 |
| [AccountFloors::run_revocation_retries](../../crates/liltwire-app/src/infrastructure/revocations.rs) · `adapters,profile` | 与 `revoke_and_notify` 共享持久命名空间，传入当前本机签发方和控制总线。应用更新 World 名单时重启扫描任务 | 重开后从头分页，按最新共享下限重送未确认目标。旧请求不能清除新请求。通知入队后仍需通过共享代次和静默复核确认实际断开 |

[扫描策略](../../crates/liltwire-app/src/maintenance.rs)默认立即运行，每页最多 16 条，每次读取和每项操作分别限时 30 秒，页间等待 5 秒。失败页指数退避至 60 秒，渠道指定的更长等待时间优先。按渠道配额调整页大小和间隔，单页可能连续查询。进程重启会重置本地游标和退避，跨实例总限流应放到渠道适配层。观察回调只记录聚合计数、延迟和错误类别。失败订单和账号编号只进入受限排查系统。

通过 `CancellationToken` 停止并等待运行任务结束。取消可能发生在提交后应答前，下一次扫描使用原业务键复核。失去任期会丢弃该任期的服务 future。由它持有连接任务组，禁止分离无监督的外部写入任务。若需优雅排空，先关准入并等待业务结束，再取消控制器。恢复前的代次和本地就绪状态都不能替代外部提交时的写入隔离。

**本机演练**只使用一次性 PostgreSQL 空库。设置 `LILTWIRE_TEST_POSTGRES` 后运行以下命令。支付渠道是离线样本，控制总线为内存实现。仅执行一次 `seed`，将示例中的 4 换成实际输出的 `minimum_revision`。

```sh
cargo +stable build --locked -p liltwire-app --example resident --features commerce,postgres
target/debug/examples/resident seed
target/debug/examples/resident run 4
```

在另一个终端执行同一条 `run` 命令。首个候选者确认 `Serving`、`revocation_received`、`revocation_confirmed` 和 `receipt_verified`。备用实例等待。对首个进程按 Ctrl+C 或发送 SIGTERM 后，备用实例取得更高任期并再次输出 `receipt_verified`。最后停止备用进程。生产部署须换成经过身份验证的节点链路、真实渠道和共享总线。

第一条测试使用受控时钟，第二条需要专用空库，测试会使目录租约过期。

```sh
cargo +stable test --locked -p liltwire-app --features commerce --test resident
cargo +stable test --locked -p liltwire-app --features commerce,postgres,fjall --test resident -- --ignored --test-threads=1 postgres
```

### 入口、节点和管理链路

1. 分别配置[独立 Gateway](../../crates/liltwire-gateway/README.zh-CN.md#gateway-tls-与-mtls)或[应用服务器](../../crates/liltwire-app/README.zh-CN.md#tls-与-mtls)。为玩家、Gateway 节点和操作员划分信任根。在 World 端要求 Gateway 客户端证书，管理探针使用独立的双向 TLS。保留账号撤销和会话票据检查。
2. 集群 RPC 使用 `TlsListener::accept_authenticated`，按经过验证的叶证书查受信名册。仅将返回的节点编号传给 `Coordinator::serve_as`。使用 `Realm::serve_as` 时还要绑定区服。轮换前把新旧证书映射到同一真实节点，排空旧连接后删除旧映射。见[冒用编号拒绝测试](../../crates/liltwire-gateway/tests/tls.rs)。
3. [分离运行](../../crates/liltwire-app/tests/tls.rs)要覆盖上游错误身份导致 503、合法账号重连、管理接口拒绝匿名证书。证书更新后分别检查入口、上游、控制连接和管理探针。旧连接仍需排空，跨机换证与故障恢复按实际拓扑演练。
4. 启用 `adapters` 后按采样周期配置 [`CapacityLimits`](../../crates/liltwire-app/src/capacity.rs)，调用 `CapacityMetrics::alerts` 获取结果。未采样或过期时只报告数据状态。新鲜样本按时间扣减租约，队列等待时间和死信数取最近采样值。宿主决定告警和就绪策略，默认不自动停服。

### 协调器突然退出后恢复房间

1. 首次创建在可信本地磁盘使用 `Coordinator::persistent(path, limits, OpenMode::Create)`。目录的打开与同步属于阻塞 I/O，应在启动阶段或阻塞线程执行。另行保存可接受的最低目录修订号和每个房间的最低 tick。
2. 任一存储特性均可使用 [RoomArchive](../../crates/liltwire-app/src/recovery.rs)。它独占持久目录每房间的 `read_value/write_value` 槽位，完整存档放在独立且不可淘汰的 Database 命名空间。首次 `save` 传期望版本 0，之后传上次成功返回的房间存档版本。该值、房间 epoch 和全局目录修订号含义不同。
3. `save` 先写入按内容寻址的不可变数据，随后由协调器在同一个写入点核对租约、epoch 和期望版本，再发布指针。上传成功只表示数据可读。发布失败可能留下孤立数据；应独立制定保留和回收策略，禁止按最高 tick 自行选取存档。
4. 故障后先隔离旧权威，使用原目录和 `OpenMode::Resume(min_revision)` 重开。旧租约不会复活。节点重新注册后，用 `client.inspect(room)` 查询旧归属，核实外部写入已隔离，再调用 `client.recover(expired)`。只允许当前持有者使用 `archive.load(&mut client, owner, minimum_tick)` 或 `archive.start(...)`。加载到的快照 epoch 只标识存档来源，新的写入必须使用接管后的 owner。
5. 存档缺失、校验失败、低于最低 tick 或恢复期间归属变化时保持停写。复核未确认消息并按业务键去重。接管后尚未生成新快照就再次崩溃，后续节点仍可通过最后一次提交的指针恢复。不要在恢复前释放房间，释放会删除指针。

[故障测试](../../crates/liltwire-app/tests/crash_recovery.rs)在两个子进程中分别于发布 90 KB 存档后和接管后直接退出，第三次启动验证旧写入者被拒绝、消息保留和 tick 连续。另测孤立数据、损坏数据和重复保存。此路径只恢复已发布状态。其他外部副作用仍需独立在提交点校验代次。单机独占锁不提供多机仲裁。

### 主备协调器接管

多机运行可启用 `postgres`，按[接管流程](../../crates/liltwire-cluster/README.zh-CN.md#postgresql-协调器接管)创建一个数据库目录。自行管理生命周期时，备用实例用 `standby_postgres` 等待租约过期。接管方持续运行 `maintain_leadership`，原协调器的新操作会被主库拒绝。旧连接可能仍有在途请求，切换时先撤销旧入口就绪状态，重连、核对存档和未确认消息后再放量。不要让备用实例新建同名空目录。仅支持一个保留已确认事务的写主库。备库提升、防双主、外部副作用与跨机恢复时间仍需部署方验证。

### 房间业务记录的提交隔离

使用 [RoomArchive](../../crates/liltwire-app/src/recovery.rs) 将一组房间业务值与可选的模拟快照作为同一版本发布。适用于库存副本、比分、回合进度等按房间归属的完整值。每个房间只使用一个目录值槽位。所有写入方必须遵循这一协议，所有读端只通过已发布的索引取值。直接更新其他数据库表、账本入账和渠道调用仍需各自的事务或幂等机制。

```rust
async fn update_room(
    archive: &liltwire_app::recovery::RoomArchive,
    client: &mut liltwire_app::cluster::Client,
    owner: liltwire_app::cluster::Owner,
    expected: u64,
    tick: u64,
    snapshot: Vec<u8>,
    inventory: &[u8],
    score: &[u8],
) -> std::io::Result<u64> {
    let pending = archive.stage(
        client, owner, expected, Some((tick, snapshot)),
        &[("inventory", inventory), ("score", score)],
    ).await?;
    pending.publish(client).await
}
```

1. 通过 `read_record(client, owner, "score")` 获取共享修订号和可选字节。没有该名称时返回 `None`，空字节值返回 `Some(vec![])`。读取多个值或快照时，核对所有修订号一致再组合，不一致就重新读取。新房间初始修订号为 0。房间修订号、归属代次、模拟 tick 和全局目录修订号分别维护。
2. `stage` 只上传不可变数据，索引仍指向旧版本。每批更新 1–64 个名称，房间累计最多 64 个。名称长度为 1–64 字节，只接受 ASCII 字母、数字、点、下划线和连字符。值的总长度与可选快照编码长度之和不得超过数据库的 `max_payload`。省略的记录保持原值，快照为 `None` 时保留原快照。提供快照时 tick 必须递增。
3. `publish` 通过持久目录的条件写检查原写入者、有效租约、代次和期望修订号，一次切换所有指针。迁移预留期间返回 `WouldBlock`，提交后旧持有者失去权限。竞争发布返回 `AlreadyExists` 时重读再决定如何合并。使用同一暂存对象重试，只有当前版本恰好是预期版本加一且内容完全一致时才确认前次成功。
4. 丢失应答或进程退出后按实际归属恢复，核对当前修订号和业务请求号。不要把旧操作直接套用到新修订号。存储故障或摘要冲突时停止相关业务，保留旧版本、待发布数据与恢复所需的备份。不可根据上传时间推断已提交状态。不同房间可引用相同内容，清理孤立数据前必须核对所有引用。
5. 只保存快照时沿用 `LWA1`。首次发布命名记录后改为 `LWA2`，后续 `save` 会保留业务记录。启用前升级所有读写进程和恢复工具，旧程序无法解析新索引。迁移前保持心跳，房间接管时使用新的 owner。释放房间会移除整个索引。

在仓库根目录执行 `cargo +stable test --locked -p liltwire-app --features fjall --test crash_recovery`。针对专用临时库，设置对应的 `LILTWIRE_TEST_POSTGRES`、`LILTWIRE_TEST_MYSQL` 或 `LILTWIRE_TEST_REDIS`，再运行 `cargo +stable test --locked -p liltwire-app --features fjall,postgres --test crash_recovery postgres -- --ignored`。使用其他后端时同步替换两处 postgres。不要使用生产库。

### 支付与履约恢复

启用 `commerce`、所需支付渠道和持久存储。[Shop](../../crates/liltwire-app/src/commerce.rs) 使用每商户单独的存储空间，商品上限 256、活跃订单上限 1,024。预留前核实角色归属，固定商品版本、玩家、数量、渠道、付款人和环境。保留原始订单号，预留时锁定库存、应付总价和发放单位。确认订单不可能再成功扣款后才允许取消。

1. 收到回调时，将原始 HTTP 请求传给 `Shop::accept_notification`。渠道和 `NotificationScope` 取自服务端路由。使用 `Product` 比对 SKU 与件数，使用 `OrderTotal` 时要求签名包含商户订单号、订单总价且无 SKU，协议数量必须为 1。缺少签名商户单号的通知需先建立可信交易绑定。不要从玩家输入构造 `PaymentEvent` 直接调用 `accept_verified`。
2. 只有验证成功且状态为 `Succeeded` 的事件才可落为 `Paid`。同一事务号重试复用原结果。重复返回也必须核对订单状态，不能据此断言发放已完成。
3. 调用 `shop.fulfill`，或在启动和后台每轮从游标 0 调用 `recover_pending`，每页 1 至 64 条，下一页传末项订单号。逐项检查返回结果。保留原始键，失败项在下一轮重试，限制重试频率并告警。队列和邮箱均应使用稳定的持久实现。
4. SQL 路径中，`SqlBank` 把订单索引、渠道交易号和首个通知 ID 的绑定、余额、流水、请求索引与 `economy.fulfilled` 放入同一事务。提交结果未知时用 `purchase_receipt(order)` 核对。商户状态、回执邮件与 `shop.delivered` 分步完成，依靠相同业务键恢复。两种事件含义不同，消费者按事件 ID 去重。KV 路径的渠道唯一性由商户日志承担。

[订单测试](../../crates/liltwire-app/tests/checkout.rs)使用离线验证器模拟签名失败和金额冲突，覆盖队列满、已入账但未更新商户状态、重连后并发补发。[SQL 绑定测试](../../crates/liltwire-economy/tests/payment_atomic.rs)在独占空库中验证冲突和重放。真实渠道还需独立沙箱与对账演练。

### 回调丢失后的主动查单

1. 只为允许按整单总价核验的可信渠道启用[查单任务](../../crates/liltwire-app/src/commerce/lookup.rs)。每轮从 `shop.reserved_orders(channel, 0, 64)` 开始，后续传末项订单号。按渠道限速、退避，记录连续失败的订单。不要让客户端选渠道或核验规则。
2. 对每个预留订单执行 `shop.reconcile_order_total(&registry, channel, id, now).await`。注册的渠道须支持按商户单号查单。查询限时 5 秒。只有成功状态、原商户单号、非空交易号、币种、金额和付款人全部匹配才会绑定。查单没有回调事件号，首笔绑定使用 `lookup:v1:` 前缀的本地回执。后到的同交易回调可重放。
3. `Confirmed` 后按正常流程检查争议并执行 `recover_pending`。无论是否首次确认都要核对履约结果。`Unconfirmed`、超时或校验失败均不自动发货或释放库存。通用查单无法证明 SKU、数量或环境。要求 SKU 核验的渠道不走此路径，有环境约束的订单返回 `Unsupported`，应补齐受信证据或转人工对账。

### 支付争议与发货拦截

[争议接口](../../crates/liltwire-app/src/commerce/dispute.rs)供受信运营后台使用。启用 `commerce,ops` 才能暂停和裁决。所有启用 `commerce` 的履约进程均执行拦截。每单只支持一次发货前争议。宿主负责核实渠道证据、操作员身份及权限，并将工单绑定到原订单、商户、渠道交易和环境。

**先升级再启用**。暂停接单和补发，排空旧版写入者，核对仍处于 Paid 的历史订单是否已经入账，再升级所有读写进程。新版正常发货也会写入 Delivering，旧版无法读取新状态。禁止混跑或直接降级。配置中必须使用原订单对应的账本，确保同一商户的所有写入者共用同一份日志。

| 当前状态 | 操作 | 结果 |
| --- | --- | --- |
| Paid | 运营人员或管理员调用 `hold_dispute(actor, order, ticket, at, &bank)` | 先核对原账本没有入账，再与发货竞争同一次条件更新。成功转 Disputed。发货先获得 Delivering 时拦截失败，按原业务号核对，不能假设未发货 |
| Disputed | 通过 `disputed_orders(after, limit)` 每页查询 1–64 项，用 `status` 获取工单 | 不进入 pending，直接 fulfill 返回 WouldBlock，不入账、不发邮件、不发事件。相同申请人和工单重试返回 false，不重复登记 |
| Disputed | 另一名管理员使用原工单调用 `decide_dispute(actor, order, ticket, outcome, at)` | Release 转 Cleared，Withhold 转 Withheld。冲突裁决被拒绝。相同审核人、工单和决定重试返回 false |
| Cleared | 由 fulfill 或 recover_pending 恢复 | 先保存不可变审核记录，再按原订单号幂等执行入账、邮件和 Outbox。备份时保留 `shop:dispute:v1:{order}` |
| Withheld | 核对 `settlement` 并按需归档 | 永久禁止本单发货。保留渠道交易与通知绑定，不自动退款或回补库存。归档前后均可用 `dispute_decision` 查裁决 |

已有金额退款处于 AwaitingFulfillment 时，等待裁决。放行后继续原核对流程。永久拦截后执行 `reconcile_reversal`，仅在原账本确认无入账时转 NoDelivery 并退出待处理列表，不会扣回玩家资产。已经开始入账的订单不能被此流程撤销，需按最终渠道结果进入冲正或人工核对。

### 终态归档与冲正

1. 通过 `Shop::stats()` 检查活跃订单、可用名额、终态和待履约数。用 `terminal_orders(after, limit)` 每页查询 1–64 个可归档订单号。对账调用 `settlement(id, &bank)`，它用原始业务参数找回流水号。已入账且待投递时返回 `Delivering`，沿用原订单处理。账本有拒绝记录或收据不一致时停止重发并核查。
2. 升级所有读写进程后才开始[归档](../../crates/liltwire-app/src/commerce/archive.rs)。由受信任务调用 `archive(id, operator, unix_seconds)`，只处理 `Cancelled`、`Fulfilled` 和 `Withheld`。先保存不可变订单、首次归档操作者与时间，再保留渠道交易号和首个通知号绑定，最后通过条件写从活跃日志移除订单并推进累计计数。中断后重试同一订单，已经归档返回 `false`。归档后的 `status`、`expected` 和 `settlement` 仍可查询。首次归档在日志尾加入版本标记，旧版本将拒绝读取，禁止直接降级。
3. **归档只释放活跃日志名额。** 存储必须保留归档正文、去重索引、原商户日志、账本和审核记录。迁移时一致备份，禁止只还原其中部分。保留期限和归档访问权限需由宿主制定。
4. 使用 `commerce,ops` 后，运营人员或管理员将已独立核实的**整单退款、按件部分退款或最终拒付**用 `open_reversal` 登记。核对原订单、渠道、交易号、金额与币种、付款人、环境。这个接口用于已履约订单，每单保留一个以订单号为案例号的旧版冲正名额。多笔退款使用下述金额接口。审核人必须为另一名管理员，调用 `approve_reversal` 后才能执行 `apply_reversal`。原购买流水保留，游戏币按对应件数的原发放额、稳定请求号 `shop:reversal:{order}` 回收一次，库存不自动回补。
5. 逐片扫描 `unresolved_reversals` 的 0–63 号分片，每页 1–64 条。每片最多 4,096 个案例。仅自动重试 `Approved`。余额不足保留 `Insufficient` 及拒绝流水，禁止改用新号自动扣款。人工核对后才用 `resolve_reversal` 附外部工单关闭未审批或余额不足的案例。已批准且执行结果未知时必须先核对原扣款。参见[退款与拒付测试](../../crates/liltwire-app/tests/commerce.rs)。

按件退款使用 `ReversalKind::PartialRefund { quantity }`，数量必须大于零且小于原购买件数。`ReversalNotice.amount` 填已核实的渠道退款金额。按下单时冻结的总价和总发放量分别除以原件数，再乘退款件数，要求精确整除、币种一致。购买 2 件共支付 200 个最小货币单位、获得 14 个游戏币，退 1 件时只接受 100 个最小货币单位，审核后回收 7 个游戏币。并发或丢失应答后仍用原请求号核对。

### 同一订单多笔退款与履约中登记

**升级顺序** 先升级所有读取和写入冲正记录的实例，包括扫描任务、运营后台和手动重试工具，再启用新类型。旧记录的枚举编号不变，旧版程序无法解析含新变体的分片。写入新记录后回滚需保留兼容读取能力。

1. 运营人员核实渠道的最终退款结果。每笔退款使用独立的渠道退款编号，`ReversalNotice.reference` 在同一渠道内唯一。将单笔退款的最小货币单位填入 `ReversalKind::AmountRefund { minor_units }` 和 `ReversalNotice.amount`，币种沿用原订单。不要填累计退款额。
2. 调用 `let (case_id, created) = shop.open_reversal_case(actor, &notice, now).await?;`。相同证据重试返回原编号和 `false`。通道编号冲突、案例号碰撞或超额会失败。渠道编号先绑定，发生错误时按原证据核对，切勿猜测案例号或用新编号绕过冲突。
3. **全程使用返回的案例号。** 旧版案例号等于原订单号。新案例号是高位为 1 的 u64，同一订单的案例落在同一分片。外部系统应无损保存，例如通过十进制字符串传递。用 `reversal(case_id)` 查询单笔，`order_reversals(order, after, limit)` 查全部记录。分页从 0 开始，用末条记录的 `case_id()` 继续，最多 64 条。编号不代表时间，每轮巡检从 0 重新开始。
4. 已付款或已入账但投递未完成时，金额退款进入 `AwaitingFulfillment`，不暂停原始履约，也不提前授权扣款。继续核对原订单的发货、邮件和 Outbox。履约完成后调用 `reconcile_reversal(case_id, &bank)` 核对原始流水，进入 `Submitted`。未完成会返回 `WouldBlock`，流水不符需人工排查。该接口不会补发或扣款。
5. 每笔分别由另一名管理员调用 `approve_reversal` 批准，再用 `apply_reversal(case_id, &bank)` 执行。重试沿用 `shop:reversal:{case_id}`。原订单冻结金额为 200、发放 20 游戏币时，分别退 50 和 150 会回收 5 和 15。若单笔退款为 1，需要回收 0.1 游戏币，接口拒绝自动处理。计算使用整数比例，不进行舍入。
6. 同一分片的条件写同时检查累计金额和插入案例。旧版按件冲正、等待履约、待审批、余额不足及人工关闭的记录均占用原退款额度。人工结案不会让相同的渠道退款可再次扣回。账本、归档、案例分片和渠道编号索引应一起备份。

框架不发起真实退款。渠道签名、退款终态、拒付裁决与工作人员身份由受信宿主核实，禁止将玩家原文构造成 `ReversalNotice`。不能精确折算的退款、支付成功前撤销、已开始履约后的撤销、外部渠道裁决和跨币种退款需独立处理。

### 多签发方撤销与静默连接

- 启用 `adapters`，所有票据 World 使用 `WorldBuilder::account_versions`，所有 Gateway 设置 `GatewayAdapters::versions`，指向同一共享权威存储。使用 `issue_checked` 签发。开启共享版本检查后，同步签发接口返回 `Unsupported`。生产环境需要持久且不可淘汰的版本记录。
- 调用 [revoke_account_report](../../crates/liltwire-app/src/infrastructure.rs) 先持久提升下限再通知。返回有效下限及失败目标在传入列表中的下标。通知最多同时发送 16 个，共享 5 秒发送预算。按原下限重试，成功入队仍需核对实际会话退出。
- World 在登录、重连、命令、心跳、续票和推送路径复核，成功回包前再次检查。静默连接默认每 15 秒复核，使用 `account_recheck_interval` 调整。读取失败不会当作代次 0，静默复核失败会断开连接。间隔还需加上存储延迟与执行中命令的时间。
- 排队或长时间等待后可调用 `ctx.revalidate().await?`。这只检查当时的权限，无法撤销已提交的写入。涉及资产或角色转移的变更还需在持久化操作中检查授权和幂等条件。

[会话测试](../../crates/liltwire-app/tests/session_governance.rs)覆盖通知丢失、部分发送失败、存储不可用和命令执行期间撤销。[双网关测试](../../crates/liltwire-app/tests/scoped_gateway.rs)验证旧授权和旧重连票据不能再次登录。

### 撤销通知持久补送

启用 `adapters,profile`，同一控制组共用受保护且不可淘汰的存储。调用 [AccountFloors::revoke_and_notify](../../crates/liltwire-app/src/infrastructure/revocations.rs)，先保存请求，再提高代次并通知当前 World 和网关。按账号合并未完成目标，取最高下限。每组最多 512 个待处理账号，每账号合计最多 64 个网关。入队失败仍尝试提高下限并返回错误。调用方须查验实际代次，告警并重新提交全部目标。

使用[常驻补送](#三个常驻服务)，或由宿主在进程启动和定时任务中从 `pending_revocations(0, 64)` 开始逐页读取，下一页传末项账号。调用 `retry_revocation(account, worlds, bus)`，每次传入本机全部在用的 World。已确认的网关从该请求中移除，未知结果可能重复发送。检查返回的失败 World 下标和网关名称。队列内可能仍有尚未提升下限的请求。每个副本都要保留共享代次校验，独立观察旧连接实际退出时间。

### 固定拓扑的多网关账号灰度

启用 `liltwire-app` 的 `adapters` 和 `postgres`、`mysql`、`redis`、`fjall` 中的一种。多个进程使用同一个具备可靠条件更新的共享数据库。Fjall 适合本地重开验证。为策略单独划分受控、不淘汰的存储空间，数据库同一命名空间和键只能属于一个发布组。

1. 由受信发布端使用 `RolloutStore::new(db, key, base)`，其中 `base` 为各副本共同的初始 Gateway 配置。首次 `publish(None, policy)` 使用基础版本号。禁止网关发现缺失记录后自行创建默认值。
2. 对已经配置 `GatewayAdapters` 的固定路由 Server 调用 `store.bind(server).await?`。它在开始接入前读取并校验记录。启动时缺失、损坏或拓扑不一致直接报错。使用返回的 Gateway 查询归属，进程内手动切流与共享发布不得混用。
3. 后续用 `let (rev, mut p) = store.load().await?;` 读取，修改 `p.candidate_bps`，再 `store.publish(Some(rev), p).await?`。并发编辑只接受一个版本。完全相同的当前记录可幂等重试。超时先重读。需要全量切换时还要清空两个账号名单。旧值须由发布端保留，回滚通过更高版本重新发布。
4. 各网关独立轮询，允许跳版。观察每台的 `liltwire_gateway_route_revision`、`liltwire_gateway_rollout_candidate_bps` 和每个后端的接入量。只有同一轮探测中所有非空服务作用域的每个活动版本都有可接入且响应的实例，应用网关才就绪。显式名单也能激活占比为零的版本。探测结果不会跨版本复用。
5. 以下示例将轮询异常交给 Server 处理。短暂读取失败保持上次有效状态。超过 30 秒未确认有效快照会永久关闭准入，返回超时错误，Server 按异常路径中止连接。恢复后启动新实例。根据控制面可用性和业务对旧版本的容忍度选择时限。

```rust
use std::time::Duration;
use liltwire_app::gateway::shutdown_signal;

let (server, gateway) = store.bind(server).await?;
server.run_until(async {
    tokio::select! {
        result = shutdown_signal() => result,
        result = store.watch(&gateway, Duration::from_secs(1), Duration::from_secs(30)) => result,
    }
}).await?;
```

[实现](../../crates/liltwire-app/src/rollout.rs)单条记录最多 1 MiB，校验绑定键和基础配置。普通发布只保留最新策略。升级所有读端并启用 `ops` 后，用 `Approval::new` 传入独立的操作人与管理员，再执行 `publish_approved`。该模式按内容摘要链接旧记录，`history` 最多读取最近 64 个版本，不能被普通写入覆盖。`rollback_if_unhealthy` 要求样本数达到下限、失败率达到阈值且修订号未变。审批身份、独立审计、回退检测和发布前存活验证由宿主负责。更换服务、后端地址、容量或基础版本时启用新键。当前机制允许副本短暂处于不同版本，不保证同一时刻全局切换。

### 按网关实例确认发布

需要发布回执时，每次网关启动分配独立、受信的实例名，例如 `east-1.boot7`，仅含 1–96 字节的 ASCII 字母、数字、点、下划线或短横线。读端取代普通 `watch` 时调用 `watch_replica`，或在单次更新时调用 `refresh_and_ack`。每个实例只需读取策略并有权读写自己的回执键。回执绑定发布组、拓扑、修订号及完整内容。存储故障和回执失败共用过期预算，超时关闭新准入。

发布端把 1–64 个不重复的当前实例名传给 `missing_replicas(expected, instances)`。返回空列表且健康检查通过后，才使用**相同预期版本号**进行下一次条件发布。查询期间策略发生变化时重新取最新版本。历史回执证明曾经安装，无法证明实例此刻仍健康。实例替换要更新名单并保留旧回执供审计。

### 排空与后台派发

- 自管 World 调用 `close_admissions()` 后，签发、登录、重连和等待首包的连接停止。已经通过准入的会话仍可完成命令并登出。等待会话退出后调用 `stop().await`，不得再次启动这个 World。管理指标 `liltwire_world_admissions_closed` 为 1 表示已封停。
- 生成的单体、World、Gateway 及独立网关在 Unix 上接收 SIGTERM 或 Ctrl+C。应用 Server 的正常停止先下线就绪状态，默认给连接 5 秒退出时间，再逆序清理模块。带适配器的 Gateway 同时通知会话取消并注销目录。为模块排空和快照另留时间。独立网关使用 `shutdown_timeout_secs`。
- 对通用 [OutboxDispatcher](../../crates/liltwire-adapters/src/outbox.rs) 设置 `with_handler_timeout(Duration::from_secs(10))?`，通过 `handler_timeouts()` 读取超时次数。续租不重置处理期限，超时按原 ID 重试，耗尽预算后进入死信。外部写入和阻塞线程可能继续，消费端需持久化去重。存储调用有独立期限。事件总线自动使用传入的处理期限。

## 4. 可复查的测试入口

```sh
cargo +stable test --locked -p liltwire-app --features adapters,commerce,fjall --test crash_recovery --test checkout --test commerce --test session_governance --test scoped_gateway
cargo +stable test --locked -p liltwire-cluster --test directory persistent_directory_survives_an_abrupt_exit
cargo +stable test --locked -p liltwire-app --features adapters --test framework
cargo +stable test --locked -p liltwire-app --features adapters,fjall --test rollout_store
cargo +stable test --locked -p liltwire-gateway --test rollout --test routing
cargo +stable test --locked -p liltwire-adapters --test outbox
cargo +stable test --locked -p liltwire-app --features tellus --test tellus
cargo +stable test --locked --workspace --all-features
```

[持续集成配置](../../.github/workflows/ci.yml)覆盖默认、重点特性、全特性、文档与生成工程。外部存储测试须单独指定一次性数据库。参见[存储测试](../../crates/liltwire-storage/README.zh-CN.md)。运行 `cargo +stable test --locked -p liltwire-app --all-features --test rollout_store -- --ignored` 需要同时设置三个独立测试地址。按具体后端名称过滤可以只使用其中一个。CI 配置和本地测试结果不能代替真实跨机故障及恢复演练。

### PostgreSQL 跨实例演练

仅对一次性 PostgreSQL 空库设置 `LILTWIRE_TEST_POSTGRES`，以下测试会故意使租约过期和损坏测试目录。验证独立连接池竞争接管、丢失连接与取消、旧实例发布被拒、90 KB 存档恢复、并发履约与撤销补送。支付渠道和网关控制总线使用测试替身，实际持久化走 PostgreSQL。上线前另做渠道沙箱、跨机网络分区和数据库切主演练。

```sh
cargo +stable test --locked -p liltwire-cluster --features postgres --test postgres -- --ignored --test-threads=1
cargo +stable test --locked -p liltwire-app --features commerce,postgres,fjall --test crash_recovery --test commerce --test session_governance -- --ignored --test-threads=1 postgres
```

### 2026-12-25 故障恢复、订单与撤销专项验收

在包含并行开发改动的工作区使用 Rust stable 1.101.0，全特性测试 579 项通过，另外 47 项分组执行并通过。包括 44 项存储及业务专项、2 项 SDK 生成与互通测试和 1 项临时 Chrome 配置下的浏览器重连测试。计数与下方较早基线重叠。

| 场景 | 本机结果 |
| --- | --- |
| 单权威进程连续两次退出 | 第三次启动恢复 90 KB 的已提交状态和未确认消息，拒绝旧代次、过高的最低 tick、损坏存档及孤立数据 |
| 两个订单竞争同一渠道交易 | PostgreSQL 和 MySQL 均只允许一个订单入账。余额溢出时没有支付收据或新发件箱事件 |
| 入账后未更新商户状态 | 重开连接并并发补发，仍只有一笔入账、一封回执及各一条经济和商城事件 |
| 通知丢失、超时与撤销竞态 | PostgreSQL、MySQL、Redis 复核静默会话。Fjall 重开不降低版本。模拟控制通知部分失败时能定位失败目标，执行期间撤销会阻止旧连接获得成功回包 |

以下每条命令使用新建的独占空库。先分别配置对应的 `LILTWIRE_TEST_POSTGRES`、`LILTWIRE_TEST_MYSQL` 或 `LILTWIRE_TEST_REDIS`。MySQL 复测将命令中的 `postgres` 换成 `mysql`。订单测试使用离线渠道，未接入真实支付账户。

```sh
cargo +stable test --locked -p liltwire-economy --features postgres --test payment_atomic -- --ignored --exact postgres
cargo +stable test --locked -p liltwire-app --features commerce,postgres --test checkout -- --ignored --exact postgres
cargo +stable test --locked -p liltwire-app --features postgres --test session_governance -- --ignored --exact postgres
cargo +stable test --locked -p liltwire-app --features redis --test session_governance -- --ignored --exact redis_revocations_close_idle_sessions
```

### 2026-12-25 早期独立基线

使用 Rust stable 1.101.0，在上述基线的独立副本验证。默认特性 452 项通过，全特性 542 项通过，二者有重叠。全特性默认忽略的 39 项已另行执行并通过，覆盖临时 PostgreSQL、MySQL、Redis 单机与三节点集群、连接池饱和、Rust SDK 和 TypeScript 帧。Fjall 另测落盘重开。测试范围不含外部支付渠道或真实生产数据。

| 场景 | 可复查入口 | 本机结果 |
| --- | --- | --- |
| 灰度候选不可达 | [应用回环测试](../../crates/liltwire-app/tests/framework.rs) | 控制组正常时，名单启用的候选组不可达会返回 503，恢复后返回 204。旧探测结果不会沿用 |
| 发布并发、跳版、回滚、损坏、过期 | [共享策略测试](../../crates/liltwire-app/tests/rollout_store.rs) | 两个冲突写入只有一个成功。恢复最新值、损坏时维持原值、过期后停止准入 |
| 停服期间新旧会话 | [World 和网关](../../crates/liltwire-app/tests/framework.rs) | 未登录连接退出，已登录玩家完成命令后登出。生成的单体和分离服务均完成双人攻击，连同独立网关在 SIGTERM 后以 0 退出 |
| 派发处理器无响应 | [发件箱测试](../../crates/liltwire-adapters/tests/outbox.rs) | 在虚拟时钟下跨多次续租，原 ID 重试两次后进入死信，正常确认不计为超时 |

本机还执行了 rustfmt、严格 Clippy、严格 rustdoc 和 actionlint。远端工作流运行、跨机网络分区、真实流量和恢复时间目标需要单独留证。
