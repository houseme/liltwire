# 上线检查、容量告警与故障恢复手册

[English](../en/operations.md) · [Gateway TLS 实战](gateway-tls.md) · [生产验收清单](production-readiness.md) · [开发路线图](../../ROADMAP.md)

面向维护 Gateway、World 和业务服务的开发者与值班人员。下文的 Rust API 由宿主程序调用。独立网关的标准输入仅支持网关控制命令。所有 Cargo 命令从框架根目录执行。

## 1. 发布前保留可复查的记录

先选定基线提交、候选提交和回滚目标。确认三个版本使用相同的业务功能组合。仓库中的固定样本可直接运行。

```sh
cargo +stable run --locked -p liltwire-cli -- protocol check \
  crates/liltwire-protocol/tests/fixtures/business_v1.rs crates/liltwire-app/src/business.rs
cargo +stable run --locked -p liltwire-cli -- protocol release \
  crates/liltwire-protocol/tests/fixtures/encounter_v1.rs \
  tools/liltwire-cli/templates/lib.rs tools/liltwire-cli/templates/rules.toml \
  tools/liltwire-cli/tests/fixtures/encounter-release.toml > target/release-proof.toml
```

检查两条命令均以 0 退出，校验记录可读。命令失败时重定向可能留下空文件。示例应得到协议 1 → 2、规则修订 1、候选修订 2、回滚修订 1，路由为 1 和 2。上线时替换为实际的基线源码、候选源码、规则和清单。核对源码与规则摘要、必需接口和回滚目标。规则内容还需业务验证。

[CI 工作流](../../.github/workflows/ci.yml) 配置为上传 `target/release-proof.toml`，名称含提交 SHA 和运行尝试次数。下载并核对与候选提交一致后再作为发布证据。发布检查只生成记录，后续部署和回滚需要独立执行。

## 2. 灰度与回滚

1. 记录目标区服、参与实例、当前策略修订号和控制组的错误率、延迟、在线人数。每次进程启动使用新的实例标识。
2. 在宿主鉴别申请人和审核人身份，使用不同人员批准同一环境和完整策略。通过 [RolloutStore::publish_approved](../../crates/liltwire-app/src/rollout.rs) 按预期修订号提交。冲突时重新读取策略并复核审批适用范围。
3. 副本用 `refresh_and_ack` 或 `watch_replica` 应用策略。用 `missing_replicas` 核对缺失名单。若缺失，暂停扩量，检查副本能否读存储、安装策略、写回执。单独验证就绪、登录、重连和实际命令。
4. 若达到业务约定的回滚阈值，将相同修订号的观测窗口交给 `rollback_if_unhealthy`，以更高修订号恢复已知良好策略。重新核对回执和业务结果。存量会话保持原归属，需要迁移或排空时另行处理。

回执和健康状态分别核对。旧实例的回执不能代表重启后的进程。账号灰度、独立网关的连接分流和业务功能开关各自维护状态。

## 3. 容量采样与响应

要让外部监控系统直接抓取判断结果，将 `metrics.clone().with_alerts(limits)` 传给 `Server::with_capacity_metrics`。每次抓取会写出五条 `liltwire_capacity_alert{reason="…"}`，值 1 表示触发，0 表示未触发。固定原因依次为 `missing`、`stale`、`lease_expiring`、`outbox_lag`、`dead_letters`。监控查询可用 `liltwire_capacity_alert == 1`。若整个端点抓取失败，需独立监测探针可用性。未调用 with_alerts 的句柄沿用原有指标集。

启用 `adapters`，为每个采样范围创建一份 [CapacityMetrics](../../crates/liltwire-app/src/capacity.rs)。把克隆交给 `Server::with_capacity_metrics`。后台汇总目录、Outbox、视图和重放计数，全部读取成功后调用 `record`。部分来源失败时保留原样本，避免把旧数据标为刚采集。HTTP 抓取只读样本。

| alerts 返回值 | 触发条件 | 首先处理 |
| --- | --- | --- |
| Missing | 还没有完整样本 | 检查采集任务是否启动、是否共享同一个句柄 |
| Stale | 样本年龄 ≥ stale_after | 查采集失败、队列阻塞或存储超时。先恢复采集，期间只返回过期告警 |
| LeaseExpiring | 已知最短租约扣除样本年龄后 ≤ minimum_lease | 核对续约延迟和权威归属，租约失效时停止依赖它的写入 |
| OutboxLag | 最老就绪事件在采样时等待时间非零且 ≥ outbox_lag | 查消费者、重试和下游可用性，核对业务号与水位 |
| DeadLetters | 死信数 > tolerated_dead | 核对失败原因和已生效的业务动作后再决定重放 |

示例中每秒完整采样一次，stale_after 设为 5 秒，minimum_lease 为 1 秒，outbox_lag 为 2 秒，容忍 1 条死信。若采样时租约剩 3 秒、最老事件等待 2 秒、死信 2 条，立即触发积压和死信告警。2 秒后增加租约告警，5 秒后只返回 Stale。数值仅用于复现[时钟测试](../../crates/liltwire-app/tests/framework.rs)。宿主按续租周期、延迟预算和业务容忍度选取阈值。

查看 `liltwire_capacity_sample_available` 和 `liltwire_capacity_sample_age_ms` 后，再看 `liltwire_directory_minimum_lease_ms`、`liltwire_outbox_oldest_ms`、`liltwire_outbox_dead` 和 `liltwire_view_full_ratio`。指标中的租约为采样值，告警判断会扣除样本年龄。告警由宿主调用 `alerts` 获取，不会自动发送通知或停服。可通过 `readiness_probe` 接入快速本地判断。避免在探针内查询远端依赖或使用账号、订单、消息正文作为指标标签。

### 投递容量告警

启用 `eventbus`。后台任务定期调用配过 `with_alerts` 的句柄上的 `publish_alerts(&store, &bus, "realm.1", now).await`。时间为可信 Unix 秒。每个监控范围使用一个串行生产者，名称为 1–96 个 ASCII 字母、数字、点、短横线或下划线。即使没有新样本也要轮询，才能识别过期和租约倒计时。不要在 HTTP 抓取回调中调用。

1. 发布状态存入独立、不可淘汰的 Store。使用 [OutboxBus](../../crates/liltwire-eventbus/src/outbox_bus.rs) 和独立持久队列，避免告警本身影响被监控的业务积压。初始健康和未变化的样本不发事件。
2. 消费 `capacity.alerts` 版本 1，用 `event.read::<CapacityNotice>()` 读取 `active`。它是完整的当前告警集合，空集合表示恢复。Missing 或 Stale 表示数据不可用，不能把之前的业务告警视为已恢复。不得把账号、订单号或正文放入生产者名称。
3. 发布前先保存事件。队列满、应答丢失或任务取消时，按原存储、生产者和队列重试。每次最多先补发一个待确认事件，再发一次当前变化。事件可能重复，接收方按 UUID 去重、按序号处理。积压期间未被轮询到的中间变化不会补录。
4. 通过 [Subscription](../../crates/liltwire-eventbus/src/dispatch.rs) 将事件交给宿主通知适配器。成功入队只表示发布被接受。上线前单独验证值班渠道实际接收、重复抑制、恢复通知和失败重试。

## 4. 事故处理顺序

进行中的赛季扩容中断时，先调用 `League::partitions`，核对当前分区数与待完成目标。若仍有目标，按源分区数打开，重试同一 `expand`。迁移期间可继续查榜，计分和结算需要暂停。切换后各副本重新打开新布局，按原到达时间和修订顺序补交未确认成绩，再结算。遇到目标键冲突时先核对存储，禁止删除冻结源分区。详见[进行中赛季扩分区](../../crates/liltwire-leaderboard/README.zh-CN.md#进行中赛季扩分区)。

恢复时先核对[独立修订号记录](../../crates/liltwire-cluster/README.zh-CN.md#独立最低修订号)。已结算赛季可按[分区迁移流程](../../crates/liltwire-leaderboard/README.zh-CN.md#已结算赛季的只读迁移)复制到独立存储。

| 故障 | 恢复操作 | 恢复准入前的证据 |
| --- | --- | --- |
| 协调器异常退出 | 隔离旧写入者，保存目录副本。使用可信的最低修订号 Resume，核对 owners 和房间存档最低 tick。逐房接管 | 已提交迁移归目标，只有预留的归源端。旧代次写入失败，未确认投递可按原序号继续 |
| 账号撤销通知遗漏 | 在共享 AccountVersionStore 提升下限，再通知各签发方和 Gateway。检查 revoke_account_report 的两组失败列表，以原下限重试 | 静默连接被清退，旧票据和低代次重签被拒绝，离线实例重新加入后仍执行新下限 |
| 发货前收到争议 | [暂停并独立裁决](production-readiness.md#支付争议与发货拦截)。扫描 disputed_orders，确认 Disputed 已持久化。若已是 Delivering，核对原账本和投递记录 | 放行后按原号补发。永久拦截后确认没有入账、回执或发货事件，核对等待中的退款是否转为 NoDelivery |
| 付款完成但发货未知 | 核实渠道结果、商户号、金额和订单号，用 settlement 对账。通过 pending 和 recover_pending 按原业务号补发 | 余额、流水、邮件和 Outbox 一致。不能确认外部结果时保留人工核对记录 |
| 消费缺号或死信 | 查 Subscription::next_sequence、原始事件及既有业务结果，使用 ReplayBook 记录操作者、原因和结果 | 水位按顺序推进，同一业务号只生效一次，未知结果经复核 |
| 成局或赛季结算中断 | 重开队列后先查原房间。分区榜冻结后沿用原结算号重试，结算完成再逐分区 archive | 同一队伍只进入一局，核对全局名次、获奖和未获奖角色余额，以及全部分区归档 |

关键限制见[生产验收清单](production-readiness.md)。单权威文件锁无法独立完成跨主机仲裁。[多笔退款](production-readiness.md#同一订单多笔退款与履约中登记)按渠道退款编号逐笔处理。等待履约的记录先核对发放流水，已发放才进入独立审批。巡检游标、审批和重试都用案例号。不能整除的金额、未决争议和补库存需另行核实。

## 5. 按区服关闭社交能力

启用 Cargo 特性 `social` 后，构建 [Social](../../crates/liltwire-app/src/social.rs) 时可用 `with_features(SocialFeatures { guilds: false, ..Default::default() })` 禁用公会。各副本应使用同一策略。切换开关不会删除持久记录。

| 开关 | 关闭后的效果 |
| --- | --- |
| friends | 停止好友申请、接受、列表和新私聊 |
| parties | 停止队伍创建、邀请、加入、成员查询、队伍发言和整队匹配 |
| guilds | 停止公会创建、邀请、加入、成员查询和公会发言 |
| chat | 停止发言和消息列表。历史举报与复核仍可处理 |

关闭的操作返回 `Unsupported`。移除好友、退出组、屏蔽和举报仍可用。聊天开启时历史消息按原接收范围和当前屏蔽规则展示。复核接口只向授权人员开放。

### 聊天留存与举报归档

仅向授权后台开放以下接口。按区服使用可信时间与保留策略。到期清理和证据归档是两个操作。

1. `prune_messages(before)` 删除时间严格早于截止秒的历史消息，保留边界消息、举报证据、发送序号和限流状态。该操作只处理本次可见记录，需周期执行。先确认申诉窗口，删除后不能再对该消息新建举报。
2. 使用 `archivable_reports(after, limit)` 从 0 开始分页，单页 1–64 项。只返回已复核且原消息已退出历史的案例。每轮重新从 0 扫描，避免遗漏延后复核的低编号案例。
3. 调用 `archive_report(case, operator, at)`。先保留证据、复核结果和首次归档人，再写举报人与消息号的去重绑定，最后移除活跃记录并释放 512 个名额之一。中断时沿用原案例重试。冲突时保留现场核对，禁止覆盖证据。
4. `reports` 只查活跃记录，`archived_report(case)` 读取已完成归档。活动记录、证据和绑定必须一致备份。归档仍保留原文，不等同于匿名化或删除。证据保管期限和到期处置由宿主决定。

## 6. 复验与交接

```sh
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
cargo +stable test --locked -p liltwire-app --features adapters,fjall --test rollout_store
cargo +stable test --locked -p liltwire-app --features eventbus,fjall --test framework capacity_
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement partitioned_awards
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test checkout --test commerce --test crash_recovery
```

核对命令实际执行的测试数，按需另行运行带外部数据库环境变量的忽略项。分区结算测试模拟首笔奖励已入账后两次重开，覆盖去重和分区导出。跨主机掉电、真实支付回调、移动设备和持续负载需要独立演练。

交接记录至少写明测试环境、候选与回滚修订、证书序列号、各实例回执、故障时间线、恢复耗时、可核实的数据损失范围和未验收项。保留脱敏日志及校验记录，排除私钥、凭据、票据和消息正文。
