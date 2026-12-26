# 双机故障演练、渠道账单与常驻服务监控

[English](../en/resident-operations.md) · [生产验收](production-readiness.md) · [系统回归](regression.md)

## 双机故障演练

[failover](../../crates/liltwire-app/examples/failover.rs) 在两个独立进程之间通过专用 PostgreSQL 主库协调。每端各自运行回环 World，主机之间无需开放游戏端口。两端设置同一隔离空库的 `LILTWIRE_TEST_POSTGRES`，跨机时使用受保护的内网、校验数据库证书和主机名。禁止连接生产库。每轮更换运行标识，使用 1 至 48 个 ASCII 字母、数字、下划线或连字符。程序不会删除已有目录或改写数据库时钟。

在仓库根目录构建，选择与目标一致的程序。两台机器使用同一代码和相同运行标识。

```sh
cargo +stable build --locked -p liltwire-app --features postgres --example failover

CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
  cargo +stable portable build --locked --release --audit \
  --target x86_64-unknown-linux-gnu.2.31 -p liltwire-app --features postgres --example failover
```

ARM64 使用 `aarch64-unknown-linux-gnu.2.31`。Linux 产物在 `target/<架构>-unknown-linux-gnu/release/examples/failover`。下文假设已将目标程序放在各自主机的当前目录。

| 场景 | A 端先启动，等待 phase=seeded | B 端随后启动 | 通过条件 |
| --- | --- | --- | --- |
| 停续租、旧主保持在线 | `./failover primary trial01 pause` | `./failover standby trial01` | A 确认 late_write=rejected，A/B 均退出 0 |
| 突然退出 | `./failover primary trial02 exit` | `./failover standby trial02` | A 收到 B 的准备标记后直接退出 86，跳过析构，B 退出 0。单独看到 86 不能判成功 |

A 先提交 90,000 字节快照、tick 37 和一条待投消息，再暂存一个未发布版本。B 就绪后 A 停止续租或退出。租期为 4 秒，B 使用控制器取得任期 2，核实历史归属、快照内容和新代次。B 必须确认不存在迟到标记、消息只确认一次，并成功写回和读取 tick 38。两端各自超时为 90 秒。B 输出的 `ready_upper_ms` 从发出准备标记之前计到新归属首次通过检查，包含同步等待，使用同一主机的单调时钟。它不含客户端重登或业务追平。

**此前的本机基线。** 首次同时启动时两端并发建表，PostgreSQL 报 23505。改由 A 独立建表，B 限时等待。修正后原生双进程同时启动的 pause / exit 分别为 4638 / 4604 ms，B 先启动的 pause 为 4657 ms。两个 ARM64 Debian 容器与一个 PostgreSQL 17 容器通过无外网的 Docker 网络运行，两项分别为 4399 / 4344 ms，库中均为任期 2、修订号 9。每项是单次观测。尚未验证真实跨主机网络分区、数据库主备切换或生产恢复时限。

### 2026-12-26 上海双机 Spot 复验

在 `e4a42ae` 上使用 stable Rust 1.101.0 和 cargo-portable 0.9.0 本地构建。两台上海 B 区 `ecs.t5-lc2m1.nano` 各有 1 vCPU、512 MiB、20 GiB 高效云盘和 Debian 12.9，无 Swap、无公网 IP。使用云助手直传归档，两端校验包和三个程序的 SHA-256。A 机运行 PostgreSQL 15.20，启用 TLS、fsync 和同步提交。两机通过独立 VPC 连接同一写主库，客户端验证服务器证书和地址。

```sh
CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
  cargo +stable portable build --locked --release --audit \
  --target x86_64-unknown-linux-gnu.2.31 -p liltwire-app --features commerce,postgres \
  --example failover --example resident --example simulation
```

每轮使用独立标识。前两轮先启动主端，后两轮交换主备并先启动备用端。数据库始终留在 A 机。每次主端均从修订号 5 开始交接，备用端恢复 90,000 字节的 tick 37 快照，确认一条消息，写入并读回 tick 38。数据库最终回读均为任期 2、修订号 9。

| 主端 → 备用端 | 模式 | 主端 / 备用端退出码 | 就绪时间上界 | 迟到写入 |
| --- | --- | --- | ---: | --- |
| A → B | pause | 0 / 0 | 4,243 ms | 拒绝 |
| A → B | exit | 86 / 0 | 4,546 ms | 原进程已退出 |
| B → A | pause | 0 / 0 | 4,608 ms | 拒绝 |
| B → A | exit | 86 / 0 | 4,505 ms | 原进程已退出 |

**常驻服务中断。** 用独立的 resident 样本执行一次 seed，得到最低修订号 4。A 进入任期 2、修订号 6，收到撤销通知并核对回执。确认 B 处于等待状态后，仅对 A 的 resident 进程发送 SIGKILL。子进程退出码为 137。B 进入任期 3、修订号 8，重新核对同一回执，再以 SIGTERM 正常退出。数据库中订单绑定、`economy.fulfilled` 和 `shop.delivered` 各一条。支付使用离线样本，控制总线为进程内存。该结果验证测试回执与事件的持久化，未接入真实渠道。

**并行负载。** UTC 07:28:01–07:33:01，按[双机模拟步骤](simulation.md)在 A 运行独立 TCP World，在 B 运行 10 名节拍客户端。300.021 秒内获得 29,510 次应答，10 人全部重连，失败 0，98.36 请求/秒。应答延迟 P50 / P95 / P99 / P99.9 分别为 0.5 / 0.8 / 0.9 / 3.7 ms。每秒采样一次，A / B 各 300 / 301 次，最低可用内存分别为 229,896 / 282,844 KiB，采样到的单个演练进程最高 VmHWM 为 8,336 / 7,740 KiB，OOM kill 增量均为 0。VmHWM 数据不含 PostgreSQL。负载与故障演练共用机器，客户端没有连接被切换的房间。

**成本与范围。** 两端同处一个可用区，未配置公网带宽，设置 35 分钟自动释放兜底，采样后主动释放。已核实两台实例、两块盘、安全组、交换机与 VPC 均已删除。部署时按实时库存与[抢占式实例计费规则](https://help.aliyun.com/zh/ecs/spot-instance)核价。四次结果仅供功能验证。尚未模拟整机抢占、主库丢失、跨可用区网络分区或在线玩家跟随房间迁移。

## 渠道账单只读对账

启用 `statements`。宿主先用渠道官方流程验证下载来源、完整性和所属商户，限制解压体积，保留原始明细与独立汇总。仅向 [Statement::parse](../../crates/liltwire-app/src/commerce/statement.rs) 传入已解压 CSV。在阻塞线程解析，再调用 `shop.compare_statement(&bill, &expected_orders, &bank).await`。文件指纹用于复核重放，不能替代渠道验签。禁止把账单内容当作已认证回调或自动补扣授权。

| 支持的导出配置 | 绑定及金额口径 |
| --- | --- |
| [微信支付 v3 普通商户 ALL](https://pay.wechatpay.cn/doc/v3/merchant/4013071246) | UTF-8，检查应用、直连商户、特约商户号 0、CNY、交易日与汇总行。读取含优惠的订单金额和申请退款金额。按微信退款单号核对，非最终退款状态单独报告 |
| [支付宝交易订单](https://help.alipay.com/enterprise/knowledgeDetail.htm?knowledgeId=201603401913)及[业务账单字段](https://s.apifox.cn/apidoc/docs-site/3618910/doc-3271416) | 本实现支持中文 trade 明细的 UTF-8 / GBK 子集。要求 `#账号:[商户账号]`、完成时间、业务类型、订单金额、退款批次号或商户退款单号。交易为正，退款为负。使用订单金额，商家实收仅供其他核对流程使用 |

金额用整数分计算。上限为 16 MiB、100,000 条明细。日期以渠道业务日为准。控制清单的 rows 是明细数，charges 与 refunds 分别为原始收款和退款的正数合计。expected_orders 来自同一渠道、商户及业务日的独立本地收款索引。空数组只检查渠道到本地的方向。不要用本地收到延迟通知的时间推断渠道日期。重复交易号、错商户、金额格式错误或汇总不符会拒绝整批。

对照[微信样本](../../crates/liltwire-app/tests/fixtures/wechat-all.csv)、[支付宝样本](../../crates/liltwire-app/tests/fixtures/alipay-trade.csv)及同名 TOML。测试库必须与接管演练、其他订单测试分开。以下第一条命令会在专用空库建表并写合成订单。随后可换用同一测试库的只读账号执行第二条命令。

```sh
cargo +stable test --locked -p liltwire-app --features statements,ops,postgres \
  --test statements -- --ignored --test-threads=1 postgres_trade
cargo +stable run --locked -p liltwire-app --features statements,ops,postgres \
  --example statement -- crates/liltwire-app/tests/fixtures/alipay-trade.toml \
  crates/liltwire-app/tests/fixtures/alipay-trade.csv
```

[对账命令](../../crates/liltwire-app/examples/statement.rs) 不执行建表和发奖。退出 0 表示给定范围内无差异，2 表示完成但有差异，1 表示未完成。样本预期退出 2，四条明细一条匹配，另外三条分别为未绑定收款、渠道有款无单、退款待复核。反向核对再发现一条本地有单无渠道收款。行号按明细从 1 开始，缺失行显示 None。受限后台可用报告定位订单，公开输出只显示汇总和行号。

订单核对覆盖活跃及已归档记录。启用 `ops` 后，退款只有与已核实冲正记录及扣回回执一致，或确认无需发放时才可核销。账本或存储不可用时重试，差异需独立复核。该工具不下载账单、不处理资金流水或银行结算，不发起真实支付或退款。实际签约商户导出仍需独立验收。

## 统一管理、指标与告警

启用 `commerce`，参照 [resident](../../crates/liltwire-app/examples/resident.rs) 构建 [ResidentManager](../../crates/liltwire-app/src/maintenance/resident.rs)。使用同一商户的订单、账本、邮箱、发件箱和可信的整单查单白名单，传入当前 World 名单和共享控制总线。独立进程调用 `run`。启用 `postgres` 后可调用 `run_with_controller`，由恢复回调返回持有连接和心跳的服务 future。只有已确认的任期才启动查单、履约、核账和撤销补送。任期丢失会取消子令牌和本任期任务。停止时取消根令牌并等待任务结束，后续重试使用原业务键。

- 启动前取得 `manager.monitor()`，通过 `Server::with_resident_monitor` 接入现有 `/metrics`。如需影响 `/readyz`，另加 `readiness_probe(move || monitor.ready())`。所有任务至少成功读取一次索引且无活动告警后才就绪。正常候选等待不接流量。
- 监控 `liltwire_resident_ready`、`liltwire_resident_serving_term`、`liltwire_resident_failure_streak`、`liltwire_resident_success_age_seconds`、`liltwire_resident_publish_errors_total` 和 `liltwire_resident_statement_differences`。年龄 -1 表示尚无样本。按固定槽位区分渠道，不向指标写入账号、交易号或原始错误。每个告警流保持白名单顺序稳定。
- 默认连续 3 个失败轮次或索引读取失败触发告警。首次报告和下一次计划重试后各有 60 秒宽限。限流等待计入计划。完整无错误扫描后清除失败状态。通过 `monitor.record_statement(&report)` 登记账单，使用相同文件及相同本地索引的无差异重查解除告警。每个管理器最多跟踪 256 组未解决差异，重启后从宿主档案重放。
- 独立监督 `monitor.run_alerts`。每个实例选择唯一且跨重启稳定的 producer，使用专用持久 Store 和事件队列。仅状态改变时发布 `resident.alerts`，重试保持 UUID 与序号，空集合表示恢复。接收方仍需去重。演练时可分别设置 `LILTWIRE_DEMO_ALERT_PRODUCER=demo-a` 和 `demo-b` 写入测试 SQL 发件箱。另由外部监控检测进程退出和抓取失败。
