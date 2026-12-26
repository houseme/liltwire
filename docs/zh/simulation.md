# Liltwire 五类模拟验证与真实验收

[English](../en/simulation.md) · [Roadmap](../../ROADMAP.md) · [运维手册](operations.md) · [单台 Spot 验证](spot-validation.md) · [系统回归](regression.md)

2026-12-26 完成本地 S1–S5 基线，随后在两台阿里云 Spot 上复验 S1 和 S5。代码复用现有协调器、支付适配器、网络模拟器、Outbox 和 World，仅增加[模拟入口](../../crates/liltwire-app/examples/simulation.rs)及场景测试。所有命令在框架根目录执行，支付、通知和用户身份均采用测试数据。

### 验证记录的范围

本地专项组合共通过 114 项，默认忽略的 5 项另用临时 PostgreSQL、MySQL、Redis 单机和三节点集群补跑通过。四项仲裁和模拟器测试单列。跨机运行使用当时工作区的 Linux 交叉编译产物，与随后依赖升级后的本机回归分开计证。最终 `6520d75` 加本轮变更全特性通过 648 项、失败 0 项、默认忽略 59 项。不能将重叠用例相加。CI 已加短负载和自然接管步骤，尚无本轮远程执行结果。

## 阶段一 · 本地自动化

### S1 跨进程仲裁

使用空的临时 PostgreSQL 主库。设置 `LILTWIRE_TEST_POSTGRES` 为测试连接地址，账号需能建表。禁止用生产库或只读副本。首次使用新作用域，等待主进程输出 `term=1 saved=1` 后启动备用进程。下面的等待适用于本地快速启动，慢环境需按日志确认。

```sh
cargo +stable test --locked -p liltwire-cluster --features postgres --test postgres -- --ignored --test-threads=1
cargo +stable build --locked -p liltwire-app --features postgres --example simulation
sim=target/debug/examples/simulation
scope="trial_$(date +%s)"
"$sim" primary "$scope" &
pid=$!
sleep 1
"$sim" standby "$scope" && wait "$pid"
```

[四个故障用例](../../crates/liltwire-cluster/tests/postgres.rs)覆盖并发争抢、未提交迁移、存储丢失、取消、损坏和区服名单。双进程另测自然过期。主进程写入房间值和一条消息，然后停止续租。备用进程通过数据库时钟等待 6 秒租约到期。必须看到任期 2、读取原值、确认原消息且再次查询为空、修订号推进至 2。原进程仍在线，旧写入与续租均须失败。这里使用一个 PostgreSQL 主库仲裁，未模拟数据库自身双主或数据卷掉电。

### S2 支付与 S4 通知

```sh
cargo +stable test --locked -p liltwire-providers --all-features --test payment_channels --test payment_replay
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test checkout --test commerce
cargo +stable test --locked -p liltwire-adapters --features kubernetes --test outbox
cargo +stable test --locked -p liltwire-app --features eventbus,fjall --test framework capacity_
```

- [支付渠道](../../crates/liltwire-providers/tests/payment_channels.rs)使用离线材料验证支付宝、微信支付和 Apple 等渠道的签名及载荷处理。[商城回调](../../crates/liltwire-app/tests/checkout.rs)对同一事件提交 100 次，只有一次首次受理。迟到的待支付状态、错误金额、错误环境与未通过校验的回调不得改变已履约状态。核对余额、回执邮件和发货通知均只生效一次。
- [通知测试](../../crates/liltwire-adapters/tests/outbox.rs)使用本机 HTTP 接收端和真实 OutboxDispatcher。按顺序返回 429、500、502、503，随后记录成功但断开连接，最后返回 204。接收方按同一个事件 ID 去重，应只有一次效果且待处理和死信均为零。其他用例覆盖超时转死信和重放。`kubernetes` 特性仅复用项目已有 HTTP 客户端，不连接集群。
- 在独立空库另行运行 SQL checkout 和订单查单测试。两套 PostgreSQL 测试使用不同数据库。配置 `LILTWIRE_TEST_POSTGRES`、`LILTWIRE_TEST_MYSQL`、`LILTWIRE_TEST_REDIS` 和 `LILTWIRE_TEST_REDIS_CLUSTER` 后按[适配器指南](../../crates/liltwire-adapters/README.zh-CN.md)执行相应忽略项。通知接收服务属于模拟，未向真实手机号、邮箱或值班群发送消息。

### S3 移动端和弱网

```sh
cargo +stable test --locked -p liltwire-game --test net_sim --test netcode -- --nocapture
cargo +stable test --locked -p liltwire-app --test session_transport
cargo +stable test --locked -p liltwire-app --test browser -- --include-ignored --test-threads=1
LILTWIRE_IOS_SIMULATOR="$IOS_UDID" cargo +stable test --locked -p liltwire-app --test browser -- --ignored --test-threads=1
LILTWIRE_ANDROID_EMULATOR="$ANDROID_SERIAL" cargo +stable test --locked -p liltwire-app --test browser -- --ignored --test-threads=1
```

最后两条按可用设备选择，先启动模拟器，只设置一个目标变量。iOS 使用已启动设备的 UDID，Android 使用 `adb devices` 列出的 `emulator-*` 序列号，确保 adb 在 PATH。浏览器测试需要 tsc，未指定模拟器时默认启动隔离 Chrome。Android 模拟器使用 10.0.2.2 访问宿主回环。不得把此测试服务暴露给公网。

[固定种子矩阵](../../crates/liltwire-game/tests/net_sim.rs)用 20 毫秒步长发送真实序列化帧。下列三元组依次是单向基础延迟、丢包率、额外抖动上限，时间单位为毫秒。它们是测试输入，不是运营商实测值。

| 局域网 | Wi-Fi | 5G | 4G | 弱网 | 极弱网 |
| --- | --- | --- | --- | --- | --- |
| 5 / 0% / 1 | 30 / 0.5% / 10 | 50 / 1% / 15 | 100 / 3% / 30 | 300 / 10% / 100 | 800 / 30% / 300 |

每档叠加 5% 重复、10% 乱序和 5 秒暂停。检查恢复后收到全量基线、旧包无法回退状态、最终 tick 600 一致。[会话测试](../../crates/liltwire-app/tests/session_transport.rs)在 30 秒宽限期内模拟离线 5、29 秒并重连，离线 31、120 秒则拒绝旧票据并重新登录。虚拟时钟另推进 72 小时，验证 288 次续期、72 次重连和序号连续。

### S5 持续负载

```sh
cargo +stable run --locked -p liltwire-app --example simulation -- local 10 300
for players in 100 500 1000 5000; do
  target/debug/examples/simulation local "$players" 15 || break
done
```

仅在隔离回环或私网使用。程序使用合成玩家号和明文 TCP，不能用作对外的认证服务。每位玩家收到应答后等待 100 毫秒，半程断线 50 毫秒并恢复。逐条核对身份、负载和服务端序号。任何客户端失败导致非零退出。直方图步长 100 微秒，分位数为桶上界。计时从全部登录后开始，包括重连与登出，单次延迟仅统计调用往返。玩家数 1–5,000，时长 1–259,200 秒。

| 环境 | 玩家 | 秒 | 应答 | QPS | P50 ms | P95 ms | P99 ms | P99.9 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 本机 | 10 | 300.038 | 29,240 | 97.45 | 0.6 | 1.3 | 1.6 | 3.7 |
| 本机 | 100 | 15.034 | 14,600 | 971.12 | 1.3 | 3.2 | 4.7 | 8.7 |
| 本机 | 500 | 15.192 | 68,643 | 4,518.29 | 1.5 | 27.1 | 72.2 | 137.7 |
| 本机 | 1,000 | 15.112 | 103,790 | 6,868.18 | 3.0 | 198.0 | 281.6 | 482.2 |
| 本机 | 5,000 | 15.372 | 370,008 | 24,069.60 | 67.4 | 160.8 | 201.6 | 240.2 |
| 双机 Spot | 10 | 300.036 | 29,480 | 98.25 | 0.7 | 0.8 | 0.9 | 2.4 |

全部玩家都完成重连，无应答错误。本机为调试构建，World 和客户端同进程。四档 15 秒测试仅用于暴露失败，1,000 人时尾延迟已明显增大。禁止用单轮结果推导线性容量。下一阶段按 100 人 15 分钟、500 人 30 分钟、1,000 人 1 小时、5,000 人 2 小时逐级扩展，再做 24 和 72 小时真实稳态测试。每档先确定 CPU、内存、错误率和延迟预算，任一超限即停止加压。虚拟时钟不能替代长稳压测。

## 阶段二 · 双机 Spot

```sh
CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
  cargo +stable portable build --locked --release --audit \
  --target x86_64-unknown-linux-gnu.2.31 -p liltwire-app --features postgres --example simulation
```

1. 选两台同一隔离内网的临时实例，限定自动释放时间，不开放公网入站。通过授权通道加密分发相同程序，逐台校验。使用专用临时 PostgreSQL，限制连接来源并为跨机数据库连接校验证书。两台机器使用相同的作用域和数据库。
2. A 运行 `./simulation serve "$PRIVATE_ADDR:17931"`，B 运行 `./simulation load "$PRIVATE_ADDR:17931" 10 300`。PRIVATE_ADDR 为 A 的内网地址。另开终端，A、B 分别执行第一个阶段的 primary 和 standby 模式。同步检查两端退出状态。任期测试只中断续租，不关闭数据库。
3. 本轮使用上海 B 区两台 `ecs.t5-lc2m1.nano`，每台 1 vCPU、512 MiB、20 GiB 系统盘、Debian 12.15、无 Swap。A 同时运行 PostgreSQL 15 和 World，B 运行负载。2026-12-26 04:40 UTC 两进程完成接管，旧主拒写，原消息确认一次。负载结果见上表。约每秒采样，A/B 最低系统可用内存分别为 301956/345268 KiB，模拟进程最大观测 VmHWM 分别为 5276/5188 KiB，不含数据库。两端 oom_kill 均未增加。
4. 首次监控脚本引号错误导致运行中断，修正后重跑，表格只计完整执行。测试后已确认两台实例、两块系统盘、安全组、交换机和 VPC 全部释放。未测试真实抢占、跨地域分区和 PostgreSQL 主库故障切换。

## 阶段三 · 真实渠道与真机验收排期

T 为具备独立测试商户、测试商品、批准的 Webhook 接收端和两台授权设备的首个工作日。以下为待执行计划，未向第三方预约或发起交易。

| 窗口 | 负责角色与目标 | 验收动作和证据 |
| --- | --- | --- |
| T | 支付负责人，支付宝、微信支付 | 各自官方可用的沙箱或受控测试商户完成下单、验签、查单、重复通知与退款。对比脱敏渠道凭据、订单、账本、回执与 Outbox |
| T+1 | iOS 与支付负责人，Apple IAP | 沙箱测试账号和商品执行购买、恢复、重复通知及撤销。核对环境、交易绑定、签名与单次权益 |
| T+1 | 值班负责人，测试 Webhook | 只向批准的测试地址投递，核查限流、丢应答、恢复、重放和事件 ID 去重，不通知生产群 |
| T+2 | 客户端与 QA，Android、iPhone 各一台 | 用候选客户端完成 Wi-Fi/蜂窝切换、锁屏、进后台 5/29/31/120 秒及前台恢复。记录 OS、构建号、代次、序号和最终房间状态 |
| T+3 | 发布负责人 | 逐项复核证据。未决订单、重复扣回、状态回退或未授权写入均阻断发布。修复后重跑失败项与相邻路径 |

本地 Chrome 和 iPhone 16 模拟器（iOS 18.6）各通过当前与历史 SDK 的登录、推送、断线重连、登出。未安装 Android AVD，Google 官方下载服务连接失败，Android 模拟器分支未实测。真实商户、外部通知接收方和物理设备仍需独立验收。只保存脱敏证据，不提交连接串、证书私钥或玩家原文。
