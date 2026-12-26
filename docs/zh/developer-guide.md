# Liltwire 开发者指南

[English](../en/developer-guide.md) · [使用者指南](user-guide.md) · [贡献流程](contributing.md) · [架构索引](README.md) · [系统回归](regression.md)

本文面向接入业务、维护框架或审核变更的开发者。命令从仓库根目录执行，使用 stable Rust 和已提交的 Cargo.lock。首次运行示例请看[使用者指南](user-guide.md)。

## 1. 选择接入点

| 需求 | 源码与特性 | 宿主需要保证 |
| --- | --- | --- |
| 玩家接入与选服 | [Server](../../crates/liltwire-app/src/server.rs)、[Gateway](../../crates/liltwire-gateway/src/main.rs)，多入口撤销启用 `adapters` | 从受信票据得到玩家和区服身份，分开配置入口、上游与运维证书 |
| 房间数据与恢复 | [RoomArchive](../../crates/liltwire-app/src/recovery.rs)，选择 `fjall`、`postgres`、`mysql` 或 `redis` | 使用持久协调器、专用不可淘汰存储和独立最低修订号 |
| 支付及争议 | [Shop](../../crates/liltwire-app/src/commerce.rs)，启用 `commerce`，审核再加 `ops` | 先校验渠道回调、管理员身份及工单范围，账本和去重记录需保持一致 |
| 排行榜 | [League](../../crates/liltwire-leaderboard/src/league.rs)，启用 `leaderboard` | 可信收件时间、递增成绩修订号、稳定结算号 |
| 社交与风控 | [Social](../../crates/liltwire-app/src/social.rs)，启用 `social` | 角色作用域、内容转义、审核权限、统一的区服开关 |
| 监控 | [CapacityMetrics](../../crates/liltwire-app/src/capacity.rs)，启用 `adapters` | 完整采样后一次发布。通知路由和就绪判定由宿主决定 |

## 2. 写入与恢复

业务命令通过 World 的验证和中间件后仍可能跨越租约到期或迁移。长任务返回时复核当前资格。需要在提交时核对房间所有权的数据，使用 [stage 与 publish](production-readiness.md#房间业务记录的提交隔离)。

1. 调用 `read_record` 或 `load` 获取共享房间修订号。跨多次读取组合数据时检查版本一致。
2. 用原归属和修订号暂存更新。单批最多 64 个名称，值与可选快照共用字节预算。上传成功时旧版本仍可读。
3. 使用原连接所属的活跃租约调用 `publish`。竞争写入后重新读取，迁移预留期间暂停，失去所有权后停止写入。应答丢失需要对账。
4. [独立修订号保护](../../crates/liltwire-cluster/README.zh-CN.md#独立最低修订号)在服务启动前接入。恢复失败时保留现场，不能以重新初始化消除校验失败。独立 SQL 事务和外部调用仍须自行隔离迟到写入。

## 3. 支付、发货与审核

下例在启用 `commerce` 后用于后台显示。状态读取只反映当时的记录。授权、扣款及争议判定要走实际更新接口。

```rust
use liltwire_app::commerce::{OrderStatus, Shop};
use std::io;

pub async fn check_delivery(shop: &Shop, order: u64) -> io::Result<&'static str> {
    Ok(match shop.status(order).await? {
        OrderStatus::Reserved => "verify payment",
        OrderStatus::Cancelled => "closed without payment",
        OrderStatus::Paid => "eligible for delivery or hold",
        OrderStatus::Disputed(_) => "wait for independent review",
        OrderStatus::Withheld(_) => "do not deliver",
        OrderStatus::Cleared(_) | OrderStatus::Delivering | OrderStatus::Credited(_) => {
            "reconcile original effects"
        }
        OrderStatus::Fulfilled(_) => "delivered",
    })
}
```

- [发货争议](../../crates/liltwire-app/src/commerce/dispute.rs)与首次发货竞争同一笔条件写。暂停成功后由另一名管理员裁决。放行先保留审核证据，再恢复原订单。永久拦截保留渠道绑定，不自动补库存或发起退款。
- [冲正](../../crates/liltwire-app/src/commerce/reversal.rs)以案例号为审核、分页和重试标识。同一订单的多笔金额退款共享原金额上限。外部传递 u64 编号时建议用十进制字符串，避免 JavaScript 数值精度丢失。
- 只有原入账已核实的退款才能进入回收流程。永久拦截且无入账时，等待中的退款经核对转为 NoDelivery。成功返回一页 `recover_pending` 后仍要逐条检查内层结果。
- 升级前排空所有旧写入者。新枚举、归档标记和索引上线前，先验证每个读写进程及恢复工具能解析新格式。具体顺序见[生产清单](production-readiness.md#支付争议与发货拦截)。

## 4. 处理并发和停服

| 事件 | 接入动作 | 如何验证 |
| --- | --- | --- |
| 赛季分区已满 | `partitions` 查询状态，使用 `expand` 扩为原数量的整数倍。迁移保留查榜，暂停计分和结算 | 按原顺序重投未确认成绩，重开新布局，核对榜首和单次奖励。见[迁移说明](../../crates/liltwire-leaderboard/README.zh-CN.md#进行中赛季扩分区) |
| 入口换证 | 先分发兼容新旧 CA 的信任包，再按原路径换证。独立网关执行 `reload-tls` | 为 TCP、WSS、QUIC、WebTransport 分别新建连接。旧连接主动排空。见[证书实战](gateway-tls.md) |
| 社交功能关闭 | 同步区服内所有副本策略，保留退出、屏蔽和举报能力 | 核对受限操作返回 Unsupported，已有记录保留，审核路由仅员工可访问 |
| 指标停止更新 | 采集失败时保留上次样本时间，单独监测 HTTP 抓取失败 | 过期时仅保留 Stale 告警，恢复后按新样本判断。见[监控阈值](operations.md) |

## 5. 验证与交付

按改动选择下列测试。检查实际执行数、失败数和忽略原因。数据库专项必须使用独立临时实例。

```sh
cargo +stable test --locked -p liltwire-app --features commerce,ops,fjall --test commerce --test checkout
cargo +stable test --locked -p liltwire-app --features fjall --test crash_recovery
cargo +stable test --locked -p liltwire-cluster independent_floor
cargo +stable test --locked -p liltwire-leaderboard
cargo +stable test --locked -p liltwire-app --features progression,leaderboard,scheduler,fjall --test settlement
cargo +stable test --locked -p liltwire-gateway --bin liltwire-gateway --test tls
cargo +stable test --locked -p liltwire-app --features adapters,profile,fjall --test tls
cargo +stable test --locked -p liltwire-app --features adapters --test framework capacity_
cargo +stable test --locked -p liltwire-app --features social,fjall --test social
```

修改协议时保留[历史 SDK 样本](../../crates/liltwire-protocol/README.zh-CN.md#固定历史生成器的互通测试)，同时验证当前生成器和固定样本。完整门禁见[贡献流程](contributing.md)。交付记录中把本机回归、[低配置 Spot 实测](spot-validation.md)、远程 CI 和真实部署分开记录。
