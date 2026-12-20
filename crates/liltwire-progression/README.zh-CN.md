# liltwire-progression

[English](README.md) · [契约测试](tests/progression.rs)

每个生产版本对应一份校验过的 Rules，在 tick 边界替换服务并为迟到事件保留旧版本。同一窗口内定义固定，指标或周期变化使用新任务号，已有记录不允许套用不同定义。

Progression 作为 Subscriber 接收 game.activity v1。可信生产者提供发生时间、玩家三元组、规则版本、正增量和稳定 UUID。日界为 UTC 零点，周界为周一零点，赛季区间左闭右开。Lifetime 任务表示成就。

每个玩家、任务和周期使用单键条件写原子更新去重集合和进度，最多保留 65,536 个事件 ID，达标后清空集合并停止累加。分发中断时重放原事件。达成后持续可领取，claim_reward 用同一业务键核对并确认入账。宿主配置退避次数和最终告警，回放窗口结束后再归档账本收据和历史任务。

## 本地示例

[日常任务与奖励](examples/daily_goal.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-progression --example daily_goal
```
