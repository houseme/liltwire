# liltwire-trust

运行 `cargo test -p liltwire-trust`，参见[用例](tests/trust.rs)与[英文说明](README.md)。

仅从精确 tick 的权威状态生成观察值，预先排除传送与合法延迟补偿。位移平方超过单步上限平方计 60 分，服务端窗口输入次数超限计 40 分，视野外交互计 100 分。以上权重为示例。使用已标注回放核对误报和漏报并调节阈值，改动检查规则要递增版本。自定义 Check 应保持确定性与常数工作量。

每房间每 tick 共享一个 Budget，最多 4096 次调用。Skipped 代表未评估，需统计。证据至多含 16 个判定码。在模拟循环外异步调用 RiskStore，重试沿用原事件。宿主负责有界队列、监控、归档与保留期限。复核权威回放与规则版本后才提交处罚，风险事件本身不会封禁玩家。

## 本地示例

[行为预算与证据](examples/review_input.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-trust --example review_input
```
