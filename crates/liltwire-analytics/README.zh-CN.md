# liltwire-analytics

[英文](README.md) · [用例](tests/analytics.rs)

用独立的服务端 32 字节密钥创建 channel。level_enter 仅接受关卡号 level，level_exit 增加 duration_ms，版本 2 可选 completed（0 或 1）。拒绝额外、重复字段及未知版本。只从可信状态采集数字字段，禁止凭据、聊天、定位及用户原文。入队前按作用域用带密钥的 BLAKE3 生成别名，轮换后跨期统计需分组。限制导出访问与保留期限。

单独线程运行 Worker::run 和 JsonLines 或自定义 Exporter。释放全部生产者并等待线程退出即可排空。输出固定字段顺序的 JSONL，别名为字节数组，时间为 UTC 秒，可选字段允许空值。消费者应忽略新增字段。投递尽力而为。单独监控拒收量。排空后用 (dropped + failed_export) / (accepted + dropped) 估算丢失率上界，进程崩溃除外。使用 aggregate 处理有界窗口，按关卡统计进出人数和时长，比较同会话先进入再退出人数与独立进入人数。支持乱序到达。

示例 `retention(&events, 0..86400, 86400..172800)` 返回首日独立进入人数和次日再次进入人数。使用实际 UTC 时间偏移，两个周期使用同一密钥版本。

## 本地示例

[脱敏采集与排空](examples/export_session.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-analytics --example export_session
cargo +stable run --locked --release -p liltwire-analytics --example ingest_load -- 4 50000 1024
```
