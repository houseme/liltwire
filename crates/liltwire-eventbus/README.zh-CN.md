# liltwire-eventbus

[English](README.md)

主题示例为 game.score。每个生产者在各主题内从 1 连续编号，跨生产者无全局顺序。事件携带 UUID、Unix 秒、版本与 postcard 负载。整个信封上限 16 KiB，大数据只传引用，禁止携带凭据和完整档案。重试沿用原字节和 UUID。

1. 业务提交时保存事件意图。SQL 事务使用 EventEnvelope::outbox_event 并调用 SqlOutbox::append_postgres_tx 或 append_mysql_tx。KV 将待发意图写进同次 CAS，再扫描补发。
2. 每个订阅使用独立持久队列、命名空间及串行工作任务，按订阅补发未完成投递。发布成功仅表示已入队。tick 可选 Ingress::bounded 暂存，try_send 返回被拒事件并递增 rejected()。按峰值速率和允许停顿时间确定容量，压测监控积压、最老延迟、拒绝及死信数。
3. Subscription::dispatch 用共享持久 Store 保存订阅、主题、生产者的消费水位。重复事件直接确认，缺号等待重试。崩溃或租约失效可能造成至少一次投递，业务端应在提交副作用的同一事务中按生产者与序号去重。
4. OutboxBus::run 对慢消费独立限时，版本错误及重试耗尽进入死信。暂停相关生产者，修正版本或补发缺号，经受控运维入口按序重放死信 UUID。
5. cluster_bus 使用专用房间邮箱及独立传输序号，接收端先校验发送节点，再落业务并确认。集群入队不持久，发送方保留意图直至业务回执。故障切换后查询新归属并重发未确认事件。坏队首需人工核对。

允许本机回环通信后运行 `cargo +stable test -p liltwire-eventbus`。

## 本地示例

[事件去重与顺序](examples/consume_score.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-eventbus --example consume_score
```

## 缺号与死信

先调用 `Subscription::next_sequence(producer)` 查询持久消费水位所对应的下一个序号。按源日志补齐缺口后，使用[受审计重放](../liltwire-app/src/repair.rs)恢复死信。外部副作用仍需去重。
