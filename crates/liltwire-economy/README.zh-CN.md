# liltwire-economy

[English](README.md)

测试用 `Bank::memory()`，持久化启用 fjall、postgres、mysql 或 redis 并调用 `Bank::database(db)`，共享连接池。仅受信宿主根据档案取得区域、区服、角色三元组。Economy 提供增减、转账、余额和核对，Bank::apply 支持可叠加物品与唯一权益。资产号和数量为正。业务请求号和原因码使用可见 ASCII，长度分别为 1 至 128 和 1 至 64 字节。不得记录余额、流水或凭据原文。

## 故障与补偿

每个独立经济体使用持久、不可淘汰、支持线性一致读和单键 CAS 的专用命名空间，保留默认负载上限。命名空间内串行处理，不跨库转账。服务端在 econ:head:v1 分配递增 u64 操作号并持久化完整计划。先扣再入，每个 econ:acct 以操作号和步骤号隔离迟到写入。目标余额溢出则第二步退回源账户。遇到 I/O 超时继续原计划，不盲目退款。对外读取余额前必须完成待处理计划并复核头指针。

econ:log 逐笔保存时间、原因、各方和前后值，econ:req 按全局唯一业务请求号摘要索引。重复调用核对全部参数并返回原收据。不同参数返回 AlreadyExists，余额不足返回 PermissionDenied，溢出返回 InvalidInput，竞争过多返回 WouldBlock，须有界重试。启动先 recover，已知编号用 order 查询终态，结果未知以相同参数重试。后端故障可能暂停整个命名空间。禁止清空头指针或删除部分键。每次操作包括拒绝记录都需预留流水与索引空间，迁移前归档全量一致快照。此实现优先保证恢复，串行头限制吞吐量。

后台循环调用 flush_one 直至返回 false，始终使用同一专用持久 OutboxStore。流水同时保存投递意图，队列接受后推进 econ:cursor。KV 与队列不共享 SQL 事务，至少一次投递。消费者按稳定事件 UUID 去重并与业务结果一起提交，载荷为 postcard 编码的 Fulfillment。

运行 `cargo +stable test -p liltwire-economy --features fjall`。忽略的 PostgreSQL 测试需要可丢弃的 LILTWIRE_TEST_POSTGRES。

## 原生 SQL 事务

支付入账使用 `Economy::credit_purchase`。只有受信服务在商户订单和渠道成功通知已经核对后才能构造 `PurchaseCredit`。按商户隔离账本，预留业务键 `shop:{order}`。原生 SQL 在同一事务中写入订单号、按渠道区分的交易号与首个通知 ID 的索引、余额、流水和 `economy.fulfilled` 事件。相同绑定返回原收据，复用交易号或修改发放参数返回 `AlreadyExists`。结果未知时先查询 `SqlBank::purchase_receipt`。

商户状态、邮件和 `shop.delivered` 使用[分步恢复](../../docs/zh/production-readiness.md#支付与履约恢复)。KV 路径依靠商户日志保障渠道交易唯一。历史上只调用过普通 `credit` 的 SQL 流水没有支付绑定，切换前须核对存量订单，禁止为通过检查而重发。用独占空库运行 `cargo +stable test --locked -p liltwire-economy --features postgres --test payment_atomic -- --ignored --exact postgres`，MySQL 替换两处后端名称。

每个数据库 schema 可使用一个 `SqlBank::postgres(pool)` 或 `SqlBank::mysql(pool)` 作为经济权威。传入有界 SQLx 主库连接池，配置查询超时，迁移时调用 ensure_schema。通过 Economy 接口写入，序号行锁串行化事务，余额、流水、请求索引、序号和 SqlOutbox 同事务提交。使用同连接池的 SqlOutbox 派发。禁止同一账户混用原生 SQL 和 KV 两份账本。提交结果未知时使用同一请求号重试。每个测试使用全新独占空库，分别设置 LILTWIRE_TEST_POSTGRES 或 LILTWIRE_TEST_MYSQL。

```sh
cargo +stable test --locked -p liltwire-economy --features postgres --test sql -- --ignored --exact postgres
cargo +stable test --locked -p liltwire-economy --features mysql --test sql -- --ignored --exact mysql
```

同一命名空间建议共享一个 Bank 并克隆句柄。克隆之间在进程内异步排队写入，降低重复争抢日志头的成本。独立句柄和跨进程写入继续由存储 CAS 协调。慢存储可能拉长后续请求的等待时间，宿主应限制并发并为整个请求设置期限。取消后沿用原请求号核对。SqlBank 仍走原生事务。

## 查询丢失的业务回执

`Economy::lookup_request` 核对完整请求，返回原操作号和终态。相同请求号但玩家、资产、数量、方向或原因不一致时返回 `AlreadyExists`。KV 读取前会先协助完成已持久化的未决计划。查询不会新建扣款或入账。自定义后端缺少索引时应保留 `Unsupported`，避免把不可查当作未支付。

核对购买请用 `lookup_purchase`。原生 SQL 还会核对订单、交易号和首个通知 ID 的绑定，任一记录不符均应暂停并调查。商户归档后仍需保留这些索引和原流水。游戏内冲正使用独立键 `shop:reversal:{order}`，流程见[归档与冲正](../../docs/zh/production-readiness.md#终态归档与冲正)。

## 本地示例

[转账与重放核对](examples/trade.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-economy --example trade
```
