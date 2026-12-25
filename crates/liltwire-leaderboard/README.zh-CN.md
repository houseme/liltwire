# liltwire-leaderboard

[English](README.md) · [契约测试](tests/leaderboard.rs)

将共享 Store 传给 Leaderboard::new。每个竞赛分区分配独立赛季号，从配置快照发布带版本的 Season。按玩家连续版本提交权威分数，冲突后重读并重算。按服务端达成时间归属周期，截止后先排空迟到结果再调用 settle。

每赛季一个有序数组，上限 16,384 人。按分数降序、达成时间和玩家三元组升序排序。读写一个有界赛季的编解码和查名次为 O(n)，切页为 O(limit)，每页最多 100 人。独立赛事分区存储。

Open → Settling → Settled。CAS 冻结后榜单就是结算快照，新赛季使用新编号。发奖前锁定结算号，中途失败按原号重试，经济账本按赛季、结算号和名次复用原收据。保留收据至恢复窗口结束。

## 本地示例

[冻结赛季并结算](examples/close_season.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-leaderboard --example close_season
```

## 分区赛季

[League](src/league.rs) 固定赛季规则、分区数、每区容量和迟到宽限期。按角色号取模，最多 256 个分区，每区最多 16,384 人。提交同时核对服务端达成时间和收件时间。满分区拒绝新玩家，已有玩家仍可更新。

`top` 合并每区有序前缀，最多返回 1,024 名。开放期间不保证跨分区快照。宽限期结束后，以同一结算号冻结各分区并按全局名次发奖。结算完成后逐分区调用 `archive` 导出完整成绩。参见[回归测试](tests/leaderboard.rs)。

## 已结算赛季的只读迁移

在原始结算完成后使用 `league.export_archive(&target, 8).await?`，目标为受信的 Store。目标分区数须为原分区数的正整数倍且最多 256。每次只处理一个来源分区，按角色编号重新取模，保留分数、修订号和排名顺序。不会改变在线赛季的分区计划，也不会调用账本。

重开时调用 `LeagueArchive::open(&target, season_id, 8).await?`，核对 `season()`、`settlement()`、`len()` 和每个 `partition(n).await?`。先写按内容摘要寻址的分区，最后发布不可覆盖的清单。中断后用原参数重试。相同赛季和分区数的冲突清单会被拒绝。读取时缺片或摘要不符会报错。未发布的分区可能仍占用空间，清理前需核对所有清单的引用。迁移后保留源数据直至目标完成逐分区复验。
