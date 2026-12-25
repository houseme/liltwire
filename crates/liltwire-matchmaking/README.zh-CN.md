# liltwire-matchmaking

[English](README.md) · [示例与测试](tests/matchmaking.rs)

每个区服使用单写者 Matchmaker。宿主先验证组队及玩家归属，再传入 MatchRequest，成员由 (region, realm, user) 和首选位置组成。模式号非零，分数从权威存储读取。

```toml
revision = 1
positions = [1, 2, 2, 3]
tiers = [0, 1200, 1500, 1800]
initial_gap = 50
expand_per_second = 10
relax_seconds = 20
expire_seconds = 60
```

用 RatingPolicy::parse 解析配置，在下一次轮询前通过 publish 发布更高版本。座位数保持不变。tiers 指展示段位的下界。队伍分数取入队时成员评分的算术平均值向下取整。以模式中最早等待的队伍为基准，按到达顺序贪心选择完整队伍，分差上限随等待秒数线性扩大。到达 relax_seconds 后解除位置和分差限制。过期时间在入队时固定。大队伍可能因人数无法凑齐而等待，按实际等待时间和分差调参。

1. 全队进入 Lobby，部分失败则撤销已入队成员。取消对整个队伍生效。
2. 宿主提供全局唯一房间号并执行 poll。人数不足继续等待，房间满则返回 WouldBlock 并保留有效票据。Lobby::match_selected 检查整组原始票据，预留房间后一次性分配成员。匹配器维护本地和全局房间号双向索引。
3. 保留 MatchResult，调用 assign 请求集群 Client 分配归属，校验 owner 后启动。结果不明时用新连接查询原房号。目录释放后再关闭本地房间。队列不跨重启保存，宿主需确保玩家只由一个实例匹配。
4. 对局结束后按每个玩家递增的结果号调用 RatingStore::record。Elo 期望值为 1 / (1 + 10 ^ ((对手分 − 本人分) / 400))，K = 32，变化量四舍五入。CAS 竞争最多尝试八次，最近结果号可重放，旧号拒绝，重试必须使用原参数。多人结算由宿主协调。

默认 MemoryRatings 仅在内存保存。启用 fjall、postgres、mysql 或 redis 后可传入共享 Database，按 rating:{region}:{realm}:{user} 键存 Postcard 数据。入队与结算在同步游戏 tick 之外执行。

```sh
cargo +stable test --locked -p liltwire-matchmaking --features fjall
```

当入选队伍连续位于队首时，移除成本只与选中队伍数有关。跨模式或位置约束导致跳选时，按原顺序压缩剩余队列，最坏仍需遍历全部队伍。位置索引在创建和发布策略时生成，每个位置编号可以对应多个席位，每场最多 128 人。

## 本地示例

[按位置整队匹配](examples/party.rs) · [测试和压测指南](../../docs/zh/user-guide.md)

```sh
cargo +stable run --locked -p liltwire-matchmaking --example party
```

## 可恢复匹配

[DurableQueue](src/durable.rs) 在同一 `Store` 中保存整队票据、准入分数、过期时间与成局名单。使用可信 Unix 秒，禁止时钟回退。每个区域和区服的票据号、全局房间号分别单调递增。使用同一套策略与容量重开，等所有票据和房间排空后再升级策略版本。等待上限和全部房间席位之和最多 32,768。

`poll` 原子移除票据并保存成局意图，重试同一房间号返回原名单。重启遍历 `intents` 后调用 `place`，先查归属再分配。宿主需预留唯一房间号并串行化放置与释放，旧房间过期先接管，确认释放后再 `close`。见[Fjall 重开测试](tests/matchmaking.rs)。
