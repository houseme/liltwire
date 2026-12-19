# liltwire-storage

[English](README.md) · [工作区](../../README.zh-CN.md) · [源代码](src/lib.rs) · [Apache-2.0](../../LICENSE)

多个玩家会话可以共享同一组有界连接。本 crate 支持 PostgreSQL、MySQL、Redis 和本地 Fjall，提供按字节读写的业务键与[房间存档接口](../liltwire-game/src/storage.rs)。数据库驱动默认关闭，至少启用一个特性才会提供 `Database`。只使用文件存档的游戏可以直接选择 `liltwire_game::storage::SnapshotStore`。

## 无需外部服务的快速开始

在工作区根目录使用 Rust stable 运行。示例创建临时 Fjall 目录，逐个读取玩家积分、按条件更新并验证预期进度，最后输出吞吐量、延迟和池计数器。

```sh
cargo +stable test --locked -p liltwire-storage --features fjall
cargo +stable run --locked -p liltwire-storage --features fjall --example player_store -- fjall 32 4 2 8
```

上面的示例模拟 32 个玩家共 128 次更新，8 个并发任务共享 2 个阻塞工作槽。参数见[示例源码](examples/player_store.rs)。请通过[工作区清单](../../Cargo.toml)和 [crate 特性](Cargo.toml)选择后端。下面的片段还需要 Tokio 宏及用于创建临时目录的 `tempfile`。

```rust
use liltwire_storage::{Database, PoolConfig};
use std::io;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::fjall(dir.path(), "arena_1", PoolConfig::default()).await?;
    let key = "player:10:score";
    assert!(db.compare_exchange(key, None, b"10").await?);
    assert!(db.compare_exchange(key, Some(b"10"), b"11").await?);
    assert!(!db.compare_exchange(key, Some(b"10"), b"12").await?);
    assert_eq!(db.get(key).await?.as_deref(), Some(b"11".as_slice()));
    assert_eq!(db.stats().in_flight, 0);
    Ok(())
}
```

## 选择后端

| 特性 | 打开方式 | 存储和并发模型 |
| --- | --- | --- |
| `postgres` | `Database::postgres(url, namespace, config)` | SQLx 池与 PostgreSQL 二进制键。通过唯一主键保证首次创建 |
| `mysql` | `Database::mysql(url, namespace, config)` | SQLx 池与 InnoDB，使用 VARBINARY 键和 LONGBLOB 值。请求包需要容纳新旧两个版本 |
| `redis` | `Database::redis(url, namespace, config)` | 轮转使用可重连的多路复用连接。Lua 脚本原子比较并更新单个哈希键 |
| `fjall` | `Database::fjall(path, namespace, config)` | 嵌入式键空间、单写者事务、`SyncAll` 同步提交和有界阻塞任务 |

[后端实现](src/backend.rs) 在替换时保留当前和前一版本。SQL 使用 `liltwire_kv(k, val, prev)`。独立维护数据库结构时应预建匹配的二进制字段，并设置 `create_table: false`。连接地址请从受保护的配置读取，并验证服务器身份。使用 Redis 保存权威数据前，应配置持久化和淘汰策略并验证恢复。Fjall 的工作线程共享已打开的目录，重新打开前需释放全部克隆。

## 业务数据与冲突处理

- 命名空间长 1 至 64 个字符，允许 ASCII 字母、数字、下划线和连字符。键的长度为 1 至 128 个 UTF-8 **字节**。业务值使用 `lw:<namespace>:data:<key>`，房间存档使用 `lw:<namespace>:room:<room_id>`。
- `get` 区分不存在的键（`None`）和已存在的空值。`compare_exchange` 传入 `None` 时只允许新建，传入 `Some(bytes)` 时逐字节比较旧值。即使不改变内容也必须匹配。
- 返回 `Ok(false)` 表示比较失败。先读取最新值，再判断原操作是否仍适用。对于可能回到旧值的数据，将单调版本号一起编码。
- 单次原子更新只覆盖一个键。跨账户转账需要单独设计事务。调用超时或取消后，写入仍可能已提交。涉及奖励或支付时应先核对操作号再重试。

## 房间存档与恢复

完整保存成员、待执行效果、随机状态和已应用输入序号等权威数据。下面的示例假定使用新命名空间并且只有一个写入者，读回时核对整份存档。

```rust
use liltwire_game::storage::{CheckpointStore, RoomSnapshot};
use liltwire_storage::Database;
use std::io;

async fn checkpoint(db: &Database, payload: Vec<u8>) -> io::Result<()> {
    let saved = db.save_checkpoint(RoomSnapshot {
        room_id: 42, epoch: 3, tick: 80, payload,
    }).await?;
    let restored = db.load_checkpoint(42).await?.ok_or(io::ErrorKind::NotFound)?;
    if restored.used_previous || restored.snapshot != saved {
        return Err(io::Error::other("checkpoint needs reconciliation"));
    }
    Ok(())
}
```

房间号和归属代次必须非零。代次和 tick 均不得回退。完全相同的重试会成功，相同代次和 tick 的不同内容会被拒绝。发生竞争时，写入者会重新读取当前版本并复核进度。当前版本损坏时可能返回标有 `used_previous` 的上一版。遇到大小策略不符或格式不支持时会报错，避免静默回滚。键已丢失时返回 `None`。

周期录制时，向 `liltwire_game::storage::record` 传入句柄克隆、房间订阅和确定性编码器。请监督录制任务，在[整房迁移](../liltwire-cluster/README.zh-CN.md)之前等待最终写入完成。源节点和目标节点使用不同命名空间，避免目标预写的版本阻止源端恢复。存档本身无法授予写入租约，每次外部提交都应验证当前归属。

## 连接池容量

在启动时打开一次句柄，在异步处理器中克隆。避免在同步游戏 tick 中等待数据库访问。所有克隆共享以下 `PoolConfig` 限制。

| 设置 | 默认值 | 作用 |
| --- | ---: | --- |
| `max_connections` | 4 | SQL 连接上限、Redis 管理器数量或 Fjall 阻塞工作槽数，允许 1 至 1,024 |
| `max_in_flight` | 64 | 执行和等待中的操作总数上限。超额请求立即收到 `WouldBlock` |
| `acquire_timeout` | 1 秒 | SQL 取连接、Redis 建连或等待本地工作槽的时限 |
| `operation_timeout` | 5 秒 | 包含等待时间的完整调用时限，必须大于等于取连接时限且均为正 |
| `max_payload` | 4 MiB | 单个业务值或房间存档负载上限，允许 1 字节至 256 MiB |
| `create_table` | `true` | 连接时创建缺失的 SQL 表。只读或预建表环境应关闭 |

`stats()` 返回连接数、当前与峰值并发、拒绝数和超时数。嵌入式存储的网络连接数为零。请结合尾延迟观察拒绝和超时计数的增长，按全部实例和大快照的内存占用核算容量。阻塞磁盘任务超时后可能继续占用额度，直至真正退出。

## 测试与测量

第一条命令运行本地测试。第二条需要显式提供一次性测试库的 `LILTWIRE_TEST_POSTGRES`、`LILTWIRE_TEST_MYSQL` 和 `LILTWIRE_TEST_REDIS` 地址。最后一条命令通过 `LILTWIRE_DATABASE_URL` 读取连接地址，在独立命名空间写入数据。禁止使用生产库。

```sh
cargo +stable test --locked -p liltwire-storage --all-features
cargo +stable test --locked -p liltwire-storage --all-features -- --include-ignored
cargo +stable run --locked --release -p liltwire-storage --features postgres --example player_store -- postgres 512 4 4 32
```

[契约测试](tests/storage.rs) 覆盖字节比较、写入竞争、录制、降低上限后重启、键隔离与迁移恢复。[池测试](src/lib.rs) 覆盖过载、取消和损坏存档处理。示例测量的是闭环读写负载，具体假设见[容量指南](../../docs/zh/README.md#数据库与连接池)。
