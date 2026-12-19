# liltwire-cluster

[English](README.md) · [项目首页](../../README.zh-CN.md) · [Workspace](../../README.md)

在多个 World 节点间调度房间、迁移整局游戏，并向当前房间所有者投递有界消息。每个目录由一个驻留内存的协调器管理。游戏宿主负责运行模拟、验证服务身份、续租，并在外部系统提交写入时核对归属。

## 运行示例

在工作区根目录使用 Rust stable 执行以下命令。前两个示例会自行分配本机回环端口，完成断言后退出，无需预先启动协调器或数据库。

```sh
cargo +stable run --locked -p liltwire-cluster --example realms
cargo +stable run --locked -p liltwire-cluster --example cluster_match
```

- [realms](examples/realms.rs) 在两个区服中注册三个 World。两个区服中的本地房间 42 分别解析到 `east-a` 和 `west-a`。示例确认一次投递，拒绝跨区服路由及过期路由，随后用新代次复用本地房间号。
- [cluster_match](examples/cluster_match.rs) 在协调器进程中启动两个子进程。源节点在比分为 `[1, 1]` 时冻结房间。目标节点恢复比赛、处理消息并核对比分 `[1, 2]`，最后打印 `mailbox=acknowledged`。每个游戏进程使用独立的临时存档目录。

如需运行[独立协调器](examples/coordinator.rs)，在单独的终端运行以下命令。演示只接受回环明文连接，信任节点自行声明的 ID。按 Ctrl+C 停止服务并丢弃内存状态。

```sh
cargo +stable run --locked -p liltwire-cluster --example coordinator -- 127.0.0.1:7200
```

## 选择目录

| 使用场景 | 服务端与客户端 | 标识规则 |
| --- | --- | --- |
| 单个可信节点池 | [`Coordinator::serve_as` 和 `Client::register`](src/lib.rs) | 宿主将已验证的非零 `u64` 节点号绑定到连接。客户端用正整数 `u32` 声明房间容量 |
| 独立区服与固定后端名称 | [`Realm::serve_as` 和 `WorldClient::register`](src/realm.rs) | 联合验证区服与节点身份。区服号、本地节点号和本地房间号均为非零 `u32` |

每个池创建一个协调器，或为每个区服号创建一个 `Realm`。所有已接入的连接共用同一实例的克隆，并在监听器处限制连接数。调用 `serve_as` 前先完成服务身份验证并保护通信链路。`Coordinator::serve` 信任注册请求，仅适用于受控测试网络。

`Realm::new` 验证不可变的 `WorldNode { id, capacity, backend }` 名单。节点号与后端名称在名单内分别唯一。完整名单由单帧 `LWR1` 握手消息传递，服务端强制执行配置中的容量。`WorldClient::lookup` 返回含可信后端名的 `Route`。用这个名称和网关当前的路由版本构造 [`Placement`](../liltwire-gateway/src/lib.rs)。房间代次与玩家授权仍需另行核对。

`Route::owner()` 按 `(realm as u64) << 32 | local as u64` 生成全局键。存档使用全局房间号，信箱中的发送方编号也包含高位的区服号。调用底层迁移接口时传入 `WorldClient::client_mut()`，提交后重新查询路由。

## 注册、调度与限制

[目录状态变更](src/directory.rs) 由单个互斥锁串行执行，持锁期间不做网络 I/O。每条连接同时只处理一个 RPC。协议版本 1 使用 Postcard 编码，并通过 `TcpSession` 长度帧传输。目录消息上限为 16 KiB 加 128 字节元数据余量，外层长度头另计。

| 设置 | 默认值 | 作用 |
| --- | --- | --- |
| `max_nodes` / `max_rooms` | 64 / 4,096 | 活跃注册节点数和目录条目数。尚未核对处理的过期房间仍占用目录条目 |
| `lease_duration` | 30 秒 | 只有 `heartbeat` 会续期。按默认值配置时建议使用单调时钟每 10 秒续租 |
| `transfer_timeout` | 10 秒 | 预留期间源、目标节点各占一个槽位，目录在处理请求时回收到期预留 |
| `messages_per_room` / `max_queued_bytes` | 64 / 8 MiB | 每房间未确认消息数与全部队列的负载字节数。单条负载范围为 1 字节至 16 KiB |
| `first_epoch..=last_epoch` | `1..=u64::MAX` | 单次协调器生命周期内可分配的代次闭区间。撤销迁移也会消耗已分配的代次 |

1. 每条连接只注册一次。服务端等待首次请求和客户端等待每个响应的时限均为 5 秒。普通业务消息不会续租，断开连接后节点可能保留注册直到期限届满。
2. 对新房间调用 `assign(room)`，对已有房间调用 `lookup(room)`。有空位的节点中，已占用槽位与容量之比最低的节点优先，预留也计入占用。比例相同时编号小的节点优先。所有者可能是其他节点。
3. 被选中的节点在激活前调用 `check(owner)`。在外部存储提交时再次原子校验完整归属与租约，心跳失败时停止写入。即使路由暂停，也可用 `inspect(room)` 查看最后记录，查询结果只供核对。
4. 成功处理所有未确认消息并停止房间后，调用 `release(owner)`。复用该房间号时会分配新的代次。

## 信箱投递

`send(owner, sequence, payload)` 按发送方租约和目标房间代次维护正整数递增序号。成功入队返回 `true`。重复或更旧的序号返回 `false`，即使之前的消息已经确认也是如此。跳号会使跳过的序号失效。队列满时返回 `WouldBlock`，不推进序号。新的发送方租约可重新开始计数，队列中已有的消息保留原始 `sender_lease`。

只有持有房间的节点可以读取和确认先进先出队列的队首。使用匹配的回执确认前，重复读取会得到同一条消息。在负载中携带稳定的业务操作号并幂等处理。如果处理成功后 `ack` 的回复丢失，以下回调仍可能遇到重试。

```rust
use liltwire_cluster::{Client, Owner};
use std::io;

async fn consume_one(
    receiver: &mut Client,
    owner: Owner,
    apply_once: impl AsyncFnOnce(&[u8]) -> io::Result<()>,
) -> io::Result<bool> {
    let Some(delivery) = receiver.poll(owner).await? else {
        return Ok(false);
    };
    apply_once(&delivery.payload).await?;
    receiver.ack(owner, delivery.receipt).await?;
    Ok(true)
}
```

未确认消息会阻止正常迁移和释放。撤销迁移保留原序号历史。提交后目标房间使用新代次和空信箱。过期接管会丢弃旧代次未确认的消息，必须跨越这些状态变更保留的事件需要独立的持久化日志。

## 整房迁移与恢复

[`transfer`](src/transfer.rs) 要求专用、已认证且有序的节点间连接，每个节点各自提供 [`CheckpointStore`](../liltwire-game/src/storage.rs)。文件存储 `SnapshotStore` 和可选的[数据库适配器](../liltwire-storage/src/lib.rs) 都实现了该接口。源节点与目标节点必须使用**不同的目录或数据库命名空间**。在源端存储中预写新代次可能导致源端无法回滚。

| 阶段 | 必要操作 | 写入权限 |
| --- | --- | --- |
| 冻结 | 停止输入，处理完信箱消息，调用 [`Room::freeze`](../liltwire-game/src/lib.rs) 并等待周期存档任务结束。保留冻结后的游戏状态 | 旧句柄永久关闭 |
| 预留 | 源节点调用 `prepare(owner, target)`。保持双方租约有效，为两端的存储操作预留时间 | `lookup` 和常规房间操作返回 `WouldBlock` |
| 暂存 | 并行执行 `transfer::send` 和 `transfer::receive`。保存源端状态，核验预留，解码并保存目标端状态，再标记 `ready` 并返回回执 | 目标节点持有 `Staged`，尚无权启动房间 |
| 提交 | 源节点收到有效回执后调用 `commit`。目标节点在 `Staged::start` 中核对新归属，随后重新绑定全部玩家 | 只有新所有者可以通过 `check` |

游戏编解码应覆盖成员、已执行的输入序号、待处理动作和随机状态。传输使用带版本的清单和 32 KiB 分块。BLAKE3 摘要覆盖新旧归属、tick 和负载。目标节点在分配内存前检查负载上限。流读写时限与目录预留期限独立计算，仅收到回执还不能激活房间。

- **提交前失败。** 撤销尚未提交的预留，核对原归属，再用 `FrozenRoom::resume` 恢复处理。目标节点上可能留有预写存档。
- **提交应答丢失。** 通过其他已注册连接查询归属。已提交但内存状态丢失时，使用可信的最低 tick 调用 `transfer::restore`，激活前核验返回的暂存状态。回退副本、错误代次和过旧的 tick 都会被拒绝。
- **所有者过期。** 先隔离旧写入者并核对权威存档。`recover_expired` 在申请新代次前校验最新存档，取得代次后再次保存。若保存失败，重试前核对目录与存储。单独调用 `Client::recover` 只改变归属。

## 测量本机性能

[directory_load](examples/directory_load.rs) 固定 64 个已注册节点，对同一房间执行 20,000 次归属检查。比较其他房间有 0 和 2,048 个待提交迁移时的总耗时。单线程计时包含内存流上的帧处理、RPC 和调度，不含跨机网络延迟。

```sh
cargo +stable run --locked --release -p liltwire-cluster --example directory_load
```

## 故障处理与验证

| 错误种类 | 处理建议 |
| --- | --- |
| `InvalidInput` / `InvalidData` / `FileTooLarge` | 核对限制、标识、编解码版本、负载长度与存档完整性 |
| `AlreadyExists` / `NotFound` | 处理重复注册或已有房间，重新查询缺失或已过期的预留 |
| `WouldBlock` | 重试前检查容量、待确认消息及迁移状态 |
| `PermissionDenied` / `NotConnected` | 停用过期的身份、归属或回执，通过仍有效的授权连接重新核对 |
| `TimedOut` / 意外断开 | 取消或超时会使客户端失效，发起下一次写操作前核对上一次操作的结果 |
| `StorageFull` | 代次区间或内部序号空间耗尽时停止分配，禁止回绕复用 |

协调器重启会丢失内存目录和信箱。恢复写入前，隔离旧协调器，分配不与历史重叠的代次区间，从可信外部记录重建归属。本 crate 未提供多副本共识、自动主从切换或跨租约去重。

[目录](tests/directory.rs)、[区服](tests/realm.rs) 和[迁移](tests/transfer.rs) 测试使用 Rust、回环套接字、虚拟时间和临时存储。可以运行完整套件，也可按测试目标单独运行。

```sh
cargo +stable test --locked -p liltwire-cluster
cargo +stable test --locked -p liltwire-cluster --test directory
cargo +stable test --locked -p liltwire-cluster --test realm
cargo +stable test --locked -p liltwire-cluster --test transfer
cargo +stable fmt -p liltwire-cluster --check
cargo +stable clippy --locked -p liltwire-cluster --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings -D missing_docs" cargo +stable doc --locked -p liltwire-cluster --no-deps
```
