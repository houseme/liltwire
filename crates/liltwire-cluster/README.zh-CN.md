# liltwire-cluster

[English](README.md) · [项目首页](../../README.zh-CN.md) · [Workspace](../../README.md)

在多个 World 节点间调度房间、迁移整局游戏，并向当前房间所有者投递有界消息。每个目录由单个协调器管理，默认驻留内存，也可启用本地持久化。游戏宿主负责运行模拟、验证服务身份、续租，并在外部系统提交写入时核对归属。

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

未确认消息会阻止正常迁移和释放。撤销迁移保留原序号历史。提交后目标房间使用新代次和空信箱。内存模式在过期接管时丢弃旧代次未确认消息。持久模式保留未确认投递，但发送者换租约后仍需按业务号去重。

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

### 持久目录与异常恢复

使用 [Coordinator::persistent](src/directory/journal.rs) 或 `Realm::persistent`，在阻塞线程上打开可信独占目录。首次选 `OpenMode::Create`，重启选 `OpenMode::Resume(min_revision)`。最低可信修订号应由独立记录提供。持久模式不使用 `seal`，无法打开最新数据时保持停写。禁止自动创建替代目录或强行回退上一份文件。

目录在应答前同步包含房间归属、序号水位、信箱和房间值的完整记录。崩溃后所有租约到期，未提交的迁移自动撤销，已分配的代次仍被消耗。重新注册后核对 `owners()` 和 `inspect`，再调用 `recover`。同一房间的 `write_value(owner, expected, bytes)` 检查所有者、在场租约和版本，限 16 KiB，随房间释放而删除。更大的存档请使用 [RoomArchive](../liltwire-app/src/recovery.rs)，为其独占该房间值。其他外部业务写入仍需独立隔离。

默认的 `persistent` 格式每次持久变更都会重写整份有界目录。多机仲裁、磁盘掉电保证和高频写入吞吐应在部署环境单独验收。见[异常退出测试](tests/directory.rs)和[提交前后测试](src/directory/journal.rs)。

### PostgreSQL 协调器接管

启用 `postgres`，所有候选者连接同一可写主库，使用相同的目录名、区服配置和容量。此模式由 [PostgreSQL 单行条件更新](https://www.postgresql.org/docs/17/transaction-iso.html)裁决协调器任期。部署必须防止数据库双主、丢失已确认事务或整库回退。不得从只读副本判断租约，不得让旧文件目录同时服务同一组房间。

1. 迁移账号执行 `Coordinator::ensure_postgres_schema(&pool).await?`。只在首次建池时调用 `Coordinator::postgres(pool, name, limits, OpenMode::Create, ttl)`。常驻账号只需表的 SELECT 和 UPDATE 权限。目录名为 1 至 128 字节的字母、数字、点、下划线或连字符，租期为 1 秒至 1 小时。
2. 备用进程调用 `Coordinator::standby_postgres(pool, name, limits, min_revision, ttl, poll)`。轮询间隔须为正且不超过租期。按区服使用 `Realm::postgres(id, limits, nodes, pool, name, OpenMode::Resume(min_revision), ttl)`，只对 `WouldBlock` 退避重试。历史房主必须仍在名单中。保留独立可信的最低目录修订号。没有记录、校验失败或结果不明确时停止并核对，禁止改为 Create。
3. 接管成功后按上节恢复房间。将 `maintain_leadership()` 与接入任务放在同一监督循环，续约失败立即撤销就绪状态，停止接入并关闭已有连接。宿主负责流量发现、World 重新注册、外部写入隔离及恢复后重新就绪。每个成功的目录操作均在主库核对任期、修订号和[数据库时间](https://www.postgresql.org/docs/17/functions-datetime.html)。进程内的 `stats`、`owners` 和任期号仅供诊断。
4. 每次持久变更写入完整目录，编码上限 64 MiB。控制每池房间、信箱、值大小及并发连接数，压测数据库延迟、写放大和续约余量。存储错误、超限或执行 SQL 期间被取消会使所有副本句柄停用。提交结果不确定时重新接管并复核已提交版本，避免重复业务副作用。

[接管测试](tests/postgres.rs)会主动改写租约和损坏测试记录。仅为一次性空库设置 `LILTWIRE_TEST_POSTGRES`，仓库根目录运行

```sh
cargo +stable test --locked -p liltwire-cluster --features postgres --test postgres -- --ignored --test-threads=1
```

### 可选增量模式

热点房间的值或信箱频繁变化时，可在**全新专用目录**调用 `Coordinator::incremental(path, limits, OpenMode::Create)` 或 `Realm::incremental`。重启用同一入口和 `OpenMode::Resume(min_revision)`。全量和增量两种格式互不兼容，禁止用空目录代替故障目录。既有实例保持原模式，切换前离线核对并迁移业务状态。

完整归属、代次和信箱保存在基础快照。写入房间值、入队及确认只替换上次基础快照以来发生变化的房间集合。集合超过 32 个房间，或者注册、分配、迁移预留、提交、释放、接管时，写入新的基础快照。旧增量按修订号失效。每次持久变更在确认前同步。任何一个当前文件缺失、损坏、低于可信修订号或与基础快照不匹配都会阻止恢复。停写后将整个目录作为一组备份。

[基准程序](examples/durable_load.rs) 使用临时目录，预热 10 次，每组测量 100 次写入，最后重开并核对目录修订号、房间数和信箱字节。输出的 `head_bytes` 是本次写入对应的快照文件长度。磁盘实际写入量还受同步和文件系统行为影响。

```sh
cargo +stable build --locked --release -p liltwire-cluster --example durable_load
target/release/examples/durable_load full
target/release/examples/durable_load incremental
```

### 计划重启

1. 停止准入、投递和迁移。排空信箱、核对迁移结果，冻结房间并保存权威状态、最低 tick 与归属。保持旧写入者停写。
2. 调用 `Coordinator::seal()` 或 `Realm::seal()`。未确认消息或有效预留使封存返回 `WouldBlock`。成功后所有克隆和已有连接永久停止受理目录操作。可重复取回相同快照。
3. 调用 [DirectorySnapshot::encode](src/snapshot.rs)，将完整字节和对应的存档版本原子发布到可信存储。写入失败时保持停服并重试。快照只含区服、归属、代次和序号水位。校验和可检测内容损坏，无法识别历史快照回退。
4. 隔离旧协调器，确认读到最新快照。限制读取大小后调用 `DirectorySnapshot::decode(&bytes, limits.max_rooms)`。从可信分配器取得不重叠的新代次区间，`first_epoch` 必须大于 `snapshot.last_epoch()`，撤销的迁移也消耗代次。预留的代次数至少覆盖全部存量房间，完成接管后再开新房。
5. 调用 `Coordinator::restore(limits, &snapshot)`，或 `Realm::restore(id, limits, nodes, &snapshot)`。区服和原节点必须匹配。重新注册节点，按 `snapshot.owners()` 逐房核对 `inspect` 结果。此时旧租约全部失效，按[存档恢复测试](tests/transfer.rs)使用 `recover_expired` 和 `Staged::start`，确认归属后开放流量。

意外宕机会丢失未封存的内存目录和信箱。旧快照不能证明当时的最新归属。内存模式不提供自动接管或跨租约去重。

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

## 独立最低修订号

全量和增量模式均可使用 `Coordinator::with_revision_floor` 或 `Realm::with_revision_floor`。在阻塞启动阶段打开目录后立即调用，再复制句柄和启动服务。首次明确初始化时两处使用 `OpenMode::Create`。为现有目录补建记录前，先从独立可信来源核对目录修订号。每次重启都要重新接入保护，示例中的两个目录、限制和最低修订号由宿主提供。

```rust,ignore
let mode = OpenMode::Resume(minimum);
let directory = Coordinator::incremental(data_path, limits, mode)?
    .with_revision_floor(floor_path, mode)?;
```

每次持久变更先写目录，再同步独立修订号，之后才应答。第二次同步失败会封停目录。重开时拒绝缺失、损坏、回退到前一份的记录以及低于下限的目录。若目录已提交、下限尚未更新，重启时会先推进下限，再允许服务。应答丢失时仍需按业务号核对结果。

为每个权威实例固定一个单独受保护的目录，保留原区服绑定，避免和数据卷一起回滚。该记录只比较修订号，无法识别同修订号的不同内容，也无法仲裁跨主机写入。不要在恢复失败时改用 Create。启用后每次持久变更会增加文件读写和同步，应单独测量延迟。
