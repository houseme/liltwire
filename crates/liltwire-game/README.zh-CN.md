# liltwire-game

[English](README.md) · [工作区中文首页](../../README.zh-CN.md) · [Workspace](../../README.md) · [Apache-2.0](../../LICENSE)

每个多人房间由一个 Tokio 任务维护权威状态。游戏定义玩法，房间按顺序处理命令并推进模拟，订阅者按自己的速度读取不可变快照。大厅、场景、空间索引、状态同步和存储模块也可独立使用。

## 运行示例

所有命令均在工作区根目录执行，使用 Rust stable（最低 1.100.1，edition 2024）。以下示例无需启动网关、数据库或其他外部服务。

```sh
cargo +stable run --locked -p liltwire-game --example arena
cargo +stable run --locked -p liltwire-game --example scenes
cargo +stable run --locked -p liltwire-game --example netcode
cargo +stable run --locked -p liltwire-game --example input_stream
cargo +stable run --locked -p liltwire-game --example weak_link
cargo +stable run --locked -p liltwire-game --example interpolation
```

| 示例 | 预期结果 |
| --- | --- |
| [arena](examples/arena.rs) | 玩家 20 进入再离开玩家 10 的视野，回放逐步验证两个 tick。 |
| [scenes](examples/scenes.rs) | 玩家 20 重连后，旧席位发来的移动和断线消息均被忽略。第 3 个 tick 仍能看到玩家 20。 |
| [netcode](examples/netcode.rs) | 服务端处理碰撞后，客户端重放一条输入，将预测位置修正为 `(2, 0)`。第 0 步的射击在第 1 步回溯时命中，到第 5 步已过期。 |
| [input_stream](examples/input_stream.rs) | 第二个数据包补回丢失的移动输入。执行两个固定步长后输出 `ack=2 tick=24 position=2`。 |
| [weak_link](examples/weak_link.rs) | 模拟链路丢弃第 2 步的数据包。第 3 步以已确认的第 1 步为基准，恢复两名玩家的位置。 |
| [interpolation](examples/interpolation.rs) | 临时句柄 `-1` 只与实体 `42` 配对一次。远端实体插值后的位置为 `x=15`。 |

## 启动房间

在工作区成员的 `[dependencies]` 下加入 `liltwire-game.workspace = true`，并为工作区的 Tokio 依赖启用 `rt`、`time` 和 `macros` 特性。[本包清单](Cargo.toml)没有定义可选特性。Rust 代码中的包名为 `liltwire_game`。

```rust
use liltwire_game::{Game, Room, RoomConfig};

struct Score(u32);

impl Game for Score {
    type Command = u16;
    type Snapshot = u32;

    fn apply(&mut self, points: u16) {
        self.0 = self.0.saturating_add(u32::from(points));
    }

    fn tick(&mut self, _: u64) {}

    fn snapshot(&self) -> u32 {
        self.0
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (room, owner) = Room::spawn(Score(0), RoomConfig::default())?;
    let mut observer = room.subscribe();
    assert_eq!(observer.latest().state, 0);
    room.try_send(5)?;
    room.shutdown();
    assert_eq!(owner.await?.0, 5);
    assert_eq!(observer.latest().state, 5);
    Ok(())
}
```

[Room](src/lib.rs) 在第 0 步发布初始状态。每次时钟触发时，房间先确定本步要处理的队首命令，按入队顺序逐条调用 `Game::apply`，再调用 `tick` 并发布 `snapshot`。即使本步没有命令，模拟也会推进。回调同步执行，宿主需另外限制输入字节数与回调耗时。

| `RoomConfig` 字段 | 默认值 | 运行行为 |
| --- | --- | --- |
| `tick_period` | 50 毫秒 | 至少 1 毫秒。错过调度时跳过积压的时钟触发，避免集中补算。 |
| `command_capacity` | 256 | 按排队命令条数计量。`try_send` 返回 `Full` 或 `Closed` 时会交还原命令。 |
| `max_commands_per_tick` | 64 | 限制每步处理的命令条数，其余命令留待后续步骤。 |

成功入队只表示房间接纳了命令。`subscribe().latest()` 立即读取当前视图，`changed().await` 等待更新，在订阅结束后返回 `None`。慢订阅者可能跳过中间状态。购买等需要逐条确认的事件应使用独立的投递路径。

## 从匹配到游戏运行

1. 宿主先认证玩家。[Lobby](src/lobby.rs) 限制每个非零玩家 ID 只能在一个队列或一个房间中。`enqueue` 可无限期等待。`enqueue_with_timeout` 使用 Tokio 单调时钟，等待时长必须为正。准入、取消和匹配时会自动回收过期票。空闲时可调用 `purge_expired`，它返回本次回收的数量。`waiting_count` 只计算有效票。
2. `match_room(mode)` 在指定模式下按排队顺序选出最早的一组玩家。人数不足时返回 `Ok(None)`。房间数量达到上限时返回 `WouldBlock` 并保留有效票。私人组队可使用 `create` 和 `join`。房间 ID 只在当前大厅内有效。模拟启动失败时调用 `close` 释放成员。
3. 使用 [Scenes](src/scene.rs) 的 `create` 创建等待中的场景，逐个调用 `join`，在服务端保存每位玩家的 `Seat`。调用 `start` 时必须满足最低人数，且全员已准备。运行中的场景要先 `finish` 再关闭。即使最后一名玩家转入等待中的场景，源场景与目标场景的阶段也都保持不变。
4. [Router](src/router.rs) 读取非零的小端 `u16` 操作码。负载上限不含这两个字节。注册的解码函数接收宿主提供的玩家 ID 并校验负载。将原始席位随命令一起入队，执行时调用 `Scenes::check` 校验。
5. 在固定的模拟步骤边界调用 `Scenes::advance_to`。离线席位会占用容量，直到场景推进至到期的 **tick**。宿主先验证重连凭据，再调用 `resume` 签发新代次并清除准备状态。席位代次、网关会话代次和房间归属代次各自独立。

## 调度输入与复现丢包

1. 自定义模拟循环时，用最后完成的 tick、步长和单次最大步数初始化 [FixedStepClock](src/simulation.rs)。向 `advance` 传入本次经过的时间。时钟会保留积压的整步和不足一步的余量。调用 `advance(Duration::ZERO, step)` 可继续处理积压。`Room` 已有独立时钟。
2. 将 [TickResponse](src/netcode/input.rs) 与待确认的 `TickProbe` 配对。`estimate` 扣除服务端处理时间，并假设上下行延迟对称。宿主决定可接受的目标 tick。
3. 用相同的非零代次和序号起点初始化 `InputSender` 与 `InputReceiver`。发送队列容量不能超过接收窗口。`record` 分配序号，`packet` 优先携带最早未确认的输入，再用最近的输入填满剩余位置。另行限制字节数。
4. 将下一个 tick 传入 `receive`，并将允许的历史步数设为零，即可排除已完成的步骤。按目标 tick 和序号暂存已接纳的输入，并限制暂存量。即使收到重复包，也要回传累计确认 `InputAck`。发送端调用 `acknowledge` 释放重传槽位。**接收确认包含过期输入。** 客户端预测校正应使用游戏实际执行的序号。
5. 每个方向使用独立的 [SimulatedLink](src/net_sim.rs) 和种子。先调用 `receive(now)` 释放已到达的包，再调用 `send(now, encoded_len, packet)`。用 `next_delivery` 单调推进时间。默认队列最多容纳 1,024 个包，声明的总字节数最多为 4 MiB。通过 `NetSimConfig` 设置延迟、抖动、丢包、重复、乱序和带宽。保持种子与调用顺序一致即可复现到达次序，无需套接字或定时器。

## 发布玩家视图

- [Grid](src/aoi.rs) 使用稀疏网格索引整数坐标。`visible` 排除观察者自身，包含半径边界上的实体，结果按 ID 排序。使用 `changes` 时为每个观察者保留独立的上次可见集合。发布前先过滤私有字段。
- 每个可见范围单独维护一份 [History](src/netcode.rs)。`frame` 以客户端确认的最后**已应用**步骤为基准。基准不可用，或增量条目比全量条目更多时，返回全量视图。遇到 `Apply::NeedFull` 时请求 `frame(None)`。代次变化时重置历史、客户端副本、预测状态和确认记录。
- 需要接收乱序增量时用 [BufferedReplica::new(epoch, max_entities, max_pending)](src/netcode/buffered.rs)。`push` 返回 `None` 表示等待基线或已有更新的同基线帧。收到基线后自动连续应用，只确认 `replica().tick()`。按不同基线计数，每个基线只保留最新帧。超限或跳过无法补齐的基线时返回 `Some(Apply::NeedFull)`，请求全量。宿主限制字节数及等待时间，超时调用 `discard_pending()` 后请求全量。坏增量不会部分写入，先前成功应用的帧保留。
- `Prediction::reconcile` 接收权威状态与最后已应用的输入序号，再按顺序重放未确认输入。预测缓冲区满时返回 `WouldBlock`。为 `in_range` 单独保留权威位置历史。采样缺失、时间在未来或采样已过期时返回 `None`。宿主负责校验射击时刻并限制序列化数据大小。

每个远端实体使用独立的 [Interpolation](src/netcode/presentation.rs) 缓冲区。按单调不减的到达时间插入完整状态，例如在收到 `Apply::Applied` 后从 `Replica::state` 提取位置。缓冲区允许 tick 乱序，忽略重复样本，只保留最近的若干步。到达抖动与迟到样本会在设定范围内增加渲染延迟。将上下限设为相同值可固定延迟。`sample(tick, fraction)` 扣除延迟后返回前后两个状态的引用和插值比例，超出保留范围则返回 `None`。实体瞬移、移除或更换数据流时重置缓冲区。

预测本地实体时，每步调用 `PredictedEntities::advance_to` 并移除已过期的临时实体。`register` 为临时句柄签发 `PredictionKey`，达到容量上限时返回 `WouldBlock`。服务端通过已授权的玩家视图回传关联键，`resolve` 将其与已验证的服务端 ID 配对一次。宿主仍需验证归属。重建匹配表时使用新的代次。

## 停机、回放与恢复

`shutdown` 停止接收输入并分批处理已接纳命令。等待房间任务结束，确认结果或故障。迁移时使用 `freeze(&mut owner)`，在归属明确前保留冻结后的游戏状态。旧句柄永久关闭。只有确认源节点仍持有该房间，才可本地恢复。参见[整房迁移](../liltwire-cluster/src/transfer.rs)。

[Recorded](src/simulation.rs) 在有限窗口内保留命令和快照，包括没有命令的步骤。起始 tick 必须与 `Room::spawn_at` 一致。`ReplayLog::replay` 校验起点、步骤连续性及每步生成的快照。回放时固定玩法版本、随机种子与遍历顺序，关闭外部副作用。未记录的隐藏字段无法校验。

[CheckpointStore](src/storage.rs) 支持本地 `SnapshotStore` 和[数据库适配器](../liltwire-storage/src/lib.rs)。存档应完整编码成员、随机状态和已应用输入序号等恢复数据。`storage::record` 写入首次读到的视图、周期更新和最后发布的状态。存储过慢时可能跳过中间步骤。交接前应等待录制任务与房间任务都结束。

文件存储要求使用支持文件锁、硬链接、原子替换及目录同步的可信目录。归属代次和 tick 各自都不能回退。完全相同的保存请求可以重试。使用 `restore` 检查 `used_previous`，若发生回退，先核对进度再恢复写入。校验和用于检测损坏，宿主负责确认归属并重放缺失输入。

## 提交本地业务变更

在处理阻塞任务的工作线程上使用 [Ledger](src/transaction.rs)。读取业务版本，将它与严格递增的正整数操作 ID 一起传给 `commit`。同一账本的键值变更、回执及可选发件箱事件写入同一个原子检查点。提交结果不确定时使用完全相同的参数重试。版本冲突返回 `WouldBlock`。已跳过或已被回执窗口淘汰的操作 ID 无法复用。

默认单次请求或整个账本编码后最多 4 MiB，最多保存 4,096 个键、256 条回执和 1,024 条待确认事件。各工作线程及重启前后的限制应保持一致。`pending` 重复读取队首，直至 `ack` 成功。接收方需按账本 ID 和事件 ID 去重。原子提交范围仅限单个账本，不覆盖其他账本、房间存档或外部服务。

## 验证

```sh
cargo +stable test --locked -p liltwire-game
cargo +stable test --locked -p liltwire-game --test input_stream --test net_sim --test presentation
cargo +stable fmt --check -p liltwire-game
cargo +stable clippy --locked -p liltwire-game --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D missing_docs -D warnings" cargo +stable doc --locked --no-deps -p liltwire-game
```

Rust 测试覆盖[房间调度](tests/room.rs)、[匹配和视野](tests/gameplay.rs)、[场景代次](tests/scene.rs)、[状态同步](tests/netcode.rs)、[冻结和回放](tests/simulation.rs)、[存档恢复](tests/storage.rs)和[事务重试](tests/transaction.rs)。本地文件系统及进程退出测试无法证明部署环境下的断电持久性。

## 弱网视图压测

运行 `cargo +stable run --locked --release -p liltwire-game --example view_load -- buffered`，再将最后一个参数改为 `plain`。两种接收端使用相同的固定发送计划和随机种子，按 0%、2%、10% 模拟丢包。`need_full` 记录请求信号次数，发送方每 32 步固定发送全量帧。指标说明和复测记录见[路线图](../../ROADMAP.md#5-容量实测与后续工作)。
