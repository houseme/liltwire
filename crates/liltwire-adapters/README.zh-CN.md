# liltwire-adapters 基础设施适配器

[English](README.md) · [工作区](../../README.zh-CN.md) · [API 入口](src/lib.rs)

分别为准入、在线状态、服务发现、消息传输和事件投递选择后端。宿主负责提供已验证的身份、将各适配器绑定到正确的应用和区服、运行后台任务并处理失败。默认构建可以使用内存实现，无需外部服务。

## 选择功能

| [Cargo 特性](Cargo.toml) | 可用实现 |
| --- | --- |
| 默认 | 内存策略、账号状态、票据和验证码存储、在线目录、World 注册表、消息总线及发件箱。需要时可用 DNS 发现 |
| `redis` | 共享状态、准入、在线目录、World 注册、消息、发件箱、回执及就绪检查。票据到期和流消息回收需要 Redis 6.2 或更高版本 |
| `postgres` 或 `mysql` | 使用应用传入的 SQLx 连接池维护账号有效代次下限和事务发件箱 |
| `sql` | 同时启用两种 SQL 驱动 |
| `kubernetes` | 通过 Kubernetes API 实现 EndpointSlice 服务发现、Lease 选主和分区分配 |

按需选择后端。例如工作区成员可声明 `liltwire-adapters = { workspace = true, features = ["postgres", "redis"] }`。启用编译特性不会主动建立连接。同一作用域内的处理器应共享存储实例。独立的内存实例在重启时会丢失状态。

## 跑通 Gateway 和 World

在仓库根目录运行[完整示例](../liltwire-app/examples/adapter_gateway.rs)。示例在两个临时回环端口上启动网关和 World，用一次性票据登录，向当前玩家推送房间号，最后注销并确认在线数归零。

```sh
cargo +stable run --locked -p liltwire-app --features adapters --example adapter_gateway
```

推送成功时会打印 `room=42 queued=1 players=1 sessions=1`。示例中两个服务共享进程内票据签发器。独立部署时，需由可信认证服务校验登录或重连帧，并把连接路由到持有相应状态的 World。

| 应用接入点 | 作用 |
| --- | --- |
| [`GatewayAdapters`](../liltwire-app/src/infrastructure.rs) 和 `Server::with_gateway_adapters` | 分别注入准入策略、账号代次、票据防重放、在线目录、推送和控制通道。通过 `subscribe_sessions` 订阅连接、认证、关闭事件 |
| [`Server::with_registrar` 和 `Server::gateway_with_discovery`](../liltwire-app/src/server.rs) | 注册独立 World，续租并刷新可互换的实例，正常退出时注销 |
| [`WorldBuilder::push_transport` 和 `Context::push_to`](../liltwire-app/src/world.rs) | 按会话、玩家、玩家列表或群组发送类型化事件，业务负责接收权限 |
| `Server::readiness_probe` | 把快速检查加入 `/readyz`。使用 Redis 时还要由宿主运行 `RedisHealth::run`，探针读取 `ready()` |

各能力均可注入自定义实现。参考 [Elura 适配器目录](https://elura.rustyspottedcat.dev/zh/adapters/)划分职责，网关和 World 继续使用 Liltwire 的帧协议。

## 试用本地会话

[可执行示例](src/lib.rs) 先取得 30 秒租约，再登记一个队伍成员并注销会话。真实网关应使用登录服务提供的已验证身份。在仓库根目录运行 `cargo +stable test --locked -p liltwire-adapters --doc` 即可检查此流程。

```rust
use liltwire_adapters::{
    Identity, SessionId,
    online::{MemoryOnlineDirectory, OnlineAdmission, OnlineAdmissionPolicy, OnlineDirectory},
};
use std::{io, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let directory = MemoryOnlineDirectory::new();
    let claims = Identity {
        region_id: 1, realm_id: 12, user_id: 7, account_id: 18, generation: 1,
    };
    let result = directory.acquire(
        SessionId::new_v4(), "gateway-a", claims,
        Duration::from_secs(30), OnlineAdmissionPolicy::default(),
    ).await?;
    let OnlineAdmission::Accepted { lease, .. } = result else {
        return Err(io::Error::other("admission denied"));
    };
    assert!(directory.track_group(&lease, "party-8").await?);
    assert_eq!(directory.group_sessions(1, 12, "party-8").await?.len(), 1);
    assert!(directory.unregister(&lease).await?);
    Ok(())
}
```

## 玩家准入和续租

1. 连接建立时，用可信来源地址和 `AdmissionStage::Connect` 调用 [`AdmissionController::check`](src/admission.rs)。验证凭据和玩家资格后，再用已验证的 `Identity` 检查 `Authenticated` 阶段。每次尝试在每个阶段只检查一次。`RealmAdmission` 限制允许进入的区域和区服组合。固定窗口限流、封禁和维护状态由独立的策略控制。
2. 查询[账号有效代次下限](src/state.rs)，拒绝早于该代次的身份。`ReplayStore` 用于已验证的一次性票据，可信到期时间最多在一天后。`OtpStore` 分开计算验证码有效期与重发冷却时间。验证失败五次后该验证码失效。宿主负责凭据的签发与验证，管理操作应通过受保护的入口执行。
3. 每次登录都要分配新的 UUID，再调用 [`OnlineDirectory::acquire`](src/online.rs)。目录同时检查可选的区服会话上限和重复登录策略。默认策略为 `RejectNew`。`AllowMultiple` 分别计入每台设备，`KickExisting` 返回需要由调用方断开的旧租约。`RealmFull.retry_after` 只是估计值。后端出错和策略拒绝应分开处理。
4. 在到期前续租，**用返回的新租约替换本地保存的旧值**。旧租约不能删除新租约下的群组成员关系。每条会话最多加入 64 个群组。用 `OnlineStatsReader` 监测会话数和去重玩家数，容量判断交给原子准入操作。断线时注销当前租约。

`KickExisting` 要求同时配置目录和会话控制，只有同一账号且代次不低于现有会话的登录才能执行替换。网关先用 `ReplayStore::reserve_for` 绑定本次连接，避免重复票据影响旧会话。明确拒绝重复登录或容量不足时，网关按连接 ID 和到期时间回退预留。后端超时时保留预留，防止结果不明的登录被再次接受。进程异常退出时，未注销的在线记录依靠 TTL 清理。

## 发现 World 并刷新网关

[`WorldSource`](src/discovery.rs) 把可互换 World 的完整名单转换为[网关发现快照](../liltwire-providers/README.zh-CN.md)。每个服务、区域和区服组合保留一个数据源，所有克隆共享本地版本历史。用 `load_checked` 在接受新定义前检查宿主的地址策略。对首份快照调用 `gateway(limits)`，后续更高版本通过 `Gateway::reload_discovery` 安装。

- 初次查询为空返回 `NotFound`。启动后成功读到空集合会暂停新准入，查询出错时应保留最后一次成功接收的路由。World ID 绑定的地址和容量保持不变。数据源最多记住 64 个实例定义，包含已退役实例。
- `run_registration` 为单个 World 注册并续租，每次注册拥有唯一的租约标识。有效期为 1 毫秒至一天，按整毫秒设置。续租间隔至少 1 毫秒且不超过有效期的一半。取消后等待任务退出以完成注销。续租失败时停止服务。注册和服务发现不会迁移正在运行的房间。
- 使用 [Kubernetes](src/kubernetes.rs) 时，已挂载服务账号的进程可使用 `KubernetesClient::in_cluster`，可信本地回环代理可使用 `local_proxy`。给发现进程授予 EndpointSlice 的 list/watch 权限，给观察者授予 Lease 的 get 权限，给协调器授予 Lease 的 get/create/update 权限。监听中断后会重新列举，未完整读取的结果不会替换最近一次成功快照。
- 每个作用域使用独立的 Lease，每个进程使用唯一身份。默认租期 15 秒，每 5 秒续租。协调器按 World ID 排序循环分配 1 至 1,024 个固定分区。空集合会撤回所有分配。失去租约后应立即停止主节点工作，并在持久化写入时再次校验归属代次。

## 选择投递语义

[`MemoryBus`](src/messaging.rs) 为各网关分别维护推送与控制队列。发送前先启动订阅者，投递时再次核对确切的会话 ID。`OnlineDirectoryTargetResolver` 支持单条会话、单个用户、最多 1,024 个用户组成的批次或群组。推送负载上限为 32 KiB。发送成功表示消息已入队。群发失败时部分接收方可能已收到消息。缓存失效通知可丢失，只能作为提示使用。

[`RedisBackend`](src/redis.rs) 支持单机与集群连接。每个命名空间复用一个句柄，所有克隆共享 256 个并发命令额度，单条命令期限为 5 秒。同一原子脚本使用的键需要使用同一个哈希标签。流的阻塞读取使用独立连接。各消费者使用唯一 ID，并监控回收消息和格式错误消息的数量。流裁剪可能丢弃未确认消息。Redis Pub/Sub 缓存失效订阅只支持单机 Redis。宿主应监督 `RedisHealth::run` 并将其就绪状态用于依赖检查。

需要重试的工作使用[发件箱](src/outbox.rs)。写入结果不明确时保留原事件 UUID，每次领取都将获得新的令牌。只有当前有效的领取者可以确认。默认派发器一次处理一件工作，用 30 秒的租期，每隔三分之一租期续租，空闲时等待 200 毫秒，可重试失败后等待 1 秒。第 5 次返回重试时进入死信。取消后停止领取新任务并等待当前处理器结束。

设置 `with_handler_timeout(Duration::from_secs(10))?` 可限制每次异步处理时间。续租不会延长期限。超时按重试策略处理，并累计到 `handler_timeouts()`。默认不限制处理时间，存储调用有独立期限。取消后外部操作可能继续执行，消费端仍需按事件 ID 去重。

内存发件箱默认容纳 1,024 个事件，含死信。重放会重置尝试次数。**接收方需要去重**，因为租约失效后旧工作线程仍可能完成外部操作。回执保留时间应超过重试窗口。使用 [SQL](src/outbox/sql.rs) 时，在迁移阶段执行 `ensure_schema`，连接可写主库，并在业务写入的同一事务中调用 `append_postgres_tx` 或 `append_mysql_tx`。失败时回滚。MySQL 需要支持 `SKIP LOCKED` 的 8 及以上版本与 InnoDB 引擎。定期执行 `prune_receipts` 清理过期回执。

## 测量本机性能

[adapter_perf](examples/adapter_perf.rs) 分别创建 1,000 和 4,000 个用户，观察登录、逐用户查询会话、发件箱写入与领取确认三个阶段的总耗时。每个事件携带 64 字节，计时包含内存分配和 UUID 生成。

```sh
cargo +stable run --locked --release -p liltwire-adapters --example adapter_perf
```

## 验证

在工作区根目录运行。[租约边界测试](tests/lease_boundaries.rs) 使用 Tokio 虚拟时钟。[Kubernetes 测试](tests/kubernetes.rs) 启动本机模拟 HTTP 服务。真实外部存储测试默认跳过，需要显式执行。

```sh
cargo +stable test --locked -p liltwire-adapters --no-default-features
cargo +stable test --locked -p liltwire-adapters --test lease_boundaries
cargo +stable test --locked -p liltwire-adapters --all-features
cargo +stable doc --locked -p liltwire-adapters --all-features --no-deps
```

只使用可丢弃的服务。[SQL 发件箱测试](tests/outbox_sql.rs) 需要空的独占数据库，按需配置 `LILTWIRE_TEST_POSTGRES` 或 `LILTWIRE_TEST_MYSQL`。单机 Redis 使用 `LILTWIRE_TEST_REDIS`，集群使用 `LILTWIRE_TEST_REDIS_CLUSTER`，后者是逗号分隔的种子节点地址列表。仅执行与准备好的环境对应的测试。

```sh
cargo +stable test --locked -p liltwire-adapters --features redis --test online -- --ignored --exact redis_contract
cargo +stable test --locked -p liltwire-adapters --features redis --test redis -- --ignored --exact cluster_readiness_and_reservations
cargo +stable test --locked -p liltwire-app --features redis --test adapters -- --ignored --exact redis_cluster_kicks_and_pushes_across_gateways
cargo +stable test --locked -p liltwire-adapters --features postgres --test outbox_sql -- --ignored --exact postgres
cargo +stable test --locked -p liltwire-adapters --features mysql --test outbox_sql -- --ignored --exact mysql
```
