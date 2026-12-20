# liltwire-observability

[English](README.md) · [Workspace](../../README.md) · [工作区中文首页](../../README.zh-CN.md)

这个 crate 安装进程全局的 `tracing` 订阅器，管理本地日志写入、OpenTelemetry 导出和 CPU 性能采样任务。默认构建会将 INFO 及以上级别的事件打印到标准输出，并在本地统计已完成的操作。无需启动远程服务。

以下命令均在工作区根目录使用仓库指定的 stable Rust 工具链运行。

## 启动服务

[网关程序](../liltwire-gateway/src/main.rs)和生成项目的 `monolith`、`world`、`gateway` 入口都调用一次 `run`。`liltwire-app` 也通过 `liltwire_app::observability` 暴露相同接口。要体验本地日志轮转，在两个终端按顺序启动房间后端和网关。

```sh
cargo +stable run --locked -p liltwire-gateway --example room_backend
```

```sh
LILTWIRE_LOG_DIR=target/room-logs LILTWIRE_LOG_MAX_FILE_BYTES=4096 \
  cargo +stable run --locked -p liltwire-gateway -- serve room.toml
```

网关会把已接纳的文件日志同步输出到终端。在另一个终端运行 `cargo +stable run --locked -p liltwire-gateway --example room_client` 建立会话。先停止客户端，再按 Ctrl+C 停止网关，让最后的日志排空。网关的 `check` 命令只校验配置，不启动服务。

### 在自己的程序中初始化

工作区内的二进制程序可从根清单继承 `liltwire-observability`、`tracing` 和 `tokio`。以下示例需要 Tokio 的 `rt` 和 `macros` 特性。若宿主已有全局订阅器，应由宿主自行集成。重复调用 `init` 会返回 `AlreadyExists`，关闭后也一样。

```rust
use liltwire_observability::{Operation, Settings, init, observe};
use std::io;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let settings = Settings::from_env("match-worker")?;
    let guard = init(settings).await?;
    let result = observe(Operation::Command, async {
        tracing::info!("command completed");
        Ok::<(), io::Error>(())
    }).await;
    let shutdown = guard.shutdown().await;
    result.and(shutdown)
}
```

通过环境变量配置时，可将返回 `io::Result<()>` 的服务 future 交给 `run("match-worker", work).await` 管理同样的生命周期。它会记录服务启动、停止或失败。初始化失败时不会执行服务 future。服务和清理同时失败时优先返回服务错误。

## 配置项

[`Settings::new`](src/lib.rs) 提供默认值。`Settings::from_env` 读取一次以下环境变量。`init` 校验服务名、导出地址和可用特性。请选择稳定的服务名，避免控制字符和凭据。空字符串或纯空白字符会被拒绝。

| 环境变量 | 默认值 | 作用 |
| --- | --- | --- |
| `LILTWIRE_LOG_LEVEL` | `INFO` | 订阅器级别，可用 `OFF`、`ERROR`、`WARN`、`INFO`、`DEBUG` 或 `TRACE`。若只接收比 INFO 更严重的事件，操作 span 也会被过滤 |
| `LILTWIRE_LOG_DIR` | 未设置 | 指定可信本地目录，以服务名作为文件前缀。未设置时直接写标准输出 |
| `LILTWIRE_LOG_STDOUT` | 设置目录后为 `true` | 将已接纳的文件日志也写入标准输出。设为 `false` 时只写文件 |
| `LILTWIRE_LOG_QUEUE_RECORDS` | 8192 | 队列记录数上限，范围为 1 至 1,048,576 |
| `LILTWIRE_LOG_QUEUE_BYTES` | 8,388,608 | 排队字节上限，不包含正在写入的记录 |
| `LILTWIRE_LOG_MAX_FILE_BYTES` | 67,108,864 | 若下一条完整记录会超出分段大小，先轮转再写 |
| `LILTWIRE_LOG_MAX_FILES` | 64 | 每个前缀保留的分段总数上限，包含当前文件 |
| `LILTWIRE_LOG_RETENTION_DAYS` | 7 | 按 UTC 自然日保留日志，包含当天 |
| `LILTWIRE_OTLP_ENDPOINT` | 未设置 | 采集器 HTTP(S) 基础地址，需要 `otlp` |
| `LILTWIRE_PYROSCOPE_URL` | 未设置 | Pyroscope 服务 HTTP(S) 基础地址，需要在支持的平台上启用 `profiling` |
| `LILTWIRE_PYROSCOPE_HZ` | 99 | 数字采样频率。启用性能采样时范围为 1 至 1,000 Hz |

设置 `LILTWIRE_LOG_DIR` 后，文件日志相关选项才会生效。各项限额都必须为正数。文件前缀允许 1 至 128 个 ASCII 字母、数字、下划线、连字符或点，首字符不能是点。每个目录和前缀组合只允许一个活跃写入者。Jiff 提供 UTC 时间戳。UTC 日期变化或写入下一条记录会超出文件大小时，写入者会新建分段，并在轮转时清理匹配的历史文件。

直接配置时，可使用 `liltwire_observability::logging` 并设置 `settings.log = Some(logging::Settings::new("target/logs", "world"))`。该构造函数默认只写文件。可在代码中显式设置 `mirror_stdout`，也可调整默认一秒的 `flush_interval`。队列和文件系统行为见 [liltwire-logging](../liltwire-logging/README.zh-CN.md)。

## 指标和快照

[`observe`](src/lib.rs) 保留原 future 的返回结果。初始化前仅等待 future 完成。初始化后使用单调时钟统计已完成的调用。返回错误时完成数和失败数各加一。取消的 future 不计次数和耗时。标签固定为两种，`session` 表示连接生命周期，`command` 表示命令分发，包含等待玩家执行队列的时间。

HTTP 监听由宿主管理。[网关管理接口](../liltwire-gateway/src/admin.rs) 仅绑定回环地址。要在上例中启用，请在 [room.toml](../../room.toml) 首个配置表之前的顶层加入 `metrics = "127.0.0.1:7090"`，再重启网关。

| 读取方式 | 结果 |
| --- | --- |
| `snapshot()` | 可选的 `RuntimeStats`，包括服务名、日志丢弃数、I/O 错误和操作总量。并发更新的字段独立采样 |
| `append_metrics(&mut text)` 或 `GET /metrics` | 从新行开始向已有文本追加 Prometheus 指标。初始化前保持输入不变 |
| `encoded_snapshot()` 或 `GET /observability.pb` | 二进制 `liltwire.observability.v1.RuntimeStats`。初始化前 API 返回 `None`，管理路由返回 404 |

日志计数器为 `liltwire_log_records_dropped_total` 和 `liltwire_log_io_errors_total`。按操作统计的序列为 `liltwire_operations_total`、`liltwire_failures_total` 和 `liltwire_operation_duration_microseconds_total`。计算平均耗时时，在同一标签和时间窗口内用累计微秒数的增量除以完成数的增量。没有完成请求的窗口应跳过。

[build.rs](build.rs) 使用 `protox` 0.10.0 编译 [runtime.proto](proto/runtime.proto)，将描述符交给 `prost-build`。无需系统安装 `protoc`。导入 `prost::Message` 后，可用 `RuntimeStats::decode(bytes.as_slice())` 解码本地响应。本地快照使用独立于 OTLP 的消息结构。

## 可选导出器

[特性开关](Cargo.toml) 控制编译，配置目标地址后才会启动对应导出器。指定了目的地址却没有编译对应能力时，返回 `Unsupported`。两个地址都应使用含主机名的 HTTP(S) 基础地址，不能内嵌凭据、查询参数或片段。只向可信的采集器发送数据，避免在追踪字段中记录密钥、凭据和玩家消息内容。

已启动本地采集服务时，可用下面的命令替换前面的网关启动命令。只需一个导出器时，仅提供对应的特性和地址即可。

```sh
LILTWIRE_OTLP_ENDPOINT=http://127.0.0.1:4318 \
LILTWIRE_PYROSCOPE_URL=http://127.0.0.1:4040 \
  cargo +stable run --locked -p liltwire-gateway --features otlp,profiling -- serve room.toml
```

- [OTLP](src/otlp.rs) 通过 HTTP protobuf 向基础路径下的 `/v1/traces`、`/v1/logs` 和 `/v1/metrics` 发送数据，单次请求超时为三秒。服务持有的 provider 批量导出日志和 span，定期导出指标。失败操作的 `liltwire.operation` span 会标记为 ERROR，活跃 span 中的日志会携带对应标识。指标包括 `liltwire.operations`、`liltwire.failures` 和以毫秒记录的 `liltwire.operation.duration` 直方图。导出层过滤内部导出器和 HTTP 传输事件，避免递归。
- [CPU 采样](src/profiling.rs) 使用 `pyroscope` 2.2.0、`backend-pprof-rs` 和进程级 CPU 采样计时器。支持 Linux 和 macOS 的 x86_64、aarch64 架构。请避免同时启用其他 CPU 采样器，并测量所选采样频率的开销。代理向 `/push.v1.PusherService/Push` 提交 `process_cpu` 数据。

## 关闭顺序与失败边界

先停止接入并等待生产任务退出，再等待 `Guard::shutdown` 完成。Tokio 阻塞任务依次停止性能采样、刷新导出器、排空文件日志队列。所有阶段都会尝试执行，返回最先报告的错误。直接丢弃 guard 只会尽力清理，调用方无法获得清理结果。关闭后全局订阅器和进程计数器仍然存在。

文件队列过载、记录过大和关闭后写入都可能增加丢弃数。文件 I/O 或清理失败会增加错误数。刷新缓冲区不能保证掉电时的数据持久性。采集器不可用时远程导出可能丢失批次，初始化成功也无法证明采集器可达。需要持久保存的业务记录请单独写入可靠存储。

## 验证

```sh
cargo +stable test --locked -p liltwire-observability --no-default-features
cargo +stable test --locked -p liltwire-observability --all-features
cargo +stable test --locked -p liltwire-gateway --test observability
cargo +stable fmt -p liltwire-observability --check
cargo +stable clippy --locked -p liltwire-observability --all-features --all-targets -- -D warnings
```

[配置](tests/config.rs)、[生命周期](tests/lifecycle.rs)和[本地日志](tests/local.rs)测试覆盖无效输入、取消、重复初始化、最终排空和 protobuf 往返。[OTLP](tests/otlp.rs) 和 [Pyroscope](tests/profiling.rs) 测试通过临时回环端口解码真实上传内容，需要本机套接字权限。CPU 测试仅在受支持的平台运行。以上检查不覆盖生产采集器或跨机传输。

## 接入业务指标

启用 `liltwire-app/otlp` 并配置 `LILTWIRE_OTLP_ENDPOINT`。通过 re-export 使用与框架相同版本的宏。在 [World 样例](../liltwire-app/examples/telemetry.rs)中，业务计数器在初始化后绑定、跨请求复用。

```rust
use liltwire_app::observability::metrics;

// Bind once inside observability::run or after init().await.
let ready = metrics::counter!("game.ready", "mode" => "duo");
ready.increment(1);
metrics::gauge!("game.rooms").set(2.0);
metrics::histogram!("game.match_ms").record(1.25);
```

- `LILTWIRE_METRICS_RECORDER` 默认为 true。仅在 OTLP 启动后尝试安装全局 recorder。安装冲突时保留宿主 recorder 并记录警告。显式关闭后跳过安装。内置指标始终绑定服务自己的 provider。不要在初始化之前缓存宏返回的空句柄。保留 `liltwire.` 给框架，业务名称使用独立前缀，标签值应来自有限集合。桥接器会缓存每组键和标签。
- `LILTWIRE_TRACE_SAMPLE_RATIO` 未设置时保留 SDK 配置。显式比例只影响根追踪采样，子 span 跟随父级。默认 INFO 可观察操作 span。使用 `OTEL_METRIC_EXPORT_INTERVAL` 设置正整数毫秒间隔，默认 60000。程序配置使用 `Settings::new` 或 `Settings::from_env`，新增字段为 `metrics_recorder` 和 `trace_sample_ratio`。
- `liltwire.operations.in_flight` 统计正在等待和执行的操作，取消会释放计数。`liltwire.log.queued_bytes`、`liltwire.log.records_dropped`、`liltwire.log.io_errors` 在采集时读取文件队列状态。命令超时和 panic 分别按每个 World 累计次数 1、2、4、8 等记录，以控制重复日志量。
- `Guard::shutdown` 在业务任务结束后刷新导出器并排空文件队列。全局 subscriber 和 recorder 为进程级资源，关闭后不可重新安装。

使用 `init` 的宿主可从 guard 获取原生 Meter，即使关闭了全局 recorder 安装也能使用。未配置 OTLP 地址时该方法返回 None。原生指标与宏指标应使用不同名称，避免对同一个操作重复计数。

```rust
if let Some(meter) = guard.meter("game") {
    let rounds = meter.u64_counter("game.rounds").build();
    rounds.add(1, &[]);
}
```
