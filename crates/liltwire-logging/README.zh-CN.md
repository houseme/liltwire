# liltwire-logging

[English](README.md) · [工作区](../../README.zh-CN.md) · [源代码](src/lib.rs) · [Apache-2.0](../../LICENSE)

将完整的 `tracing` 事件写入自动轮转的本地文件，生产者无需执行磁盘 I/O。一个后台线程负责文件写入、归档清理和可选的标准输出镜像。队列同时限制待写记录数与字节数。调用方在停机后仍可读取丢弃和错误计数。

服务若还需要 Prometheus、OTLP 或 CPU 性能采样，可使用 [liltwire-observability](../liltwire-observability/README.zh-CN.md) 统一安装订阅器和管理停机。宿主已有自己的订阅器时，可以直接接入本 crate。

## 接入订阅器

在仓库根目录运行 `cargo +stable test --locked -p liltwire-logging`。下面的示例使用 `liltwire-logging`、`tracing`、启用 `fmt` 的 `tracing-subscriber` 和 `tempfile`。[工作区清单](../../Cargo.toml) 已声明这些依赖。每次运行使用独立的临时目录，在同步线程上安装局部订阅器。需要在退出后保留文件时，将 `dir.path()` 替换为可信可写的目录，并使用服务独占的前缀。

```rust
use liltwire_logging::{Settings, start};

fn main() -> std::io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut settings = Settings::new(dir.path(), "arena");
    settings.max_file_bytes = 16 * 1024 * 1024;
    settings.max_files = 12;
    settings.mirror_stdout = true;
    let (writer, guard) = start(settings)?;
    let subscriber = tracing_subscriber::fmt()
        .with_writer(writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tracing::info!(room_count = 3, "simulation ready");
    });
    guard.shutdown()?;
    println!("{:?}", writer.stats());
    Ok(())
}
```

事件会同时出现在标准输出和一个分段文件中。正常退出时，丢弃数、I/O 错误数和排队字节数均应为零。收到首条事件前，目录中可能只有锁文件。直接提交一条完整记录可以调用 `writer.try_write(b"ready\n")`，检查返回的布尔值，并自行提供换行符。

## 配置内存、文件与刷新

| 字段 | 默认值 | 含义 |
| --- | ---: | --- |
| `queue_capacity` | 8,192 | 所有克隆共享的待写记录数上限，允许 1 至 1,048,576 |
| `queue_bytes` | 8 MiB | 等待写入的负载总字节数。工作线程的活动缓冲和格式化中的事件另计 |
| `max_file_bytes` | 64 MiB | 单个分段的上限。单条记录必须同时满足文件和队列的字节限制 |
| `max_files` | 64 | 成功清理后该前缀下的文件数量上限，包含活动分段 |
| `retention_days` | 7 | 按 UTC 自然日保留，包含当天 |
| `flush_interval` | 1 秒 | 定时刷新间隔，持续写入和空闲期间都会检查 |
| `mirror_stdout` | `false` | 在同一后台线程额外写入标准输出。消费缓慢可能导致队列积压 |

各项数值上限和刷新间隔必须为正。前缀最多 128 个 ASCII 字符，可用字母、数字、下划线、连字符和点，首字符不能为点。`start` 创建目录并获取锁，后台线程在收到记录后打开日志文件。启动成功仍需持续观察写入结果。

## 文件轮转与归档

```text
logs/.arena.lock
logs/arena.2026-12-19.0000000000.log
logs/arena.2026-12-19.0000000001.log
logs/arena.2026-12-20.0000000000.log
```

[分段写入器](src/files.rs) 以后台线程处理记录时的 UTC 日期为准。刚好写满分段的记录仍写入当前文件。下一条记录到达时，如果日期变化或剩余空间不足，才创建新分段。进程重启后从当天已有文件的下一个序号继续。新文件以独占方式创建，同一事件不会拆到两个文件中。

轮转时优先清理最早的文件，直到同时满足天数和文件数限制。只有前缀匹配、日期有效且序号为十位数字的规范普通文件才会被清理。请避免让其他资料使用相同命名规则。清理随轮转执行，空闲服务的过期文件可能保留至下一次写入。

## 队列与停机

- `LogWriter` 实现 `MakeWriter`。格式化器可以分多次写入一个事件，临时记录在释放时统一入队。若要将尚未完成的事件计入本次排空，请先结束其格式化。
- `try_write` 返回真表示本地队列已接纳。记录过大、队列已满或写入关闭后继续提交都会增加 `dropped`。结合 `stats().queued_bytes` 和一段时间内的 `dropped` 增量判断压力。持续积压时可降低输出量或检查输出设备。
- `io_errors` 记录输出、轮转、归档清理和刷新失败。后台线程会继续尝试后续记录，停机时返回首次 I/O 错误。该计数与丢弃数需要分别监控。
- 业务运行期间保留 `LogGuard`。先停止业务和遥测导出，再在阻塞线程上调用 `guard.shutdown()`。Tokio 中可以使用 `tokio::task::spawn_blocking(move || guard.shutdown()).await??`。守卫会关闭所有克隆的准入，排空队列、刷新缓冲并等待线程退出。刷新缓冲不能单独保证掉电持久性。
- 同一目录和前缀只能由一个进程持有。运行期间及重启后都可保留锁文件。旧写入者在关闭后无法向新线程提交记录。

重新启动写入者前，请等待 `shutdown()` 完成。工作线程刷新后会显式尝试释放前缀锁，即使最后一次写入失败也会执行。若收到错误，应检查旧日志是否完整。

## 验证

```sh
cargo +stable test --locked -p liltwire-logging
cargo +stable test --locked -p liltwire-logging --test writer
cargo +stable test --locked -p liltwire-observability --test local
```

[写入测试](tests/writer.rs) 覆盖并发生产、跨进程互斥、停机、I/O 错误和事件边界。[轮转测试](src/files.rs) 使用指定日期验证 UTC 跨日、恰好写满、重启编号和无关文件保护。[服务测试](../liltwire-observability/tests/local.rs) 验证关闭远端导出后的标准输出、仅文件和镜像三种模式。
