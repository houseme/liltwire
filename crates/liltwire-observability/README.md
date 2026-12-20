# liltwire-observability

[简体中文](README.zh-CN.md) · [Workspace](../../README.md) · [工作区中文首页](../../README.zh-CN.md)

This crate installs the process-wide `tracing` subscriber and owns the workers that write local logs, export OpenTelemetry data and sample CPU profiles. The default build prints INFO and higher events to stdout and counts completed operations locally. No remote service is required.

Run all commands from the workspace root with the repository's stable Rust toolchain.

## Start a service

The [gateway executable](../liltwire-gateway/src/main.rs) and generated `monolith`, `world` and `gateway` entry points call `run` once. The `liltwire-app` crate also exposes the API as `liltwire_app::observability`. To try local file rotation, start the room backend and gateway in separate terminals, in order.

```sh
cargo +stable run --locked -p liltwire-gateway --example room_backend
```

```sh
LILTWIRE_LOG_DIR=target/room-logs LILTWIRE_LOG_MAX_FILE_BYTES=4096 \
  cargo +stable run --locked -p liltwire-gateway -- serve room.toml
```

The gateway mirrors accepted file records to stdout. Run `cargo +stable run --locked -p liltwire-gateway --example room_client` in another terminal to exercise a session. Stop the client and then the gateway with Ctrl+C so the final records can drain. The gateway's `check` command validates configuration without starting the service.

### Embed the initializer

In a workspace binary, inherit `liltwire-observability`, `tracing` and `tokio` from the root manifest. Enable Tokio's `rt` and `macros` features for the example. A host that already installed a global subscriber must own the integration itself. Calling `init` twice returns `AlreadyExists`, including after shutdown.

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

For an environment-driven service, `run("match-worker", work).await` handles the same lifecycle around a future returning `io::Result<()>`. It records service start and stop or failure. On initialization failure, it leaves the work future unpolled. A service error takes precedence over a simultaneous shutdown error.

## Configuration

[`Settings::new`](src/lib.rs) supplies defaults. `Settings::from_env` reads the following variables once. `init` validates the service name, destinations and available features. Choose a stable service name without control characters or credentials. Empty or whitespace-only names are rejected.

| Variable | Default | Effect |
| --- | --- | --- |
| `LILTWIRE_LOG_LEVEL` | `INFO` | Subscriber threshold. Use `OFF`, `ERROR`, `WARN`, `INFO`, `DEBUG` or `TRACE`. A threshold above INFO suppresses the operation spans as well |
| `LILTWIRE_LOG_DIR` | Unset | Use a trusted local directory and the service name as file prefix. Without a directory, output goes directly to stdout |
| `LILTWIRE_LOG_STDOUT` | `true` with a directory | Also print accepted file records to stdout. Set `false` for file only |
| `LILTWIRE_LOG_QUEUE_RECORDS` | 8192 | Pending record cap, from 1 to 1,048,576 |
| `LILTWIRE_LOG_QUEUE_BYTES` | 8,388,608 | Pending byte cap, excluding the active write |
| `LILTWIRE_LOG_MAX_FILE_BYTES` | 67,108,864 | Rotate before the next complete record would exceed the segment size |
| `LILTWIRE_LOG_MAX_FILES` | 64 | Maximum segments retained per prefix, including the active segment |
| `LILTWIRE_LOG_RETENTION_DAYS` | 7 | UTC calendar days retained, including today |
| `LILTWIRE_OTLP_ENDPOINT` | Unset | Collector HTTP(S) base URL. Requires `otlp` |
| `LILTWIRE_PYROSCOPE_URL` | Unset | Pyroscope HTTP(S) base URL. Requires `profiling` on a supported target |
| `LILTWIRE_PYROSCOPE_HZ` | 99 | Numeric sample rate. When profiling, use 1 through 1,000 Hz |

The file-only settings apply when `LILTWIRE_LOG_DIR` is present. Limits must be positive. Prefixes allow 1–128 ASCII letters, digits, underscores, hyphens and periods, with no leading period. Each directory and prefix admits one active writer. Jiff provides UTC timestamps. The writer opens a new segment when the UTC date changes or the next record would exceed the size cap. Rotation also prunes matching archives.

For direct configuration, set `settings.log = Some(logging::Settings::new("target/logs", "world"))` using `liltwire_observability::logging`. This constructor defaults to file-only output. Set `mirror_stdout` explicitly and adjust `flush_interval` in code if the default one second is unsuitable. See [liltwire-logging](../liltwire-logging/README.md) for queue and filesystem behavior.

## Metrics and snapshots

[`observe`](src/lib.rs) preserves the future's result. Before initialization it simply awaits the future. After initialization it times completed calls using a monotonic clock. An error counts as one completion and one failure. A cancelled future contributes neither a count nor elapsed time. Labels are fixed to `session` for connection lifetime and `command` for dispatch including the execution lane wait.

The host owns the HTTP listener. The [gateway admin handler](../liltwire-gateway/src/admin.rs) binds only to loopback. To enable it in the example, add `metrics = "127.0.0.1:7090"` at the top level of [room.toml](../../room.toml), before the first table, and restart the gateway.

| Reader | Result |
| --- | --- |
| `snapshot()` | An optional `RuntimeStats` with service name, log drops, I/O errors and operation totals. Concurrent fields are sampled independently |
| `append_metrics(&mut text)` or `GET /metrics` | Appends Prometheus samples at a line boundary. Leaves the input unchanged before initialization |
| `encoded_snapshot()` or `GET /observability.pb` | Binary `liltwire.observability.v1.RuntimeStats`. Before initialization the API returns `None` and the admin route returns 404 |

The log counters are `liltwire_log_records_dropped_total` and `liltwire_log_io_errors_total`. The per-operation series are `liltwire_operations_total`, `liltwire_failures_total` and `liltwire_operation_duration_microseconds_total`. Compute mean duration from the change in summed microseconds divided by the change in completions for the same label and time window. Skip windows with no completions.

[build.rs](build.rs) compiles [runtime.proto](proto/runtime.proto) via `protox` 0.10.0 and passes the descriptors to `prost-build`. No system `protoc` is needed. Decode the local response with `RuntimeStats::decode(bytes.as_slice())` after importing `prost::Message`. This schema is separate from OTLP.

## Optional exporters

The [feature flags](Cargo.toml) compile support. Providing a destination activates it. A configured destination without the matching compiled capability returns `Unsupported`. Both destinations must be HTTP(S) base URLs with a host and no embedded credentials, query or fragment. Use trusted collectors and exclude secrets, credentials and player payloads from tracing fields.

For existing local collectors, run the following in place of the earlier gateway command. To run one exporter, supply only its feature and URL.

```sh
LILTWIRE_OTLP_ENDPOINT=http://127.0.0.1:4318 \
LILTWIRE_PYROSCOPE_URL=http://127.0.0.1:4040 \
  cargo +stable run --locked -p liltwire-gateway --features otlp,profiling -- serve room.toml
```

- [OTLP](src/otlp.rs) sends HTTP protobuf to `/v1/traces`, `/v1/logs` and `/v1/metrics` under the configured base path, with a three-second request timeout. Service-owned providers batch logs and spans and export metrics periodically. The `liltwire.operation` span marks failed results as ERROR. Events inside the active span carry its identifiers. The metrics are `liltwire.operations`, `liltwire.failures` and the `liltwire.operation.duration` histogram in milliseconds. The export layer filters internal exporter and HTTP transport events to prevent recursion.
- [CPU profiling](src/profiling.rs) uses `pyroscope` 2.2.0 with `backend-pprof-rs` and the process-wide CPU sampling timer. Supported targets are Linux and macOS on x86_64 or aarch64. Avoid competing CPU samplers and measure overhead at the selected frequency. The agent submits `process_cpu` profiles to `/push.v1.PusherService/Push`.

## Shutdown and failure boundaries

Stop accepting work and join producers before awaiting `Guard::shutdown`. A Tokio blocking task stops the profiler, flushes exporters and drains the file queue in that order. All stages are attempted and the first reported error is returned. Dropping the guard provides best-effort cleanup without an observable result. Shutdown leaves the process-wide subscriber and counters installed.

File overload, oversized records and writes after closure can increment the drop counter. File I/O or pruning failures increment the error counter. Buffer flushing does not guarantee power-loss durability. Remote exporters can lose batches when collectors are unavailable. Successful initialization does not establish collector reachability. Callers requiring durable business records should persist them separately.

## Verification

```sh
cargo +stable test --locked -p liltwire-observability --no-default-features
cargo +stable test --locked -p liltwire-observability --all-features
cargo +stable test --locked -p liltwire-gateway --test observability
cargo +stable fmt -p liltwire-observability --check
cargo +stable clippy --locked -p liltwire-observability --all-features --all-targets -- -D warnings
```

[Configuration](tests/config.rs), [lifecycle](tests/lifecycle.rs) and [local logging](tests/local.rs) tests cover invalid inputs, cancellation, duplicate installation, final draining and protobuf round trips. The [OTLP](tests/otlp.rs) and [Pyroscope](tests/profiling.rs) tests decode real uploads on temporary loopback ports. They require local socket access. The CPU test runs only on supported targets. These checks do not exercise production collectors or cross-host delivery.

## Bridge application metrics

Enable `liltwire-app/otlp` and set `LILTWIRE_OTLP_ENDPOINT`. Use the re-export for the matching facade version. The [World example](../liltwire-app/examples/telemetry.rs) binds a counter after startup and reuses it across commands.

```rust
use liltwire_app::observability::metrics;

// Bind once inside observability::run or after init().await.
let ready = metrics::counter!("game.ready", "mode" => "duo");
ready.increment(1);
metrics::gauge!("game.rooms").set(2.0);
metrics::histogram!("game.match_ms").record(1.25);
```

- `LILTWIRE_METRICS_RECORDER` defaults to true. Installation is attempted only for active OTLP. A conflict leaves the host recorder intact and emits a warning. Set false to skip installation. Built-in handles always use the service provider. Avoid caching no-op handles before initialization. Reserve `liltwire.` for built-ins and use bounded label sets. The bridge caches each metric and label combination.
- Unset `LILTWIRE_TRACE_SAMPLE_RATIO` preserves SDK settings. An explicit ratio samples root traces and children follow their parent. Keep INFO enabled to see operation spans. `OTEL_METRIC_EXPORT_INTERVAL` accepts positive milliseconds and defaults to 60000. Prefer `Settings::new` or `Settings::from_env` when migrating to the new `metrics_recorder` and `trace_sample_ratio` fields.
- `liltwire.operations.in_flight` tracks waiting and running work and releases on cancellation. Collection samples file pressure through `liltwire.log.queued_bytes`, `liltwire.log.records_dropped` and `liltwire.log.io_errors`. Command timeouts and panics log on separate per-World counts of 1, 2, 4, 8 and so on to limit repetition.
- Await `Guard::shutdown` after producers finish to flush exporters and drain local writes. Global subscribers and recorders stay installed for the process lifetime.

When using `init`, a host can obtain a native meter from the guard even with recorder installation disabled. Without an OTLP endpoint the method returns None. Use distinct names for native and facade instruments to avoid counting the same operation twice.

```rust
if let Some(meter) = guard.meter("game") {
    let rounds = meter.u64_counter("game.rounds").build();
    rounds.add(1, &[]);
}
```
