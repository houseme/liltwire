//! Process-level diagnostics. Install once at the executable boundary.
//! Local tracing works without any exporter or optional Cargo feature.
//!
//! Use [run] for environment-driven startup, or pair [init] with
//! [Guard::shutdown] when the host owns the service lifecycle. [observe] wraps
//! an operation without changing its result. [snapshot], [encoded_snapshot]
//! and [append_metrics] let the host expose diagnostics on its own listener.
#[cfg(feature = "otlp")]
mod otlp;
#[cfg(all(
    feature = "profiling",
    any(target_os = "linux", target_os = "macos"),
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod profiling;

pub use liltwire_logging as logging;
/// The metrics facade used by the OTLP recorder. Register handles after initialization.
#[cfg(feature = "otlp")]
pub use metrics;
use prost::Message;
use std::{
    env,
    fmt::Write,
    io,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};
#[cfg(feature = "otlp")]
use tracing::Instrument;
use tracing_subscriber::{filter::LevelFilter, prelude::*};

include!(concat!(env!("OUT_DIR"), "/liltwire.observability.v1.rs"));

/// With no file writer, events go to stdout. Remote destinations are opt-in.
#[derive(Clone)]
pub struct Settings {
    /// Stable process name used by exporters and as the default file prefix.
    pub service: String,
    /// Optional local writer. Without one, the subscriber writes directly to stdout.
    pub log: Option<logging::Settings>,
    /// Filter applied to the subscriber, including spans sent to OTLP.
    pub level: LevelFilter,
    /// HTTP(S) collector base URL. The exporter appends the path for each signal.
    pub otlp_endpoint: Option<String>,
    /// Install the metrics 0.25 recorder when OTLP is active. Disable if the
    /// host owns the facade. Built-in instruments always use our provider.
    pub metrics_recorder: bool,
    /// Optional root trace sample ratio in 0..=1. Child spans inherit the
    /// parent decision. None preserves the SDK's sampler configuration.
    pub trace_sample_ratio: Option<f64>,
    /// HTTP(S) Pyroscope server base URL. Leave unset to avoid installing a CPU sampler.
    pub pyroscope_url: Option<String>,
    /// Requested profiling frequency in hertz, from 1 to 1,000 when enabled.
    pub sample_rate: u32,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl Settings {
    /// Use INFO on stdout with both network exporters disabled.
    pub fn new(service: impl Into<String>) -> Self {
        Self {
            service: service.into(),
            log: None,
            level: LevelFilter::INFO,
            otlp_endpoint: None,
            metrics_recorder: true,
            trace_sample_ratio: None,
            pyroscope_url: None,
            sample_rate: 99,
        }
    }

    /// Parse the environment once, using [Settings::new] for unspecified fields.
    ///
    /// File limits and stdout mirroring apply only when `LILTWIRE_LOG_DIR` is set.
    /// A configured directory enables mirroring by default. The underlying
    /// [logging::Settings::new] constructor defaults to file output only.
    ///
    /// # Errors
    ///
    /// Returns [io::ErrorKind::InvalidInput] for malformed values. [init]
    /// validates endpoint URLs, platform support and writer limits.
    pub fn from_env(service: &str) -> io::Result<Self> {
        fn value(name: &str) -> io::Result<Option<String>> {
            match env::var(name) {
                Ok(v) => Ok(Some(v)),
                Err(env::VarError::NotPresent) => Ok(None),
                Err(_) => Err(invalid("expected UTF-8 observability setting")),
            }
        }
        fn setting<T: std::str::FromStr>(name: &'static str, default: T) -> io::Result<T> {
            value(name)?.map_or(Ok(default), |v| {
                v.parse().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, format!("invalid {name}"))
                })
            })
        }
        let mut settings = Self::new(service);
        settings.otlp_endpoint = value("LILTWIRE_OTLP_ENDPOINT")?;
        settings.metrics_recorder = setting("LILTWIRE_METRICS_RECORDER", true)?;
        settings.trace_sample_ratio = value("LILTWIRE_TRACE_SAMPLE_RATIO")?
            .map(|s| {
                s.parse()
                    .map_err(|_| invalid("invalid LILTWIRE_TRACE_SAMPLE_RATIO"))
            })
            .transpose()?;
        settings.pyroscope_url = value("LILTWIRE_PYROSCOPE_URL")?;
        settings.sample_rate = setting("LILTWIRE_PYROSCOPE_HZ", settings.sample_rate)?;
        settings.level = setting("LILTWIRE_LOG_LEVEL", settings.level)?;
        if let Some(dir) = env::var_os("LILTWIRE_LOG_DIR") {
            let mut log = logging::Settings::new(dir, service);
            log.mirror_stdout = setting("LILTWIRE_LOG_STDOUT", true)?;
            log.queue_capacity = setting("LILTWIRE_LOG_QUEUE_RECORDS", log.queue_capacity)?;
            log.queue_bytes = setting("LILTWIRE_LOG_QUEUE_BYTES", log.queue_bytes)?;
            log.max_file_bytes = setting("LILTWIRE_LOG_MAX_FILE_BYTES", log.max_file_bytes)?;
            log.max_files = setting("LILTWIRE_LOG_MAX_FILES", log.max_files)?;
            log.retention_days = setting("LILTWIRE_LOG_RETENTION_DAYS", log.retention_days)?;
            settings.log = Some(log);
        }
        Ok(settings)
    }
}

fn endpoint(value: &str) -> io::Result<String> {
    // Keep any base path, but never echo a rejected URL in diagnostics.
    let url = url::Url::parse(value).map_err(|_| invalid("invalid telemetry URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid(
            "expected an HTTP(S) base URL without credentials, query or fragment",
        ));
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

/// Fixed labels keep cardinality independent of player and room counts.
#[derive(Clone, Copy, Debug)]
pub enum Operation {
    /// Lifetime of an admitted connection handled by the gateway or the game service.
    Session,
    /// One application dispatch, including time spent waiting for the player's execution lane.
    Command,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Command => "command",
        }
    }
}

#[derive(Default)]
struct Counters {
    in_flight: AtomicU64,
    completed: AtomicU64,
    failed: AtomicU64,
    elapsed: AtomicU64,
}
struct Runtime {
    service: String,
    log: Option<logging::LogWriter>,
    operations: [Counters; 2],
    #[cfg(feature = "otlp")]
    instruments: Option<[otlp::Instruments; 2]>,
}

// The global subscriber and counters share a process lifetime. Only the guard
// owns the workers, so it can drain them while the subscriber still exists.
static RUNTIME: OnceLock<Runtime> = OnceLock::new();

// Cancellation and unwinding release the gauge without inventing a result.
struct Active<'a>(&'a AtomicU64);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

/// Time one completed operation. Errors and payloads are never recorded as labels.
/// A cancelled future has no result, so it contributes neither a duration nor a count.
/// Before [init], this simply awaits the supplied future. With OTLP enabled,
/// error results also set the operation span's status to ERROR.
pub async fn observe<T, E>(
    operation: Operation,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let Some(state) = RUNTIME.get() else {
        return future.await;
    };
    let start = Instant::now();
    let counters = &state.operations[operation as usize];
    counters.in_flight.fetch_add(1, Relaxed);
    let _active = Active(&counters.in_flight);
    #[cfg(feature = "otlp")]
    let result = if state.instruments.is_some() {
        let span = tracing::info_span!(
            "liltwire.operation",
            operation = operation.name(),
            route.name = tracing::field::Empty,
            dispatch.wait_us = tracing::field::Empty,
            error.type = tracing::field::Empty,
            otel.status_code = tracing::field::Empty
        );
        let mut work = std::pin::pin!(future.instrument(span));
        let result = work.as_mut().await;
        if result.is_err() {
            work.span().record("otel.status_code", "ERROR");
        }
        result
    } else {
        future.await
    };
    #[cfg(not(feature = "otlp"))]
    let result = future.await;
    let elapsed = start.elapsed();
    counters.completed.fetch_add(1, Relaxed);
    if result.is_err() {
        counters.failed.fetch_add(1, Relaxed);
    }
    counters
        .elapsed
        .fetch_add(elapsed.as_micros() as u64, Relaxed);
    #[cfg(feature = "otlp")]
    if let Some(meter) = &state.instruments {
        meter[operation as usize].record(elapsed, result.is_err());
    }
    result
}

/// Sample process-local counters. Returns None before initialization.
///
/// Reads are independent. A completion can race a scrape, so use these
/// cumulative samples for trends rather than transactional accounting.
pub fn snapshot() -> Option<RuntimeStats> {
    let state = RUNTIME.get()?;
    let log = state
        .log
        .as_ref()
        .map(logging::LogWriter::stats)
        .unwrap_or_default();
    let operations = [Operation::Session, Operation::Command].map(|op| {
        let c = &state.operations[op as usize];
        OperationStats {
            name: op.name().to_owned(),
            completed: c.completed.load(Relaxed),
            failed: c.failed.load(Relaxed),
            elapsed_micros: c.elapsed.load(Relaxed),
            in_flight: c.in_flight.load(Relaxed),
        }
    });
    Some(RuntimeStats {
        service: state.service.clone(),
        log_records_dropped: log.dropped,
        log_io_errors: log.io_errors,
        log_queued_bytes: log.queued_bytes as u64,
        operations: operations.into(),
    })
}

/// Encode [snapshot] as the `RuntimeStats` protobuf defined in `proto/runtime.proto`.
/// Returns None before initialization.
pub fn encoded_snapshot() -> Option<Vec<u8>> {
    snapshot().map(|s| s.encode_to_vec())
}

/// Append Prometheus samples to a buffer ending at a line boundary.
/// Leaves the buffer unchanged before initialization.
pub fn append_metrics(text: &mut String) {
    // Avoid cloning the service, labels and protobuf vectors for every scrape.
    let Some(state) = RUNTIME.get() else { return };
    let log = state
        .log
        .as_ref()
        .map(logging::LogWriter::stats)
        .unwrap_or_default();
    writeln!(text, "liltwire_log_records_dropped_total {}", log.dropped).expect("string write");
    writeln!(text, "liltwire_log_io_errors_total {}", log.io_errors).expect("string write");
    writeln!(text, "liltwire_log_queued_bytes {}", log.queued_bytes).expect("string write");
    for op in [Operation::Session, Operation::Command] {
        let c = &state.operations[op as usize];
        for (name, n) in [
            ("operations_total", &c.completed),
            ("failures_total", &c.failed),
            ("operation_duration_microseconds_total", &c.elapsed),
            ("operations_in_flight", &c.in_flight),
        ] {
            writeln!(
                text,
                "liltwire_{name}{{operation=\"{}\"}} {}",
                op.name(),
                n.load(Relaxed)
            )
            .expect("string write");
        }
    }
}

/// Keep alive until service tasks finish. Prefer explicit [Guard::shutdown].
#[must_use]
pub struct Guard(Option<Workers>);

struct Workers {
    #[cfg(all(
        feature = "profiling",
        any(target_os = "linux", target_os = "macos"),
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    profiler: Option<profiling::Profiler>,
    #[cfg(feature = "otlp")]
    exporters: Option<otlp::Exporters>,
    log: Option<logging::LogGuard>,
}

impl Workers {
    fn finish(&mut self) -> io::Result<()> {
        // Evaluate every shutdown in order. Result::and keeps the first failure
        // while still giving the local writer a chance to flush all records.
        let mut result = Ok(());
        #[cfg(all(
            feature = "profiling",
            any(target_os = "linux", target_os = "macos"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        if let Some(profiler) = self.profiler.take() {
            result = result.and(profiler.shutdown());
        }
        #[cfg(feature = "otlp")]
        if let Some(exporters) = self.exporters.take() {
            result = result.and(exporters.shutdown());
        }
        if let Some(log) = self.log.take() {
            result = result.and(log.shutdown());
        }
        result
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

impl Guard {
    /// Create native OpenTelemetry instruments on the same provider as the
    /// metrics facade without replacing the host's global meter provider.
    /// Returns None without an active endpoint. Use a stable scope per component.
    #[cfg(feature = "otlp")]
    pub fn meter(&self, scope: &'static str) -> Option<opentelemetry::metrics::Meter> {
        Some(self.0.as_ref()?.exporters.as_ref()?.meter(scope))
    }

    /// Stop profiling and flush exporters before sealing and draining the file queue.
    /// Await this after joining producers. The global subscriber stays installed.
    ///
    /// # Errors
    ///
    /// Returns the first reported shutdown failure or a blocking task error.
    ///
    /// # Panics
    ///
    /// Requires a running Tokio runtime to join the workers.
    pub async fn shutdown(mut self) -> io::Result<()> {
        let Some(mut workers) = self.0.take() else {
            return Ok(());
        };
        tokio::task::spawn_blocking(move || workers.finish())
            .await
            .map_err(io::Error::other)?
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        // A cancelled service future must never join threads on its Tokio worker.
        if let Some(workers) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn_blocking(move || drop(workers));
        }
    }
}

/// Install the process-wide subscriber once and return its worker guard.
///
/// # Errors
///
/// Invalid settings, unsupported targets or features, and failed worker or
/// exporter startup fail initialization. An existing global subscriber or a
/// previous successful call returns [io::ErrorKind::AlreadyExists].
///
/// # Panics
///
/// Requires a running Tokio runtime for blocking initialization work.
pub async fn init(settings: Settings) -> io::Result<Guard> {
    tokio::task::spawn_blocking(move || install(settings))
        .await
        .map_err(io::Error::other)?
}

fn install(settings: Settings) -> io::Result<Guard> {
    // Serialize the whole startup sequence. Two concurrent callers must never
    // both install a CPU sampler before one loses subscriber registration.
    static INSTALL: Mutex<()> = Mutex::new(());
    let _install = INSTALL
        .lock()
        .map_err(|_| io::Error::other("initialization failed"))?;
    if RUNTIME.get().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "observability already initialized",
        ));
    }
    if settings.service.trim().is_empty() || settings.service.chars().any(char::is_control) {
        return Err(invalid("invalid service name"));
    }
    if settings
        .trace_sample_ratio
        .is_some_and(|ratio| !(0.0..=1.0).contains(&ratio))
    {
        return Err(invalid(
            "LILTWIRE_TRACE_SAMPLE_RATIO must be between 0 and 1",
        ));
    }
    let otlp = settings
        .otlp_endpoint
        .as_deref()
        .map(endpoint)
        .transpose()?;
    let profile = settings
        .pyroscope_url
        .as_deref()
        .map(endpoint)
        .transpose()?;
    if otlp.is_some() && !cfg!(feature = "otlp") {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "enable the otlp feature",
        ));
    }
    if profile.is_some()
        && !cfg!(all(
            feature = "profiling",
            any(target_os = "linux", target_os = "macos"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "profiling requires the profiling feature on a supported target",
        ));
    }
    let (writer, log) = settings.log.map(logging::start).transpose()?.unzip();
    // Construct fallible resources before committing to the global subscriber.
    // Workers::drop also handles a conflict with a subscriber owned by the host.
    let workers = Workers {
        log,
        #[cfg(feature = "otlp")]
        exporters: otlp
            .as_deref()
            .map(|url| otlp::Exporters::new(&settings.service, url, settings.trace_sample_ratio))
            .transpose()?,
        #[cfg(all(
            feature = "profiling",
            any(target_os = "linux", target_os = "macos"),
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        profiler: profile
            .as_deref()
            .map(|url| profiling::Profiler::start(&settings.service, url, settings.sample_rate))
            .transpose()?,
    };
    let subscriber = tracing_subscriber::registry()
        .with(settings.level)
        .with(writer.clone().map(|w| {
            tracing_subscriber::fmt::layer()
                .with_timer(UtcClock)
                .with_writer(w)
        }))
        .with(writer.is_none().then(|| {
            tracing_subscriber::fmt::layer()
                .with_timer(UtcClock)
                .with_writer(io::stdout)
        }));
    #[cfg(feature = "otlp")]
    let subscriber = subscriber.with(workers.exporters.as_ref().map(otlp::Exporters::layers));
    tracing::subscriber::set_global_default(subscriber).map_err(|_| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "process already has a tracing subscriber",
        )
    })?;
    RUNTIME
        .set(Runtime {
            service: settings.service,
            log: writer,
            operations: Default::default(),
            #[cfg(feature = "otlp")]
            instruments: workers
                .exporters
                .as_ref()
                .map(|e| e.instruments(settings.metrics_recorder)),
        })
        .map_err(|_| io::Error::other("observability already initialized"))?;
    Ok(Guard(Some(workers)))
}

/// Execute a service with environment-based diagnostics and ordered shutdown.
///
/// # Errors
///
/// The work future is never polled if configuration or installation fails.
/// A service error takes precedence over a simultaneous shutdown error.
///
/// # Panics
///
/// Like [init], this requires a running Tokio runtime.
pub async fn run(service: &str, work: impl Future<Output = io::Result<()>>) -> io::Result<()> {
    let guard = init(Settings::from_env(service)?).await?;
    tracing::info!(service, "service starting");
    let outcome = work.await;
    match &outcome {
        Ok(()) => tracing::info!(service, "service stopped"),
        Err(e) => tracing::error!(service,kind=?e.kind(),"service failed"),
    }
    let shutdown = guard.shutdown().await;
    outcome.and(shutdown)
}

struct UtcClock;
impl tracing_subscriber::fmt::time::FormatTime for UtcClock {
    fn format_time(
        &self,
        writer: &mut tracing_subscriber::fmt::format::Writer<'_>,
    ) -> std::fmt::Result {
        write!(writer, "{}", jiff::Timestamp::now())
    }
}
