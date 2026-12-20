//! Service-owned OTLP/HTTP exporters. SDK workers perform network I/O.
use super::{Operation, RUNTIME};
use metrics_opentelemetry::{OpenTelemetryMetrics, OpenTelemetryRecorder};
use opentelemetry::{KeyValue, metrics::MeterProvider, trace::TracerProvider};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, MetricExporter, Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::{
    Resource, logs::SdkLoggerProvider, metrics::SdkMeterProvider, trace::SdkTracerProvider,
};
use std::{io, sync::atomic::Ordering::Relaxed, time::Duration};
use tracing_subscriber::{Layer, filter::filter_fn, registry::LookupSpan};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) struct Exporters {
    traces: SdkTracerProvider,
    logs: SdkLoggerProvider,
    metrics: SdkMeterProvider,
}

impl Exporters {
    pub(super) fn meter(&self, scope: &'static str) -> opentelemetry::metrics::Meter {
        self.metrics.meter(scope)
    }

    /// Construct every client before starting the providers. All three signals
    /// share one service name and preserve the collector's optional base path.
    pub(super) fn new(service: &str, endpoint: &str, ratio: Option<f64>) -> io::Result<Self> {
        let resource = Resource::builder_empty()
            .with_service_name(service.to_owned())
            .build();
        let traces = SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(format!("{endpoint}/v1/traces"))
            .with_timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(io::Error::other)?;
        let logs = LogExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(format!("{endpoint}/v1/logs"))
            .with_timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(io::Error::other)?;
        let metrics = MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(format!("{endpoint}/v1/metrics"))
            .with_timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(io::Error::other)?;
        let mut builder = SdkTracerProvider::builder();
        if let Some(ratio) = ratio {
            use opentelemetry_sdk::trace::Sampler;
            builder = builder.with_sampler(Sampler::ParentBased(Box::new(
                Sampler::TraceIdRatioBased(ratio),
            )));
        }
        Ok(Self {
            traces: builder
                .with_resource(resource.clone())
                .with_batch_exporter(traces)
                .build(),
            logs: SdkLoggerProvider::builder()
                .with_resource(resource.clone())
                .with_batch_exporter(logs)
                .build(),
            metrics: SdkMeterProvider::builder()
                .with_resource(resource)
                .with_periodic_exporter(metrics)
                .build(),
        })
    }

    pub(super) fn layers<S>(&self) -> impl Layer<S> + Send + Sync + use<S>
    where
        S: tracing::Subscriber + for<'a> LookupSpan<'a> + Send + Sync + 'static,
    {
        // The HTTP client's own workers can emit tracing events outside the
        // SDK's suppression scope. Filter only the export path.
        tracing_opentelemetry::layer::<S>()
            .with_tracer(self.traces.tracer("liltwire"))
            .with_location(false)
            .with_threads(false)
            .and_then(OpenTelemetryTracingBridge::new(&self.logs))
            .with_filter(filter_fn(|metadata| {
                !matches!(
                    metadata.target().split("::").next(),
                    Some(
                        "opentelemetry"
                            | "opentelemetry_sdk"
                            | "opentelemetry_otlp"
                            | "opentelemetry_http"
                            | "tracing_opentelemetry"
                            | "reqwest"
                            | "hyper"
                            | "hyper_util"
                            | "hyper_rustls"
                            | "h2"
                            | "tower"
                            | "tower_http"
                            | "rustls"
                    )
                )
            }))
    }

    pub(super) fn shutdown(&self) -> io::Result<()> {
        // Attempt every drain even if an earlier signal failed.
        let traces = self.traces.shutdown();
        let metrics = self.metrics.shutdown();
        let logs = self.logs.shutdown();
        traces.and(metrics).and(logs).map_err(io::Error::other)
    }
    /// Only the executable may claim the global recorder. A host recorder
    /// must not redirect our own counters away from the service provider.
    pub(super) fn instruments(&self, install: bool) -> [Instruments; 2] {
        let meter = self.meter("liltwire");
        // Sample gauges on the SDK collection thread. The writer must never
        // log from these callbacks or report its own queue recursively.
        meter
            .u64_observable_gauge("liltwire.operations.in_flight")
            .with_callback(|observer| {
                if let Some(state) = RUNTIME.get() {
                    for op in [Operation::Session, Operation::Command] {
                        observer.observe(
                            state.operations[op as usize].in_flight.load(Relaxed),
                            &[KeyValue::new("operation", op.name())],
                        );
                    }
                }
            })
            .build();
        meter
            .u64_observable_gauge("liltwire.log.queued_bytes")
            .with_unit("By")
            .with_callback(|o| o.observe(log_stats().queued_bytes as u64, &[]))
            .build();
        meter
            .u64_observable_counter("liltwire.log.records_dropped")
            .with_callback(|o| o.observe(log_stats().dropped, &[]))
            .build();
        meter
            .u64_observable_counter("liltwire.log.io_errors")
            .with_callback(|o| o.observe(log_stats().io_errors, &[]))
            .build();

        let mut recorder = OpenTelemetryRecorder::new(OpenTelemetryMetrics::new(meter));
        recorder.set_histogram_bounds_mut(
            std::iter::once("liltwire.operation.duration"),
            &[
                0.01, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10., 25., 50., 100., 250., 500., 1000.,
                2500., 5000., 30000., 60000.,
            ],
        );
        let handles = metrics::with_local_recorder(&recorder, || {
            metrics::describe_histogram!(
                "liltwire.operation.duration",
                metrics::Unit::Milliseconds,
                "Wall time of completed operations"
            );
            [Operation::Session, Operation::Command].map(|op| {
                let label = op.name();
                Instruments {
                    operations: metrics::counter!("liltwire.operations","operation"=>label),
                    failures: metrics::counter!("liltwire.failures","operation"=>label),
                    duration: metrics::histogram!("liltwire.operation.duration","operation"=>label),
                }
            })
        });
        if install && metrics::set_global_recorder(recorder).is_err() {
            tracing::warn!(
                "metrics recorder already installed, application metrics remain with the host"
            );
        }
        handles
    }
}

fn log_stats() -> super::logging::LogStats {
    RUNTIME
        .get()
        .and_then(|r| r.log.as_ref())
        .map(super::logging::LogWriter::stats)
        .unwrap_or_default()
}

// Resolve names and labels once during startup, never in the dispatch loop.
pub(super) struct Instruments {
    operations: metrics::Counter,
    failures: metrics::Counter,
    duration: metrics::Histogram,
}
impl Instruments {
    pub(super) fn record(&self, elapsed: Duration, failed: bool) {
        self.operations.increment(1);
        if failed {
            self.failures.increment(1);
        }
        self.duration.record(elapsed.as_secs_f64() * 1000.);
    }
}
