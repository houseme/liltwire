//! Service-owned OTLP/HTTP exporters. SDK workers perform network I/O.
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, MeterProvider},
    trace::TracerProvider,
};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, MetricExporter, Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::{
    Resource, logs::SdkLoggerProvider, metrics::SdkMeterProvider, trace::SdkTracerProvider,
};
use std::{io, time::Duration};
use tracing_subscriber::{Layer, filter::filter_fn, registry::LookupSpan};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) struct Exporters {
    traces: SdkTracerProvider,
    logs: SdkLoggerProvider,
    metrics: SdkMeterProvider,
}

impl Exporters {
    /// Construct every client before starting the providers. All three signals
    /// share one service name and preserve the collector's optional base path.
    pub(super) fn new(service: &str, endpoint: &str) -> io::Result<Self> {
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
        Ok(Self {
            traces: SdkTracerProvider::builder()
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

    /// Bind once at startup so the operation path only updates existing instruments.
    pub(super) fn instruments(&self) -> Instruments {
        let meter = self.metrics.meter("liltwire");
        Instruments {
            operations: meter.u64_counter("liltwire.operations").build(),
            failures: meter.u64_counter("liltwire.failures").build(),
            duration: meter
                .f64_histogram("liltwire.operation.duration")
                .with_unit("ms")
                .build(),
        }
    }

    pub(super) fn shutdown(&self) -> io::Result<()> {
        // Attempt every drain even if an earlier signal failed.
        let traces = self.traces.shutdown();
        let metrics = self.metrics.shutdown();
        let logs = self.logs.shutdown();
        traces.and(metrics).and(logs).map_err(io::Error::other)
    }
}

pub(super) struct Instruments {
    operations: Counter<u64>,
    failures: Counter<u64>,
    duration: Histogram<f64>,
}

impl Instruments {
    pub(super) fn record(&self, operation: &'static str, elapsed: Duration, failed: bool) {
        let labels = [KeyValue::new("operation", operation)];
        self.operations.add(1, &labels);
        if failed {
            self.failures.add(1, &labels);
        }
        self.duration
            .record(elapsed.as_secs_f64() * 1000.0, &labels);
    }
}
