#![cfg(feature = "otlp")]

use liltwire_observability::{Operation, Settings, init, metrics, observe};
use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    },
    common::v1::{AnyValue, any_value::Value},
    metrics::v1::{metric::Data, number_data_point},
};
use prost::Message;
use std::{collections::BTreeMap, io, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::timeout,
};

// One HTTP/1.1 connection per signal. Return an empty protobuf success response.
async fn collect(listener: TcpListener, signals: usize) -> io::Result<BTreeMap<String, Vec<u8>>> {
    let mut requests = BTreeMap::new();
    while requests.len() < signals {
        let (socket, _) = listener.accept().await?;
        let mut reader = BufReader::new(socket.take(1 << 20));
        let mut line = String::new();
        reader.read_line(&mut line).await?;
        let path = line
            .strip_prefix("POST ")
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .to_owned();
        let mut length = None;
        let mut protobuf = false;
        loop {
            line.clear();
            reader.read_line(&mut line).await?;
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            } else if name.eq_ignore_ascii_case("content-type") {
                protobuf = value.trim() == "application/x-protobuf";
            }
        }
        assert!(protobuf);
        let length = length.unwrap();
        assert!((1..=1 << 20).contains(&length));
        let mut bytes = vec![0; length];
        reader.read_exact(&mut bytes).await?;
        requests.insert(path, bytes);
        reader.into_inner().into_inner().write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ).await?;
    }
    Ok(requests)
}

fn text(value: Option<&AnyValue>) -> Option<&str> {
    match value?.value.as_ref()? {
        Value::StringValue(text) => Some(text),
        _ => None,
    }
}

#[tokio::test]
async fn shutdown_exports_correlated_logs_spans_and_metrics() -> io::Result<()> {
    // Global recorders and subscribers cannot be reset between tests.
    let mode = std::env::var("LW_OTLP_TEST_MODE").unwrap_or_default();
    if mode == "host" {
        assert!(metrics::set_global_recorder(metrics::NoopRecorder).is_ok());
    }
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut settings = if mode.is_empty() {
        Settings::new("loopback-world")
    } else {
        Settings::from_env("loopback-world")?
    };
    settings.otlp_endpoint = Some(format!("http://{}/ingest", listener.local_addr()?));
    let unsampled = mode == "unsampled";
    let receiver = tokio::spawn(collect(listener, if unsampled { 2 } else { 3 }));
    let guard = init(settings).await?;
    guard
        .meter("game.native")
        .unwrap()
        .u64_counter("game.native.rounds")
        .build()
        .add(3, &[]);
    if mode == "disabled" {
        assert!(metrics::set_global_recorder(metrics::NoopRecorder).is_ok());
    }
    metrics::counter!("game.rounds", "mode" => "ranked").increment(7);
    metrics::gauge!("game.players").set(4.);
    metrics::histogram!("game.tick_ms").record(0.42);
    observe(
        Operation::Session,
        observe(Operation::Command, async {
            tracing::Span::current().record("route.name", "profile.get");
            tracing::info!("handled command");
            tracing::info!(target: "opentelemetry_sdk::test", "internal event");
            Ok::<_, io::Error>(())
        }),
    )
    .await?;
    assert!(
        observe(Operation::Command, async {
            Err::<(), _>(io::Error::other("failed"))
        })
        .await
        .is_err()
    );
    guard.shutdown().await?;
    let data = timeout(Duration::from_secs(5), receiver).await?.unwrap()?;

    if unsampled {
        assert!(!data.contains_key("/ingest/v1/traces"));
        let logs = ExportLogsServiceRequest::decode(&data["/ingest/v1/logs"][..])?;
        assert!(
            logs.resource_logs
                .iter()
                .flat_map(|r| &r.scope_logs)
                .flat_map(|s| &s.log_records)
                .any(|r| text(r.body.as_ref()) == Some("handled command"))
        );
        let payload = ExportMetricsServiceRequest::decode(&data["/ingest/v1/metrics"][..])?;
        assert!(
            payload
                .resource_metrics
                .iter()
                .flat_map(|r| &r.scope_metrics)
                .flat_map(|s| &s.metrics)
                .any(|m| m.name == "game.rounds")
        );
        return Ok(());
    }
    let traces = ExportTraceServiceRequest::decode(&data["/ingest/v1/traces"][..])?;
    let group = &traces.resource_spans[0];
    let resource = group.resource.as_ref().unwrap();
    assert!(resource.attributes.iter().any(|kv| {
        kv.key == "service.name" && text(kv.value.as_ref()) == Some("loopback-world")
    }));
    let spans: Vec<_> = group
        .scope_spans
        .iter()
        .flat_map(|scope| &scope.spans)
        .filter(|span| span.name == "liltwire.operation")
        .collect();
    assert_eq!(spans.len(), 3);
    assert_eq!(
        spans
            .iter()
            .filter(|span| span.attributes.iter().any(|attribute| {
                attribute.key == "operation" && text(attribute.value.as_ref()) == Some("command")
            }))
            .count(),
        2
    );
    let errors = spans.iter().filter(|span| {
        span.status.as_ref().is_some_and(|status| {
            status.code == opentelemetry_proto::tonic::trace::v1::status::StatusCode::Error as i32
        })
    });
    assert_eq!(errors.count(), 1);
    let child = spans
        .iter()
        .find(|s| {
            s.attributes
                .iter()
                .any(|kv| kv.key == "route.name" && text(kv.value.as_ref()) == Some("profile.get"))
        })
        .unwrap();
    assert!(
        group
            .scope_spans
            .iter()
            .flat_map(|s| &s.spans)
            .any(|s| s.name == "liltwire.operation"
                && s.trace_id == child.trace_id
                && s.span_id == child.parent_span_id)
    );
    let logs = ExportLogsServiceRequest::decode(&data["/ingest/v1/logs"][..])?;
    let mut records = logs.resource_logs[0]
        .scope_logs
        .iter()
        .flat_map(|scope| &scope.log_records);
    assert!(
        !records
            .clone()
            .any(|r| text(r.body.as_ref()) == Some("internal event"))
    );
    let event = records
        .find(|r| text(r.body.as_ref()) == Some("handled command"))
        .unwrap();
    assert_eq!(event.severity_text, "INFO");
    assert_eq!(event.trace_id.len(), 16);
    assert!(
        spans
            .iter()
            .any(|s| s.trace_id == event.trace_id && s.span_id == event.span_id)
    );

    let metrics = ExportMetricsServiceRequest::decode(&data["/ingest/v1/metrics"][..])?;
    let metric = |name: &str| {
        metrics.resource_metrics[0]
            .scope_metrics
            .iter()
            .flat_map(|scope| &scope.metrics)
            .find(|metric| metric.name == name)
            .unwrap()
            .data
            .as_ref()
            .unwrap()
    };
    for (name, count) in [("liltwire.operations", 2), ("liltwire.failures", 1)] {
        let Data::Sum(sum) = metric(name) else {
            panic!("expected a counter")
        };
        // The bridge initializes both label sets at zero. OTLP does not
        // guarantee their order in a collection.
        assert_eq!(sum.data_points.len(), 2);
        for (operation, expected) in [
            ("command", count),
            ("session", i64::from(name == "liltwire.operations")),
        ] {
            let point = sum
                .data_points
                .iter()
                .find(|p| {
                    p.attributes.iter().any(|kv| {
                        kv.key == "operation" && text(kv.value.as_ref()) == Some(operation)
                    })
                })
                .unwrap();
            assert_eq!(point.value, Some(number_data_point::Value::AsInt(expected)));
        }
    }
    let Data::Histogram(hist) = metric("liltwire.operation.duration") else {
        panic!("expected duration histogram")
    };
    assert_eq!(hist.data_points.iter().map(|p| p.count).sum::<u64>(), 3);
    assert!(hist.data_points[0].explicit_bounds.contains(&0.01));
    let all = || {
        metrics.resource_metrics[0]
            .scope_metrics
            .iter()
            .flat_map(|s| &s.metrics)
    };
    assert_eq!(
        all()
            .find(|m| m.name == "liltwire.operation.duration")
            .unwrap()
            .unit,
        "ms"
    );
    assert_eq!(all().filter(|m| m.name == "liltwire.operations").count(), 1);
    assert!(matches!(
        metric("liltwire.log.queued_bytes"),
        Data::Gauge(_)
    ));
    let Data::Gauge(active) = metric("liltwire.operations.in_flight") else {
        panic!("expected gauge")
    };
    assert_eq!(active.data_points.len(), 2);
    let Data::Sum(native) = metric("game.native.rounds") else {
        panic!("expected native counter")
    };
    assert_eq!(
        native.data_points[0].value,
        Some(number_data_point::Value::AsInt(3))
    );
    if mode.is_empty() {
        let Data::Sum(sum) = metric("game.rounds") else {
            panic!("expected business counter")
        };
        let point = &sum.data_points[0];
        assert_eq!(point.value, Some(number_data_point::Value::AsInt(7)));
        assert!(
            point
                .attributes
                .iter()
                .any(|kv| kv.key == "mode" && text(kv.value.as_ref()) == Some("ranked"))
        );
        let Data::Gauge(g) = metric("game.players") else {
            panic!("expected business gauge")
        };
        assert_eq!(
            g.data_points[0].value,
            Some(number_data_point::Value::AsDouble(4.))
        );
        let Data::Histogram(h) = metric("game.tick_ms") else {
            panic!("expected business histogram")
        };
        assert_eq!(h.data_points[0].sum, Some(0.42));
    } else {
        assert!(!all().any(|m| matches!(
            m.name.as_str(),
            "game.rounds" | "game.players" | "game.tick_ms"
        )));
    }
    Ok(())
}

#[test]
fn host_recorder_and_explicit_opt_out_preserve_internal_metrics() -> io::Result<()> {
    for mode in ["host", "disabled", "unsampled"] {
        let output = std::process::Command::new(std::env::current_exe()?)
            .env_clear()
            .env("LW_OTLP_TEST_MODE", mode)
            .env(
                "LILTWIRE_METRICS_RECORDER",
                if mode == "disabled" { "false" } else { "true" },
            )
            .env(
                "LILTWIRE_TRACE_SAMPLE_RATIO",
                if mode == "unsampled" { "0" } else { "1" },
            )
            .args([
                "--exact",
                "shutdown_exports_correlated_logs_spans_and_metrics",
            ])
            .output()?;
        assert!(output.status.success(), "{mode}: {output:?}");
    }
    Ok(())
}
