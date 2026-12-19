#![cfg(feature = "otlp")]

use liltwire_observability::{Operation, Settings, init, observe};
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
async fn collect(listener: TcpListener) -> io::Result<BTreeMap<String, Vec<u8>>> {
    let mut requests = BTreeMap::new();
    while requests.len() < 3 {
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
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut settings = Settings::new("loopback-world");
    settings.otlp_endpoint = Some(format!("http://{}/ingest", listener.local_addr()?));
    let receiver = tokio::spawn(collect(listener));
    let guard = init(settings).await?;
    observe(Operation::Command, async {
        tracing::info!("handled command");
        tracing::info!(target: "opentelemetry_sdk::test", "internal event");
        Ok::<_, io::Error>(())
    })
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
    assert_eq!(spans.len(), 2);
    assert!(
        spans
            .iter()
            .all(|span| span.attributes.iter().any(|attribute| {
                attribute.key == "operation" && text(attribute.value.as_ref()) == Some("command")
            }))
    );
    let errors = spans.iter().filter(|span| {
        span.status.as_ref().is_some_and(|status| {
            status.code == opentelemetry_proto::tonic::trace::v1::status::StatusCode::Error as i32
        })
    });
    assert_eq!(errors.count(), 1);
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
        assert_eq!(
            sum.data_points[0].value,
            Some(number_data_point::Value::AsInt(count))
        );
    }
    let Data::Histogram(hist) = metric("liltwire.operation.duration") else {
        panic!("expected duration histogram")
    };
    assert_eq!(hist.data_points[0].count, 2);
    Ok(())
}
