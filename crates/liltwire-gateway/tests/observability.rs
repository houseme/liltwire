//! Verify the loopback gateway endpoint with a real subscriber and HTTP client.
use liltwire_gateway::admin;
use liltwire_observability::{self as diagnostics, Operation};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[tokio::test]
async fn read_only_scrapes_include_the_same_process_snapshot() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let guard = diagnostics::init(diagnostics::Settings::new("loopback")).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let worker = tokio::spawn(admin::serve(listener, || true, || "custom 1\n".to_owned()));
        diagnostics::observe(Operation::Session, async { Ok::<_, io::Error>(()) }).await?;
        for request in [
            "GET /metrics",
            "GET /observability.pb",
            "POST /observability.pb",
        ] {
            let mut stream = TcpStream::connect(addr).await?;
            stream
                .write_all(format!("{request} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
                .await?;
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).await?;
            let split = bytes.windows(4).position(|s| s == b"\r\n\r\n").unwrap();
            let headers = std::str::from_utf8(&bytes[..split]).unwrap();
            let body = &bytes[split + 4..];
            match request {
                "GET /metrics" => {
                    assert!(headers.starts_with("HTTP/1.1 200"));
                    let text = std::str::from_utf8(body).unwrap();
                    assert!(text.starts_with("custom 1\n"));
                    assert!(text.contains("liltwire_operations_total{operation=\"session\"} 1\n"));
                }
                "GET /observability.pb" => {
                    assert!(headers.starts_with("HTTP/1.1 200"));
                    assert!(headers.contains("application/x-protobuf"));
                    assert_eq!(body, diagnostics::encoded_snapshot().unwrap());
                }
                _ => assert!(headers.starts_with("HTTP/1.1 404")),
            }
        }
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        guard.shutdown().await
    })
    .await?
}
