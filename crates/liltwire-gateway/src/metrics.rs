//! Connect the development runner's admission state to local HTTP diagnostics.
//! Backend reachability is independent of this process-level readiness check.

use liltwire_gateway::{Gateway, admin};
use std::io;
use tokio::net::TcpListener;

/// Keep serving liveness and metrics while the gateway drains existing sessions.
pub async fn serve(
    listener: TcpListener,
    gateway: Gateway,
    tls: Option<admin::AdminTls>,
) -> io::Result<()> {
    let monitor = gateway.clone();
    admin::serve_with_policy(
        listener,
        tls,
        move || !monitor.stats().admissions_closed,
        move || gateway.prometheus(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    #[tokio::test]
    async fn closing_admissions_changes_readiness_but_keeps_liveness() -> io::Result<()> {
        let config: crate::Settings = toml::from_str(include_str!("../../../room.toml")).unwrap();
        let gateway = Gateway::new(config.routes)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(serve(listener, gateway.clone(), None));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for (path, code) in [("/readyz", 204), ("/readyz", 503), ("/healthz", 204)] {
                let mut stream = TcpStream::connect(addr).await?;
                stream
                    .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
                    .await?;
                let mut reply = String::new();
                stream.read_to_string(&mut reply).await?;
                assert!(reply.starts_with(&format!("HTTP/1.1 {code}")), "{reply}");
                if path == "/readyz" && code == 204 {
                    gateway.close_admissions();
                }
            }
            io::Result::Ok(())
        })
        .await??;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        Ok(())
    }

    #[tokio::test]
    async fn scrape_is_read_only_and_exposes_the_registry() {
        let config: crate::Settings =
            toml::from_str(include_str!("../../../gateway.toml")).unwrap();
        let gateway = Gateway::new(config.routes).unwrap();
        let expected = gateway.prometheus();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(serve(listener, gateway, None));
        for (path, code) in [
            ("GET /metrics", 200),
            ("POST /metrics", 404),
            ("GET /drain", 404),
        ] {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(format!("{path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
                .await
                .unwrap();
            let mut data = String::new();
            stream.read_to_string(&mut data).await.unwrap();
            assert!(data.starts_with(&format!("HTTP/1.1 {code}")));
            if code == 200 {
                assert_eq!(data.split_once("\r\n\r\n").unwrap().1, expected);
            }
        }
        task.abort();
    }
}
