//! Optional loopback-only Prometheus endpoint. There are no control routes.
use bytes::Bytes;
use http_body_util::Full;
use hyper::{
    Method, Response, StatusCode, header::CONTENT_TYPE, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use liltwire_gateway::Gateway;
use std::{convert::Infallible, io, time::Duration};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

pub async fn serve(listener: TcpListener, gateway: Gateway) -> io::Result<()> {
    let mut scrapes = JoinSet::new();
    loop {
        tokio::select! {
            Some(result) = scrapes.join_next() => { result.map_err(io::Error::other)?; }
            accepted = listener.accept(), if scrapes.len() < 16 => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(error) => {
                        eprintln!("metrics accept: {error}");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                };
                let gateway = gateway.clone();
                scrapes.spawn(async move {
                    let service = service_fn(move |request| {
                        let response = if request.method() == Method::GET && request.uri().path() == "/metrics" {
                            Response::builder()
                                .header(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")
                                .body(Full::new(Bytes::from(gateway.prometheus())))
                        } else {
                            Response::builder().status(StatusCode::NOT_FOUND).body(Full::default())
                        };
                        std::future::ready(Ok::<_, Infallible>(response.expect("static metrics headers")))
                    });
                    let connection = http1::Builder::new()
                        .keep_alive(false)
                        .max_buf_size(8192)
                        .serve_connection(TokioIo::new(stream), service);
                    // A slow or malformed scrape must never stop game traffic.
                    let _ = timeout(Duration::from_secs(3), connection).await;
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    #[tokio::test]
    async fn scrape_is_read_only_and_exposes_the_registry() {
        let config: crate::Settings =
            toml::from_str(include_str!("../../../gateway.toml")).unwrap();
        let gateway = Gateway::new(config.routes).unwrap();
        let expected = gateway.prometheus();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(serve(listener, gateway));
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
