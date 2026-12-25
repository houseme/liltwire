//! Local read-only HTTP diagnostics for services embedding the gateway.
//! Hosts supply their own readiness policy and Prometheus samples.
use bytes::Bytes;
use http_body_util::Full;
use hyper::{
    Method, Response, StatusCode, header::CONTENT_TYPE, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, io, time::Duration};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

/// A dedicated diagnostics identity with mandatory client verification.
#[derive(Clone)]
pub struct AdminTls(tokio::sync::watch::Sender<tokio_rustls::TlsAcceptor>);

impl AdminTls {
    /// Require a client trust bundle even for the loopback diagnostics socket.
    pub fn new(policy: &crate::tls::ServerTls) -> io::Result<Self> {
        if policy.client_ca.is_none() {
            return Err(crate::invalid("admin TLS requires client_ca"));
        }
        Ok(Self(tokio::sync::watch::Sender::new(
            tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(policy.build()?)),
        )))
    }

    /// Install another verified diagnostics identity for subsequent connections.
    pub fn replace(&self, next: Self) {
        let acceptor = next.0.borrow().clone();
        self.0.send_replace(acceptor);
    }
}

/// Serve local read-only diagnostics. An unready process is still alive.
///
/// GET /healthz always returns 204. GET /readyz returns 204 or 503 based on
/// `ready`. GET /metrics combines the supplied text with runtime metrics.
/// GET /observability.pb requires an initialized observability runtime.
/// Other paths and methods return 404. Both callbacks run on the runtime
/// thread and must finish promptly.
///
/// # Errors
///
/// Rejects a non-loopback listener. Reports listener inspection errors and
/// failed worker tasks. Individual HTTP transport errors stay with the peer.
pub async fn serve(
    listener: TcpListener,
    ready: impl Fn() -> bool + Clone + Send + Sync + 'static,
    metrics: impl Fn() -> String + Clone + Send + Sync + 'static,
) -> io::Result<()> {
    serve_with_policy(listener, None, ready, metrics).await
}

/// Serve the same loopback endpoints as [serve], optionally requiring mTLS.
/// TLS and HTTP share the connection limit and three-second deadline.
pub async fn serve_with_policy(
    listener: TcpListener,
    tls: Option<AdminTls>,
    ready: impl Fn() -> bool + Clone + Send + Sync + 'static,
    metrics: impl Fn() -> String + Clone + Send + Sync + 'static,
) -> io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut scrapes = JoinSet::new();
    loop {
        tokio::select! {
            Some(result) = scrapes.join_next() => { result.map_err(io::Error::other)?; }
            // Stop accepting until a worker completes. This also bounds idle sockets.
            accepted = listener.accept(), if scrapes.len() < 16 => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::warn!(kind=?error.kind(), "diagnostics accept failed");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                };
                let metrics = metrics.clone();
                let ready = ready.clone();
                let tls=tls.as_ref().map(|v|v.0.borrow().clone());
                scrapes.spawn(async move {
                    let service = service_fn(move |request| {
                        let response = if request.method() == Method::GET && request.uri().path() == "/metrics" {
                            let mut body = metrics();
                            liltwire_observability::append_metrics(&mut body);
                            Response::builder()
                                .header(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")
                                .body(Full::new(Bytes::from(body)))
                        } else if request.method() == Method::GET && request.uri().path() == "/observability.pb"
                            && let Some(bytes) = liltwire_observability::encoded_snapshot() {
                            Response::builder()
                                .header(CONTENT_TYPE, "application/x-protobuf")
                                .body(Full::new(Bytes::from(bytes)))
                        } else if request.method() == Method::GET && matches!(request.uri().path(), "/healthz" | "/readyz") {
                            let ok = request.uri().path() == "/healthz" || ready();
                            Response::builder().status(if ok { StatusCode::NO_CONTENT } else { StatusCode::SERVICE_UNAVAILABLE }).body(Full::default())
                        } else {
                            Response::builder().status(StatusCode::NOT_FOUND).body(Full::default())
                        };
                        std::future::ready(Ok::<_, Infallible>(response.expect("static metrics headers")))
                    });
                    let connection = async {
                        let mut http=http1::Builder::new();
                        http.keep_alive(false).max_buf_size(8192);
                        if let Some(tls)=tls {
                            let Ok(secure)=tls.accept(stream).await else{return;};
                            let _=http.serve_connection(TokioIo::new(secure),service).await;
                        } else {
                            let _=http.serve_connection(TokioIo::new(stream),service).await;
                        }
                    };
                    // A slow or malformed scrape must never stop game traffic.
                    let _ = timeout(Duration::from_secs(3), connection).await;
                });
            }
        }
    }
}
