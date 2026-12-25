//! One nonempty binary WebSocket message per application payload, without a length prefix.
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, accept_async_with_config,
    connect_async_tls_with_config,
    tungstenite::{Message, protocol::WebSocketConfig as WireConfig},
};

/// Default application message size, matching a 64 KiB liltwire frame without its prefix.
pub const MAX_PAYLOAD: usize = 65536 - 4;

/// Limits applied to the HTTP upgrade and subsequent WebSocket message exchange.
#[derive(Clone, Copy, Debug)]
pub struct WebSocketConfig {
    /// Maximum binary message length, including all fragments.
    pub max_payload: usize,
    /// Time allowed for a client dial and upgrade, or the upgrade of an accepted stream.
    pub handshake_timeout: Duration,
    /// Applies to a complete send, automatic control response, or local close.
    pub write_timeout: Duration,
    /// Time between inbound application messages. Ping and pong do not reset this deadline.
    pub idle_timeout: Duration,
}

impl Default for WebSocketConfig {
    fn default() -> Self {
        Self {
            max_payload: MAX_PAYLOAD,
            handshake_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(3600),
        }
    }
}

impl WebSocketConfig {
    fn limits(self) -> io::Result<WireConfig> {
        let now = Instant::now();
        if !(1..=isize::MAX as usize).contains(&self.max_payload)
            || [
                self.handshake_timeout,
                self.write_timeout,
                self.idle_timeout,
            ]
            .into_iter()
            .any(|duration| duration.is_zero() || now.checked_add(duration).is_none())
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WebSocket limits",
            ));
        }
        Ok(WireConfig::default()
            .read_buffer_size(8192)
            .write_buffer_size(8192)
            .max_message_size(Some(self.max_payload))
            // Control frames can carry up to 125 bytes, even with a smaller game message cap.
            .max_frame_size(Some(self.max_payload.max(125))))
    }

    /// Dial ws:// or wss://. TLS uses the bundled WebPKI roots and TLS 1.3.
    pub async fn connect(self, url: &str) -> io::Result<WebSocket<MaybeTlsStream<TcpStream>>> {
        let limits = self.limits()?;
        let connector = if url.starts_with("wss://") {
            let roots =
                rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let tls = rustls::ClientConfig::builder_with_provider(
                rustls::crypto::aws_lc_rs::default_provider().into(),
            )
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(io::Error::other)?
            .with_root_certificates(roots)
            .with_no_client_auth();
            Connector::Rustls(tls.into())
        } else {
            Connector::Plain
        };
        let (socket, _) = timeout(
            self.handshake_timeout,
            connect_async_tls_with_config(url, Some(limits), true, Some(connector)),
        )
        .await?
        .map_err(io::Error::other)?;
        Ok(self.wrap(socket))
    }

    /// Open WSS using a private trust bundle and optional client identity.
    /// The URL supplies the dial address and HTTP Host. The trusted
    /// [crate::tls::TlsClient] supplies the expected TLS service name.
    /// Use only trusted URLs. TCP, TLS and HTTP share one handshake deadline.
    #[cfg(feature = "tls")]
    pub async fn connect_tls(
        self,
        url: &str,
        tls: &crate::tls::TlsClient,
        origin: Option<&str>,
    ) -> io::Result<WebSocket<tokio_rustls::client::TlsStream<TcpStream>>> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let limits = self.limits()?;
        let invalid = || io::Error::new(ErrorKind::InvalidInput, "invalid WSS endpoint or origin");
        let mut request = url.into_client_request().map_err(|_| invalid())?;
        if let Some(value) = origin {
            request
                .headers_mut()
                .insert("origin", value.parse().map_err(|_| invalid())?);
        }
        let uri = request.uri();
        let authority = uri.authority().ok_or_else(invalid)?;
        if uri.scheme_str() != Some("wss") || authority.as_str().contains('@') {
            return Err(invalid());
        }
        let host = authority
            .host()
            .trim_start_matches('[')
            .trim_end_matches(']');
        let port = match &authority.as_str()[authority.host().len()..] {
            "" => 443,
            _ => authority
                .port_u16()
                .filter(|port| *port != 0)
                .ok_or_else(invalid)?,
        };
        if host.is_empty() {
            return Err(invalid());
        }
        let deadline = Instant::now() + self.handshake_timeout;
        let stream = timeout_at(deadline, tls.connect_stream((host, port))).await??;
        let (socket, _) = timeout_at(
            deadline,
            tokio_tungstenite::client_async_with_config(request, stream, Some(limits)),
        )
        .await?
        .map_err(io::Error::other)?;
        Ok(self.wrap(socket))
    }

    /// Upgrade an accepted TCP or TLS stream without checking Origin.
    pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
        self,
        stream: S,
    ) -> io::Result<WebSocket<S>> {
        let socket = timeout(
            self.handshake_timeout,
            accept_async_with_config(stream, Some(self.limits()?)),
        )
        .await?
        .map_err(io::Error::other)?;
        Ok(self.wrap(socket))
    }

    /// Allow native clients without Origin and browser requests from one exact Origin.
    /// None rejects all requests carrying Origin.
    pub async fn accept_origin<S: AsyncRead + AsyncWrite + Unpin>(
        self,
        stream: S,
        origin: Option<&str>,
    ) -> io::Result<WebSocket<S>> {
        use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
        let check = |req: &Request, response: Response| {
            let mut origins = req.headers().get_all("origin").iter();
            if let Some(value) = origins.next()
                && (origins.next().is_some() || !origin.is_some_and(|s| value == s))
            {
                let mut denied = ErrorResponse::new(None);
                *denied.status_mut() = tokio_tungstenite::tungstenite::http::StatusCode::FORBIDDEN;
                return Err(denied);
            }
            Ok(response)
        };
        let socket = timeout(
            self.handshake_timeout,
            tokio_tungstenite::accept_hdr_async_with_config(stream, check, Some(self.limits()?)),
        )
        .await?
        .map_err(io::Error::other)?;
        Ok(self.wrap(socket))
    }

    fn wrap<S>(self, socket: WebSocketStream<S>) -> WebSocket<S> {
        WebSocket {
            socket: Some(socket),
            config: self,
            idle: Instant::now() + self.idle_timeout,
        }
    }
}

/// Dial a ws:// or wss:// URL with normal server certificate checks.
pub async fn connect(url: &str) -> io::Result<WebSocket<MaybeTlsStream<TcpStream>>> {
    WebSocketConfig::default().connect(url).await
}

/// Upgrade an accepted TCP or TLS stream without checking Origin.
pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(stream: S) -> io::Result<WebSocket<S>> {
    WebSocketConfig::default().accept(stream).await
}

/// Accept native clients and restrict browser requests to one exact Origin.
pub async fn accept_origin<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    origin: Option<&str>,
) -> io::Result<WebSocket<S>> {
    WebSocketConfig::default()
        .accept_origin(stream, origin)
        .await
}

/// Ordered binary messages over an upgraded stream. Poll receive to service ping and close frames.
pub struct WebSocket<S> {
    socket: Option<WebSocketStream<S>>,
    config: WebSocketConfig,
    idle: Instant,
}

impl<S: AsyncRead + AsyncWrite + Unpin> WebSocket<S> {
    /// A failed or cancelled write drops the stream to prevent retrying a partially written message.
    /// Invalid payloads are rejected before touching the stream.
    pub async fn send(&mut self, body: Bytes) -> io::Result<()> {
        if !(1..=self.config.max_payload).contains(&body.len()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut socket = self.socket.take().ok_or(ErrorKind::BrokenPipe)?;
        timeout(
            self.config.write_timeout,
            socket.send(Message::Binary(body)),
        )
        .await?
        .map_err(io::Error::other)?;
        self.socket = Some(socket);
        Ok(())
    }

    /// Cancellation while waiting for input preserves the original idle deadline.
    /// Keep polling to enforce idle expiry. Receive errors terminate the stream.
    pub async fn recv(&mut self) -> io::Result<Option<Bytes>> {
        let Some(socket) = self.socket.as_mut() else {
            return Ok(None);
        };
        let result = timeout_at(self.idle, async {
            loop {
                if Instant::now() >= self.idle {
                    return Err(ErrorKind::TimedOut.into());
                }
                let Some(message) = socket.next().await else {
                    return Ok(None);
                };
                match message.map_err(io::Error::other)? {
                    Message::Binary(body) if !body.is_empty() => return Ok(Some(body)),
                    Message::Pong(_) => {}
                    msg @ (Message::Ping(_) | Message::Close(_)) => {
                        timeout(self.config.write_timeout, socket.flush())
                            .await?
                            .map_err(io::Error::other)?;
                        if matches!(msg, Message::Close(_)) {
                            return Ok(None);
                        }
                    }
                    _ => return Err(ErrorKind::InvalidData.into()),
                }
                tokio::task::consume_budget().await;
            }
        })
        .await
        .unwrap_or_else(|_| Err(ErrorKind::TimedOut.into()));
        if matches!(result, Ok(Some(_))) {
            self.idle = Instant::now() + self.config.idle_timeout;
        } else {
            self.socket.take();
        }
        result
    }

    /// Send and flush a close frame. An already closed socket requires no further work.
    pub async fn close(mut self) -> io::Result<()> {
        if let Some(mut socket) = self.socket.take() {
            timeout(self.config.write_timeout, socket.close(None))
                .await?
                .map_err(io::Error::other)?;
        }
        Ok(())
    }
}
