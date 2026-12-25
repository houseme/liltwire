//! QUIC with one reliable control stream and admission-gated DATAGRAM messages.

use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use quinn::{
    Connecting, Connection, SendDatagramError, TransportConfig, VarInt,
    crypto::rustls::{HandshakeData, QuicClientConfig, QuicServerConfig},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    task::JoinHandle,
    time::{Instant, sleep_until, timeout},
};

use crate::frame::{FrameReader, FrameWriter};

/// Application protocol negotiated and verified by both QUIC endpoints.
pub const ALPN: &[u8] = b"liltwire/1";

/// Endpoint quotas and per-connection deadlines for the reliable stream and datagrams.
#[derive(Clone, Copy, Debug)]
pub struct QuicConfig {
    /// Upper bound on total connections, including pending handshakes.
    pub max_connections: usize,
    /// Concurrent handshakes within the connection limit.
    pub max_handshakes: usize,
    /// Maximum time to negotiate the transport before application admission begins.
    pub handshake_timeout: Duration,
    /// Time after handshake to admit datagrams or select a stream-only session.
    pub admission_timeout: Duration,
    /// Maximum on-wire control frame size, including the four-byte prefix.
    pub max_control_frame_size: usize,
    /// Deadline for each partial control frame or complete control write and flush.
    pub control_frame_timeout: Duration,
    /// Per-datagram payload cap. The path and peer can impose smaller send limits.
    pub max_datagram_size: usize,
    /// Independent byte ceiling for each of Quinn's datagram buffers.
    pub datagram_buffer_bytes: usize,
}

impl Default for QuicConfig {
    fn default() -> Self {
        Self {
            max_connections: 1_024,
            max_handshakes: 64,
            handshake_timeout: Duration::from_secs(10),
            admission_timeout: Duration::from_secs(15),
            max_control_frame_size: 16 * 1_024,
            control_frame_timeout: Duration::from_secs(10),
            max_datagram_size: 1_200,
            datagram_buffer_bytes: 64 * 1_024,
        }
    }
}

impl QuicConfig {
    fn validate(self) -> io::Result<()> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&self.max_connections)
            || !(1..=self.max_connections).contains(&self.max_handshakes)
        {
            return Err(invalid_config("invalid QUIC connection limits"));
        }

        let now = Instant::now();
        for duration in [
            self.handshake_timeout,
            self.admission_timeout,
            self.control_frame_timeout,
        ] {
            if duration.is_zero() || now.checked_add(duration).is_none() {
                return Err(invalid_config("invalid QUIC timeout"));
            }
        }

        if !(5..=(isize::MAX as usize).min(u32::MAX as usize))
            .contains(&self.max_control_frame_size)
        {
            return Err(invalid_config("invalid QUIC control frame size"));
        }

        // The datagram buffers charge metadata in addition to the payload.
        if !(1..=65_507).contains(&self.max_datagram_size)
            || self.datagram_buffer_bytes < self.max_datagram_size + 256
            || self.datagram_buffer_bytes > isize::MAX as usize
        {
            return Err(invalid_config("invalid QUIC datagram limits"));
        }
        Ok(())
    }

    fn transport(self, server: bool) -> Arc<TransportConfig> {
        let mut transport = TransportConfig::default();
        let control_window = VarInt::from_u32(self.max_control_frame_size as u32);
        transport
            .max_concurrent_uni_streams(VarInt::from_u32(0))
            .max_concurrent_bidi_streams(VarInt::from_u32(u32::from(server)))
            .stream_receive_window(control_window)
            .receive_window(control_window)
            .datagram_receive_buffer_size(Some(self.datagram_buffer_bytes))
            .datagram_send_buffer_size(self.datagram_buffer_bytes);
        Arc::new(transport)
    }
}

/// An independent QUIC endpoint. All constructors run on the host's Tokio runtime.
pub struct QuicEndpoint {
    endpoint: quinn::Endpoint,
    server: bool,
    config: QuicConfig,
    connections: Arc<Semaphore>,
    handshakes: Arc<Semaphore>,
}

impl QuicEndpoint {
    /// Binds a server using the host's TLS certificates and client verification policy.
    ///
    /// # Errors
    ///
    /// Rejects invalid transport limits and incompatible TLS settings. Propagates UDP socket
    /// binding errors.
    pub fn bind(
        addr: SocketAddr,
        tls: rustls::ServerConfig,
        config: QuicConfig,
    ) -> io::Result<Self> {
        config.validate()?;
        let server = Self::server_config(tls, config)?;
        Ok(Self::new(
            quinn::Endpoint::server(server, addr)?,
            config,
            true,
        ))
    }

    /// Replace the identity and verifier for new server handshakes. Established
    /// connections, the bound socket and admission quotas remain in place.
    ///
    /// # Errors
    ///
    /// A client endpoint or incompatible TLS configuration returns `InvalidInput`. Build and
    /// validate the replacement before publishing it. Existing connections must be drained
    /// separately to retire their credentials.
    pub fn reload_tls(&self, tls: rustls::ServerConfig) -> io::Result<()> {
        if !self.server {
            return Err(invalid_config("cannot reload a client endpoint"));
        }
        let server = Self::server_config(tls, self.config)?;
        self.endpoint.set_server_config(Some(server));
        Ok(())
    }

    fn server_config(
        mut tls: rustls::ServerConfig,
        config: QuicConfig,
    ) -> io::Result<quinn::ServerConfig> {
        tls.alpn_protocols = vec![ALPN.to_vec()];
        tls.max_early_data_size = 0;
        let crypto = QuicServerConfig::try_from(tls)
            .map_err(|err| io::Error::new(ErrorKind::InvalidInput, err))?;
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(crypto));
        server
            .transport_config(config.transport(true))
            .max_incoming(config.max_handshakes);
        Ok(server)
    }

    /// Bind the local UDP address for outbound connections. Supply TLS policy at connect time.
    ///
    /// # Errors
    ///
    /// Returns an error if the limits are invalid or the local UDP socket cannot be bound.
    pub fn client(addr: SocketAddr, config: QuicConfig) -> io::Result<Self> {
        config.validate()?;
        Ok(Self::new(quinn::Endpoint::client(addr)?, config, false))
    }

    fn new(endpoint: quinn::Endpoint, config: QuicConfig, server: bool) -> Self {
        Self {
            endpoint,
            server,
            config,
            connections: Arc::new(Semaphore::new(config.max_connections)),
            handshakes: Arc::new(Semaphore::new(config.max_handshakes)),
        }
    }

    /// Return the local UDP socket address shared by this endpoint's connections.
    ///
    /// # Errors
    ///
    /// Propagates socket inspection errors.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.endpoint.local_addr()
    }

    /// Completes a TLS handshake and validates the named server before exposing any stream.
    ///
    /// # Errors
    ///
    /// Fails on invalid TLS configuration, exhausted admission capacity, timeout, certificate
    /// rejection or transport failure.
    pub async fn connect(
        &self,
        addr: SocketAddr,
        server_name: &str,
        mut tls: rustls::ClientConfig,
    ) -> io::Result<QuicConnection> {
        tls.alpn_protocols = vec![ALPN.to_vec()];
        tls.enable_early_data = false;
        let crypto = QuicClientConfig::try_from(tls)
            .map_err(|err| io::Error::new(ErrorKind::InvalidInput, err))?;
        let mut client = quinn::ClientConfig::new(Arc::new(crypto));
        client.transport_config(self.config.transport(false));

        let (_handshake, connection) = self.reserve()?;
        let connecting = self
            .endpoint
            .connect_with(client, addr, server_name)
            .map_err(|err| io::Error::new(ErrorKind::InvalidInput, err))?;
        self.complete_handshake(connecting, false, connection).await
    }

    /// Accepts one connection. Poll concurrent calls to service multiple handshakes.
    /// Incoming connections above the configured quotas are refused.
    ///
    /// # Errors
    ///
    /// Returns an error if the endpoint closes or the selected handshake fails. An individual
    /// connection error does not close the listener.
    pub async fn accept(&self) -> io::Result<QuicConnection> {
        let incoming = self
            .endpoint
            .accept()
            .await
            .ok_or_else(|| io::Error::new(ErrorKind::BrokenPipe, "QUIC endpoint is closed"))?;
        let (_handshake, connection) = match self.reserve() {
            Ok(permits) => permits,
            Err(err) => {
                incoming.refuse();
                return Err(err);
            }
        };
        self.complete_handshake(incoming.accept()?, true, connection)
            .await
    }

    /// Close the endpoint and all connections associated with it.
    pub fn close(&self) {
        self.endpoint.close(VarInt::from_u32(0), b"endpoint closed");
    }

    fn reserve(&self) -> io::Result<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        let handshake = Arc::clone(&self.handshakes)
            .try_acquire_owned()
            .map_err(|err| io::Error::new(ErrorKind::WouldBlock, err))?;
        let connection = Arc::clone(&self.connections)
            .try_acquire_owned()
            .map_err(|err| io::Error::new(ErrorKind::WouldBlock, err))?;
        Ok((handshake, connection))
    }

    async fn complete_handshake(
        &self,
        connecting: Connecting,
        server: bool,
        connection: OwnedSemaphorePermit,
    ) -> io::Result<QuicConnection> {
        let conn = timeout(self.config.handshake_timeout, connecting)
            .await
            .map_err(|_| io::Error::new(ErrorKind::TimedOut, "QUIC handshake timed out"))??;
        let alpn_matches = conn
            .handshake_data()
            .and_then(|data| data.downcast::<HandshakeData>().ok())
            .is_some_and(|data| data.protocol.as_deref() == Some(ALPN));
        if !alpn_matches {
            conn.close(VarInt::from_u32(1), b"invalid ALPN");
            return Err(io::Error::new(ErrorKind::InvalidData, "invalid QUIC ALPN"));
        }
        Ok(QuicConnection::new(conn, self.config, server, connection))
    }
}

enum DatagramAdmission {
    Pending {
        request: Option<oneshot::Sender<()>>,
        discard: JoinHandle<io::Result<()>>,
    },
    Admitted,
    #[cfg(feature = "tcp")]
    StreamOnly,
    Failed,
}

/// A QUIC connection after TLS handshake, awaiting application admission.
pub struct QuicConnection {
    conn: Connection,
    config: QuicConfig,
    server: bool,
    control_opened: bool,
    admission: DatagramAdmission,
    _connection: OwnedSemaphorePermit,
}

impl QuicConnection {
    fn new(
        conn: Connection,
        config: QuicConfig,
        server: bool,
        connection: OwnedSemaphorePermit,
    ) -> Self {
        let (request, admitted) = oneshot::channel();
        let deadline = Instant::now() + config.admission_timeout;
        // Quinn charges each buffered datagram for its Bytes metadata, even when empty.
        let receive_queue_slots = config.datagram_buffer_bytes / size_of::<Bytes>();
        let discard = tokio::spawn(discard_until_admitted(
            conn.clone(),
            admitted,
            deadline,
            receive_queue_slots,
        ));
        Self {
            conn,
            config,
            server,
            control_opened: false,
            admission: DatagramAdmission::Pending {
                request: Some(request),
                discard,
            },
            _connection: connection,
        }
    }

    /// Return the peer's current network address, which may change during connection migration.
    pub fn remote_addr(&self) -> SocketAddr {
        self.conn.remote_address()
    }

    /// Use the only stream for a reliable framed session without datagram admission.
    /// Keep this connection alive while using the session. TcpConfig sets frame limits.
    /// A full session quota rejects the request before consuming the only stream.
    /// Stream setup is bounded by both the session handshake and QUIC admission deadlines.
    ///
    /// # Errors
    ///
    /// Rejects incompatible framing or exhausted quotas. An already consumed stream returns
    /// `AlreadyExists`. Stream acquisition can time out or fail with the transport.
    #[cfg(feature = "tcp")]
    pub async fn session(&mut self, config: crate::TcpConfig) -> io::Result<crate::TcpSession> {
        config.ensure_plain()?;
        let permit = config.connection_permit()?;
        let (send, recv) = timeout(config.handshake_timeout(), self.take_stream()).await??;
        if let DatagramAdmission::Pending { discard, .. } = &self.admission {
            discard.abort();
        }
        self.admission = DatagramAdmission::StreamOnly;
        let role = if self.server {
            crate::Role::Server
        } else {
            crate::Role::Client
        };
        crate::TcpSession::start(tokio::io::join(recv, send), config, role, permit)
    }

    async fn take_stream(&mut self) -> io::Result<(quinn::SendStream, quinn::RecvStream)> {
        if self.control_opened {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "the QUIC control stream was taken",
            ));
        }

        let (send, recv) = if self.server {
            self.conn.accept_bi().await?
        } else {
            self.conn.open_bi().await?
        };
        self.control_opened = true;
        // Prevent additional client streams even after the control stream finishes.
        self.conn.set_max_concurrent_bi_streams(VarInt::from_u32(0));
        Ok((send, recv))
    }

    /// Takes the sole control stream. The client opens it and must send the first message.
    ///
    /// # Errors
    ///
    /// Returns `AlreadyExists` if the stream was taken. Propagates failures opening or
    /// accepting the stream.
    pub async fn control_stream(&mut self) -> io::Result<QuicControl> {
        let (send, recv) = self.take_stream().await?;
        let max = self.config.max_control_frame_size;
        let deadline = self.config.control_frame_timeout;
        Ok(QuicControl {
            reader: FrameReader::new(recv, max, deadline)?,
            writer: FrameWriter::new(send, max, deadline)?,
        })
    }

    /// Enables datagrams after the host authenticates this connection on its control stream.
    ///
    /// A peer without DATAGRAM support returns `Unsupported` and keeps its reliable stream.
    /// The host must include the admitted generation in application messages and validate
    /// it on receive. Datagrams already buffered at admission are discarded, while packets
    /// in flight can arrive later.
    ///
    /// # Errors
    ///
    /// Requires the control stream first. Stream-only sessions return `Unsupported`. A closed
    /// connection or failed admission prevents datagram use.
    pub async fn enable_datagrams(&mut self) -> io::Result<()> {
        if !self.control_opened {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "QUIC control stream required",
            ));
        }

        let state = match &mut self.admission {
            DatagramAdmission::Pending { request, discard } => {
                if let Some(err) = self.conn.close_reason() {
                    return Err(err.into());
                }
                if let Some(request) = request.take() {
                    let _ = request.send(());
                }
                discard
                    .await
                    .map_err(io::Error::other)
                    .and_then(|result| result)
            }
            DatagramAdmission::Admitted => return self.max_datagram_size().map(|_| ()),
            #[cfg(feature = "tcp")]
            DatagramAdmission::StreamOnly => return Err(ErrorKind::Unsupported.into()),
            DatagramAdmission::Failed => {
                return Err(io::Error::new(
                    ErrorKind::ConnectionAborted,
                    "QUIC admission failed",
                ));
            }
        };
        self.admission = if state.is_ok() {
            DatagramAdmission::Admitted
        } else {
            DatagramAdmission::Failed
        };
        state?;
        self.max_datagram_size().map(|_| ())
    }

    /// Returns the smaller of the configured ceiling and the current path and peer limits.
    ///
    /// # Errors
    ///
    /// Requires an admitted, live connection and peer support for datagrams.
    pub fn max_datagram_size(&self) -> io::Result<usize> {
        self.require_admission()?;
        self.conn
            .max_datagram_size()
            .map(|max| max.min(self.config.max_datagram_size))
            .ok_or_else(|| io::Error::new(ErrorKind::Unsupported, "QUIC peer lacks DATAGRAM"))
    }

    /// Queues one unreliable DATAGRAM. When full, Quinn can discard older unsent datagrams.
    ///
    /// # Errors
    ///
    /// Rejects a payload above the current limit, disabled datagrams and connections that are
    /// closed or awaiting admission.
    pub fn send_datagram(&self, bytes: Bytes) -> io::Result<()> {
        if bytes.len() > self.max_datagram_size()? {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "QUIC datagram exceeds payload ceiling",
            ));
        }
        self.conn.send_datagram(bytes).map_err(|err| match err {
            SendDatagramError::ConnectionLost(err) => err.into(),
            SendDatagramError::TooLarge => io::Error::new(ErrorKind::InvalidInput, err),
            SendDatagramError::UnsupportedByPeer | SendDatagramError::Disabled => {
                io::Error::new(ErrorKind::Unsupported, err)
            }
        })
    }

    /// Wait for an admitted datagram, silently discarding packets above the configured cap.
    /// The application must still validate the generation and tolerate loss and reordering.
    ///
    /// # Errors
    ///
    /// Requires admission. Propagates connection termination while waiting.
    pub async fn recv_datagram(&self) -> io::Result<Bytes> {
        self.max_datagram_size()?;
        loop {
            let bytes = self.conn.read_datagram().await?;
            if bytes.len() <= self.config.max_datagram_size {
                return Ok(bytes);
            }
            tokio::task::consume_budget().await;
        }
    }

    /// Close this connection and its streams without shutting down other endpoint users.
    pub fn close(&self) {
        self.conn.close(VarInt::from_u32(0), b"connection closed");
    }

    fn require_admission(&self) -> io::Result<()> {
        if let Some(err) = self.conn.close_reason() {
            return Err(err.into());
        }
        if !matches!(self.admission, DatagramAdmission::Admitted) {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "QUIC datagrams require admission",
            ));
        }
        Ok(())
    }
}

impl Drop for QuicConnection {
    fn drop(&mut self) {
        self.close();
        if let DatagramAdmission::Pending { discard, .. } = &self.admission {
            discard.abort();
        }
    }
}

async fn discard_until_admitted(
    conn: Connection,
    mut admitted: oneshot::Receiver<()>,
    deadline: Instant,
    receive_queue_slots: usize,
) -> io::Result<()> {
    let deadline = sleep_until(deadline);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            biased;
            () = &mut deadline => {
                conn.close(VarInt::from_u32(1), b"admission timed out");
                return Err(io::Error::new(ErrorKind::TimedOut, "QUIC admission timed out"));
            }
            request = &mut admitted => {
                request.map_err(io::Error::other)?;
                break;
            }
            packet = conn.read_datagram() => {
                packet?;
                tokio::task::consume_budget().await;
            }
        }
    }

    // The queue is FIFO and drops its oldest packet when full. Clearing one queue's
    // capacity removes every buffered packet even if the peer continues to send.
    for _ in 0..receive_queue_slots {
        tokio::select! {
            biased;
            packet = conn.read_datagram() => { packet?; }
            () = std::future::ready(()) => break,
        }
        tokio::task::consume_budget().await;
    }
    Ok(())
}

/// A framed reliable stream used for authentication and application control messages.
pub struct QuicControl {
    reader: FrameReader<quinn::RecvStream>,
    writer: FrameWriter<quinn::SendStream>,
}

impl QuicControl {
    /// Write and flush one nonempty control message under the configured frame deadline.
    ///
    /// # Errors
    ///
    /// Fails for invalid lengths, expired deadlines or stream write errors. A partial write
    /// cannot be safely replayed on the same stream.
    pub async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.writer.send(bytes).await
    }

    /// Read one reliable message. Only a clean stream end between frames returns `None`.
    ///
    /// # Errors
    ///
    /// Returns an error on malformed framing, truncated input, timeout or transport failure.
    pub async fn recv(&mut self) -> io::Result<Option<Bytes>> {
        self.reader.recv().await
    }
}

fn invalid_config(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}
