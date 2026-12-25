//! TLS 1.3 endpoints for the length-framed TCP transport.

use std::{io, num::NonZeroUsize, sync::Arc, time::Duration};

use rustls::{
    ClientConfig, ConfigBuilder, ProtocolVersion, RootCertStore, ServerConfig, WantsVerifier,
    crypto::aws_lc_rs::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::OwnedSemaphorePermit,
    task::JoinSet,
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream, server};

use crate::tcp::{Role, TcpConfig, TcpSession};

/// A certificate chain and corresponding private key for mutual TLS.
pub struct ClientIdentity {
    /// DER certificates, starting with the client's leaf certificate.
    pub certificate_chain: Vec<CertificateDer<'static>>,
    /// Private key corresponding to the leaf certificate.
    pub private_key: PrivateKeyDer<'static>,
}

/// A client that verifies the server certificate against the supplied roots and service name.
pub struct TlsClient {
    connector: TlsConnector,
    server_name: ServerName<'static>,
    handshake_timeout: Duration,
}

impl TlsClient {
    /// Supply a client identity when the server requires mutual TLS.
    pub fn new(
        roots: RootCertStore,
        server_name: ServerName<'static>,
        handshake_timeout: Duration,
        identity: Option<ClientIdentity>,
    ) -> Result<Self, rustls::Error> {
        let builder = ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(roots);
        let config = match identity {
            Some(identity) => {
                builder.with_client_auth_cert(identity.certificate_chain, identity.private_key)?
            }
            None => builder.with_no_client_auth(),
        };

        Ok(Self {
            connector: TlsConnector::from(Arc::new(config)),
            server_name,
            handshake_timeout,
        })
    }

    /// Open a TCP connection, verify the peer in a bounded TLS handshake, and start framing.
    pub async fn connect(
        &self,
        address: impl ToSocketAddrs,
        config: TcpConfig,
    ) -> io::Result<TcpSession> {
        config.ensure_plain()?;
        let permit = config.connection_permit()?;
        let stream = self.connect_stream(address).await?;
        stream.get_ref().0.set_nodelay(config.nodelay())?;
        TcpSession::start(stream, config, Role::Client, permit)
    }

    /// Open a verified stream for protocols requiring synchronous frame writes.
    /// The caller bounds connection concurrency and the TCP connect deadline.
    pub async fn connect_stream(
        &self,
        address: impl ToSocketAddrs,
    ) -> io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let stream = TcpStream::connect(address).await?;
        timeout(
            self.handshake_timeout,
            self.connector.connect(self.server_name.clone(), stream),
        )
        .await?
    }
}

/// Build a server configuration restricted to TLS 1.3 using the AWS-LC provider.
///
/// Select the client certificate verifier and server identity on the returned builder.
pub fn server_config_builder() -> Result<ConfigBuilder<ServerConfig, WantsVerifier>, rustls::Error>
{
    ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
}

/// A TLS listener that handshakes a limited number of connections concurrently.
///
/// Dropping the listener aborts its pending handshakes. An individual handshake failure is
/// returned by `accept`; subsequent calls can continue accepting connections.
pub struct TlsListener {
    listener: TcpListener,
    config: TcpConfig,
    pending: Handshakes,
}

pub(crate) struct Handshakes {
    acceptor: TlsAcceptor,
    handshakes: JoinSet<io::Result<(server::TlsStream<TcpStream>, OwnedSemaphorePermit)>>,
    max_handshakes: NonZeroUsize,
    handshake_timeout: Duration,
}

impl TlsListener {
    /// Bind a TCP listener and bound both pending TLS handshakes and their individual durations.
    /// Use plain framing over TLS and configure client verification in the server policy.
    pub async fn bind(
        address: impl ToSocketAddrs,
        server_config: Arc<ServerConfig>,
        config: TcpConfig,
        max_handshakes: NonZeroUsize,
        handshake_timeout: Duration,
    ) -> io::Result<Self> {
        Self::from_listener(
            TcpListener::bind(address).await?,
            server_config,
            config,
            max_handshakes,
            handshake_timeout,
        )
    }

    /// Adopt an existing Tokio listener. Each pending handshake consumes a session permit.
    pub fn from_listener(
        listener: TcpListener,
        server_config: Arc<ServerConfig>,
        config: TcpConfig,
        max_handshakes: NonZeroUsize,
        handshake_timeout: Duration,
    ) -> io::Result<Self> {
        config.ensure_plain()?;
        Ok(Self {
            listener,
            config,
            pending: Handshakes::new(server_config, max_handshakes, handshake_timeout)?,
        })
    }

    /// Return the local socket address before or after the first TLS handshake.
    pub fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
    }

    /// Accept a completed handshake. In-flight handshakes survive cancellation of this call.
    pub async fn accept(&mut self) -> io::Result<TcpSession> {
        self.accept_with_addr().await.map(|(session, _)| session)
    }

    /// Return the socket peer that completed this handshake, even when
    /// connections finish in a different order than they were accepted.
    pub async fn accept_with_addr(&mut self) -> io::Result<(TcpSession, std::net::SocketAddr)> {
        self.pending.accept(&self.listener, &self.config).await
    }

    /// Authorize a client certificate before starting the framed session.
    ///
    /// Configure a trusted client verifier on the TLS server. The callback
    /// receives the leaf certificate in DER format and can return a node ID
    /// from a local roster. A missing certificate or an authorization failure
    /// closes this connection without running the application protocol.
    pub async fn accept_authenticated<T>(
        &mut self,
        authorize: impl FnOnce(&[u8]) -> io::Result<T>,
    ) -> io::Result<(TcpSession, std::net::SocketAddr, T)> {
        self.pending
            .accept_with(&self.listener, &self.config, |leaf| {
                authorize(leaf.ok_or(io::ErrorKind::PermissionDenied)?)
            })
            .await
    }
}

impl Handshakes {
    pub(crate) fn new(
        server_config: Arc<ServerConfig>,
        max_handshakes: NonZeroUsize,
        handshake_timeout: Duration,
    ) -> io::Result<Self> {
        if handshake_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(handshake_timeout)
                .is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid TLS handshake timeout",
            ));
        }
        Ok(Self {
            acceptor: TlsAcceptor::from(server_config),
            handshakes: JoinSet::new(),
            max_handshakes,
            handshake_timeout,
        })
    }

    pub(crate) async fn accept(
        &mut self,
        listener: &TcpListener,
        config: &TcpConfig,
    ) -> io::Result<(TcpSession, std::net::SocketAddr)> {
        let (session, addr, ()) = self.accept_with(listener, config, |_| Ok(())).await?;
        Ok((session, addr))
    }

    async fn accept_with<T>(
        &mut self,
        listener: &TcpListener,
        config: &TcpConfig,
        authorize: impl FnOnce(Option<&[u8]>) -> io::Result<T>,
    ) -> io::Result<(TcpSession, std::net::SocketAddr, T)> {
        loop {
            tokio::select! {
                biased;
                Some(result) = self.handshakes.join_next(), if !self.handshakes.is_empty() => {
                    let (stream, permit) = result.map_err(io::Error::other)??;
                    let (tcp, tls) = stream.get_ref();
                    ensure_tls13(tls.protocol_version())?;
                    let peer = tcp.peer_addr()?;
                    let leaf = tls.peer_certificates().and_then(|chain| chain.first());
                    let identity = authorize(leaf.map(AsRef::as_ref))?;
                    let session = TcpSession::start(stream, config.clone(), Role::Server, permit)?;
                    return Ok((session, peer, identity));
                }
                result = listener.accept(), if self.handshakes.len() < self.max_handshakes.get() => {
                    let (stream, _) = result?;
                    let permit = config.connection_permit()?;
                    stream.set_nodelay(config.nodelay())?;
                    let handshake = timeout(self.handshake_timeout, self.acceptor.accept(stream));
                    self.handshakes.spawn(async move { Ok((handshake.await??, permit)) });
                }
            }
        }
    }
}

/// Frame an established TLS 1.3 stream using the authentication policy of its original handshake.
pub fn from_established<S>(stream: TlsStream<S>, config: TcpConfig) -> io::Result<TcpSession>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    config.ensure_plain()?;
    ensure_tls13(stream.get_ref().1.protocol_version())?;
    let role = match &stream {
        TlsStream::Client(_) => Role::Client,
        TlsStream::Server(_) => Role::Server,
    };
    TcpSession::from_io(stream, config, role)
}

fn ensure_tls13(version: Option<ProtocolVersion>) -> io::Result<()> {
    if version != Some(ProtocolVersion::TLSv1_3) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "liltwire TLS requires TLS 1.3",
        ));
    }
    Ok(())
}
