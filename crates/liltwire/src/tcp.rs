//! Ordered and bounded TCP sessions over sockets or established streams.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener as SocketListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::frame::{FrameReader, FrameWriter, checked_total};
#[cfg(feature = "legacy-rc4")]
use crate::legacy::{Legacy, Seal};

const MIN_FRAME: usize = 5;
#[cfg(feature = "legacy-rc4")]
const LEGACY_MAX_OUT: usize = 152_399;
#[cfg(feature = "legacy-rc4")]
const LEGACY_SERVER_MAX_IN: usize = 152_400;

/// Direction of the session's wire protocol.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    /// Initiating side. Legacy clients append a serial byte before transmission.
    Client,
    /// Accepting side. Legacy servers consume the inbound serial before delivery.
    Server,
}

/// Queue admission strategy for a single frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Policy {
    /// Close the connection if the frame cannot be admitted.
    Required,
    /// Return WouldBlock on pressure and keep the connection open.
    Try,
    /// Skip on shared byte pressure and close on per-connection pressure.
    Broadcast,
}

/// Local admission outcome. Queued frames may still fail during transport.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admission {
    /// The local FIFO accepted the frame and reserved byte credit until the write completes.
    Queued,
    /// Shared byte pressure prevented a broadcast. No frame was enqueued.
    Skipped,
}

/// Bounds for one group of TCP sessions created from clones of a configuration.
#[derive(Clone, Debug)]
pub struct TcpLimits {
    /// Total wire size including the four-byte prefix and any legacy serial.
    pub max_frame: usize,
    /// Simultaneous connections sharing this configuration's quotas.
    pub connections: usize,
    /// Number of frames waiting behind the write currently in progress on one session.
    pub write_slots: usize,
    /// Wire bytes reserved by queued and in-progress writes on one session.
    pub write_bytes_per_connection: usize,
    /// Read credits shared across sessions and retained by delivered frame slices.
    pub shared_read_bytes: usize,
    /// Combined wire-byte budget for all queued and in-progress writes in the group.
    pub shared_write_bytes: usize,
    /// Time allowed to finish an inbound frame after observing its first byte.
    pub partial_frame_timeout: Duration,
    /// Time allowed for the writer task to write and flush one frame once dequeued.
    pub write_timeout: Duration,
    /// Deadline for legacy key exchange or framed QUIC and WebTransport stream setup.
    pub handshake_timeout: Duration,
    /// Maximum interval between complete inbound messages. Outbound traffic does not reset it.
    pub idle_timeout: Duration,
}

impl Default for TcpLimits {
    fn default() -> Self {
        Self {
            max_frame: 65_536,
            connections: 5_000,
            write_slots: 64,
            write_bytes_per_connection: 256 * 1024,
            shared_read_bytes: 64 * 1024 * 1024,
            shared_write_bytes: 64 * 1024 * 1024,
            partial_frame_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(5),
            handshake_timeout: Duration::from_secs(15),
            idle_timeout: Duration::from_secs(3_600),
        }
    }
}

struct Quotas {
    connections: Arc<Semaphore>,
    read: Arc<Semaphore>,
    write: Arc<Semaphore>,
}

impl Quotas {
    fn new(limits: &TcpLimits) -> Self {
        Self {
            connections: Arc::new(Semaphore::new(limits.connections)),
            read: Arc::new(Semaphore::new(limits.shared_read_bytes)),
            write: Arc::new(Semaphore::new(limits.shared_write_bytes)),
        }
    }
}

/// Session configuration. Cloning shares the connection and byte quotas.
#[derive(Clone)]
pub struct TcpConfig {
    limits: TcpLimits,
    quotas: Arc<Quotas>,
    nodelay: bool,
    half_close: bool,
    #[cfg(feature = "legacy-rc4")]
    initial_key: Option<Arc<zeroize::Zeroizing<[u8; 8]>>>,
}

impl TcpConfig {
    /// Configure an endpoint for the legacy wire protocol.
    #[cfg(feature = "legacy-rc4")]
    pub fn new(key: [u8; 8]) -> Self {
        let limits = TcpLimits {
            max_frame: LEGACY_SERVER_MAX_IN,
            ..TcpLimits::default()
        };
        Self {
            quotas: Arc::new(Quotas::new(&limits)),
            limits,
            nodelay: true,
            half_close: false,
            initial_key: Some(Arc::new(zeroize::Zeroizing::new(key))),
        }
    }

    /// Use length framing on an explicitly trusted or already protected stream.
    pub fn plain() -> Self {
        let limits = TcpLimits::default();
        Self {
            quotas: Arc::new(Quotas::new(&limits)),
            limits,
            nodelay: true,
            half_close: false,
            #[cfg(feature = "legacy-rc4")]
            initial_key: None,
        }
    }

    /// Apply new limits and start a separate group of shared quotas.
    pub fn with_limits(mut self, limits: TcpLimits) -> io::Result<Self> {
        let read_limit = self.read_ceiling(Role::Server).min(limits.max_frame);
        let write_limit = self.write_ceiling().min(limits.max_frame);
        let now = Instant::now();
        if !(MIN_FRAME..=max_quota()).contains(&limits.max_frame)
            || [limits.connections, limits.write_slots]
                .into_iter()
                .any(|count| !(1..=Semaphore::MAX_PERMITS).contains(&count))
            || !(read_limit..=max_quota()).contains(&limits.shared_read_bytes)
            || [limits.shared_write_bytes, limits.write_bytes_per_connection]
                .into_iter()
                .any(|bytes| !(write_limit..=max_quota()).contains(&bytes))
            || [
                limits.partial_frame_timeout,
                limits.write_timeout,
                limits.handshake_timeout,
                limits.idle_timeout,
            ]
            .into_iter()
            .any(|duration| duration.is_zero() || now.checked_add(duration).is_none())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid TCP limits",
            ));
        }
        self.quotas = Arc::new(Quotas::new(&limits));
        self.limits = limits;
        Ok(self)
    }

    /// Set TCP_NODELAY for newly configured TCP sockets. Enabled by default.
    pub fn with_nodelay(mut self, enabled: bool) -> Self {
        self.nodelay = enabled;
        self
    }

    /// Allow writes after the reader reaches a clean EOF.
    pub fn with_half_close(mut self, enabled: bool) -> Self {
        self.half_close = enabled;
        self
    }

    fn read_limit(&self, role: Role) -> usize {
        self.limits.max_frame.min(self.read_ceiling(role))
    }

    fn write_limit(&self) -> usize {
        self.limits.max_frame.min(self.write_ceiling())
    }

    fn read_ceiling(&self, _role: Role) -> usize {
        #[cfg(feature = "legacy-rc4")]
        if self.initial_key.is_some() {
            return match _role {
                Role::Client => LEGACY_MAX_OUT,
                Role::Server => LEGACY_SERVER_MAX_IN,
            };
        }
        u32::MAX as usize
    }

    fn write_ceiling(&self) -> usize {
        #[cfg(feature = "legacy-rc4")]
        if self.initial_key.is_some() {
            return LEGACY_MAX_OUT;
        }
        u32::MAX as usize
    }

    #[cfg(any(
        feature = "tls",
        feature = "webtransport",
        all(feature = "quic", feature = "tcp")
    ))]
    pub(crate) fn ensure_plain(&self) -> io::Result<()> {
        #[cfg(feature = "legacy-rc4")]
        if self.initial_key.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encrypted transport requires a plain framing configuration",
            ));
        }
        Ok(())
    }

    #[cfg(feature = "tls")]
    pub(crate) fn nodelay(&self) -> bool {
        self.nodelay
    }

    #[cfg(any(feature = "quic", feature = "webtransport"))]
    pub(crate) fn handshake_timeout(&self) -> Duration {
        self.limits.handshake_timeout
    }

    pub(crate) fn connection_permit(&self) -> io::Result<OwnedSemaphorePermit> {
        Arc::clone(&self.quotas.connections)
            .try_acquire_owned()
            .map_err(|_| overloaded("TCP connection quota exhausted"))
    }
}

fn max_quota() -> usize {
    Semaphore::MAX_PERMITS.min(u32::MAX as usize)
}

fn overloaded(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::OutOfMemory, message)
}

/// Constructors for TCP listeners and clients.
pub struct Tcp;

impl Tcp {
    /// Bind a listener whose accepted sessions draw from the supplied configuration's quotas.
    pub async fn bind(addr: SocketAddr, config: TcpConfig) -> io::Result<TcpListener> {
        let listener = SocketListener::bind(addr).await?;
        Ok(TcpListener {
            listener,
            config,
            #[cfg(feature = "tls")]
            tls: None,
        })
    }

    /// Reserve a connection slot before dialing. Apply a caller deadline to bound the dial itself.
    pub async fn connect(addr: SocketAddr, config: TcpConfig) -> io::Result<TcpSession> {
        let permit = config.connection_permit()?;
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(config.nodelay)?;
        TcpSession::start(stream, config, Role::Client, permit)
    }
}

/// TCP listener that uses the server role for accepted sessions.
pub struct TcpListener {
    listener: SocketListener,
    config: TcpConfig,
    #[cfg(feature = "tls")]
    tls: Option<tokio::sync::Mutex<crate::tls::Handshakes>>,
}

impl TcpListener {
    /// Require TLS 1.3 before exposing any new framed session. The same
    /// connection and byte quotas apply. Replacing a configuration cancels
    /// pending handshakes but leaves established sessions untouched.
    #[cfg(feature = "tls")]
    pub fn set_tls(
        &mut self,
        server: Arc<rustls::ServerConfig>,
        max_handshakes: std::num::NonZeroUsize,
        handshake_timeout: Duration,
    ) -> io::Result<()> {
        self.config.ensure_plain()?;
        self.tls = Some(tokio::sync::Mutex::new(crate::tls::Handshakes::new(
            server,
            max_handshakes,
            handshake_timeout,
        )?));
        Ok(())
    }

    /// Whether this listener requires a successful TLS handshake.
    #[cfg(feature = "tls")]
    pub fn requires_tls(&self) -> bool {
        self.tls.is_some()
    }

    /// Return the bound address, including the port selected for a port-zero bind.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accept a server session. If quota is exhausted, this socket is dropped and the listener remains usable.
    pub async fn accept(&self) -> io::Result<TcpSession> {
        self.accept_with_addr().await.map(|(session, _)| session)
    }

    /// Accept a session and preserve the peer address observed by the socket.
    /// A proxy's address is not the original client's identity.
    pub async fn accept_with_addr(&self) -> io::Result<(TcpSession, SocketAddr)> {
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            return tls.lock().await.accept(&self.listener, &self.config).await;
        }
        let (stream, peer) = self.listener.accept().await?;
        let session = TcpSession::from_stream(stream, self.config.clone(), Role::Server)?;
        Ok((session, peer))
    }
}

/// One ordered owner of a session's read and submission state.
pub struct TcpSession {
    reader: Option<FrameReader<SharedIo>>,
    connection: SharedIo,
    sender: Option<mpsc::Sender<SendFrame>>,
    writer: JoinHandle<()>,
    config: TcpConfig,
    local_write: Arc<Semaphore>,
    #[cfg(feature = "legacy-rc4")]
    role: Role,
    read_eof: bool,
    #[cfg(feature = "legacy-rc4")]
    legacy: Option<Legacy>,
}

impl TcpSession {
    /// Apply the configured socket options to an established TCP connection and start framing.
    pub fn from_stream(stream: TcpStream, config: TcpConfig, role: Role) -> io::Result<Self> {
        stream.set_nodelay(config.nodelay)?;
        Self::from_io(stream, config, role)
    }

    /// Take ownership of an established duplex stream and spawn its writer on the current Tokio runtime.
    /// The host is responsible for socket options, peer admission and any transport handshake.
    pub fn from_io<S>(stream: S, config: TcpConfig, role: Role) -> io::Result<Self>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let permit = config.connection_permit()?;
        Self::start(stream, config, role, permit)
    }

    pub(crate) fn start<S>(
        stream: S,
        config: TcpConfig,
        role: Role,
        permit: OwnedSemaphorePermit,
    ) -> io::Result<Self>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let runtime = Handle::try_current().map_err(io::Error::other)?;
        let now = Instant::now();
        let deadlines = ReadDeadlines {
            idle: Some(read_deadline(now, config.limits.idle_timeout)?),
            #[cfg(feature = "legacy-rc4")]
            handshake: config
                .initial_key
                .as_ref()
                .map(|_| read_deadline(now, config.limits.handshake_timeout))
                .transpose()?,
            #[cfg(not(feature = "legacy-rc4"))]
            handshake: None,
        };
        let connection = SharedIo::new(stream, permit, deadlines);
        let reader = FrameReader::new(
            connection.clone(),
            config.read_limit(role),
            config.limits.partial_frame_timeout,
        )?
        .with_byte_budget(Arc::clone(&config.quotas.read));
        let writer = FrameWriter::new(
            connection.clone(),
            config.write_limit(),
            config.limits.write_timeout,
        )?;
        let (sender, receiver) = mpsc::channel(config.limits.write_slots);
        let writer = runtime.spawn(run_writer(
            writer,
            receiver,
            WriterGuard {
                connection: connection.clone(),
            },
        ));
        Ok(Self {
            reader: Some(reader),
            connection,
            sender: Some(sender),
            writer,
            local_write: Arc::new(Semaphore::new(config.limits.write_bytes_per_connection)),
            #[cfg(feature = "legacy-rc4")]
            role,
            read_eof: false,
            #[cfg(feature = "legacy-rc4")]
            legacy: config
                .initial_key
                .as_ref()
                .map(|key| Legacy::new(role, ***key)),
            config,
        })
    }

    /// Receive one application body. Cancellation preserves incomplete frames and deadlines.
    pub async fn recv(&mut self) -> io::Result<Option<Bytes>> {
        if let Some(result) = self.connection.status() {
            self.reader.take();
            return result.map(|()| None);
        }
        if self.read_eof {
            return Ok(None);
        }

        if let Err(error) = self.connection.active().map(drop) {
            self.reader.take();
            return Err(error);
        }
        #[cfg(feature = "legacy-rc4")]
        let legacy = &mut self.legacy;
        let reader = self.reader.as_mut().expect("TCP reader active");
        let recv = reader.recv_with(move |_body| {
            #[cfg(feature = "legacy-rc4")]
            if let Some(legacy) = legacy {
                return legacy.open(_body);
            }
            Ok(())
        });
        let result = tokio::select! {
            biased;
            () = self.connection.0.cancel.cancelled() => {
                self.reader.take();
                return self.closed().map(|()| None);
            },
            result = recv => result,
        };
        match result {
            Ok(Some(body)) => {
                let refreshed = self.connection.active().and_then(|mut state| {
                    state.deadlines().idle = Some(read_deadline(
                        Instant::now(),
                        self.config.limits.idle_timeout,
                    )?);
                    Ok(())
                });
                refreshed
                    .map(|()| Some(body))
                    .map_err(|error| self.fail(error))
            }
            Ok(None) if self.config.half_close => {
                self.reader.take();
                self.read_eof = true;
                self.connection.active().map(|mut state| {
                    state.deadlines().idle = None;
                    None
                })
            }
            Ok(None) => {
                self.reader.take();
                self.connection.finish(Ok(()));
                self.closed().map(|()| None)
            }
            Err(error) => {
                let kind = error.kind();
                let error = if kind == io::ErrorKind::WouldBlock {
                    io::Error::new(io::ErrorKind::OutOfMemory, error)
                } else {
                    error
                };
                Err(self.fail(error))
            }
        }
    }

    /// Attempt to admit the body without waiting for queue or byte quotas.
    pub fn try_send(&mut self, body: Bytes, policy: Policy) -> io::Result<Admission> {
        self.submit(body, policy, None)
    }

    fn submit(
        &mut self,
        body: Bytes,
        policy: Policy,
        _next_key: Option<[u8; 8]>,
    ) -> io::Result<Admission> {
        let pressure = {
            let _state = match self.connection.active() {
                Ok(state) => state,
                Err(error) => {
                    self.reader.take();
                    return Err(error);
                }
            };
            // Capture the wire state before admission. Frames already in the FIFO
            // must still use it if a later command switches the active key.
            let seal = self.snapshot();
            let total = checked_total(body.len(), seal.extra(), self.config.write_limit())?;
            let sender = self.sender.as_ref().expect("session sender active");
            match reserve(sender, &self.local_write, &self.config.quotas.write, total) {
                Ok((slot, local, shared)) => {
                    slot.send(SendFrame {
                        body,
                        seal,
                        _local: local,
                        _shared: shared,
                    });
                    #[cfg(feature = "legacy-rc4")]
                    if let Some(legacy) = &mut self.legacy {
                        legacy.advance();
                        if let Some(key) = _next_key {
                            legacy.switch_key(key);
                            let mut state = _state;
                            state.deadlines().handshake = None;
                        }
                    }
                    return Ok(Admission::Queued);
                }
                Err(pressure) => pressure,
            }
        };
        match (policy, &pressure) {
            (Policy::Broadcast, Pressure::Shared) => Ok(Admission::Skipped),
            (Policy::Try, _) => Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                pressure.message(),
            )),
            _ => Err(self.fail(overloaded(pressure.message()))),
        }
    }

    /// Admit the server's KEY reply under the old key and commit the new key once.
    #[cfg(feature = "legacy-rc4")]
    pub fn reply_and_switch(&mut self, reply: Bytes, next_key: [u8; 8]) -> io::Result<()> {
        self.check_key_change(Role::Server)?;
        match self.submit(reply, Policy::Required, Some(next_key)) {
            Ok(Admission::Queued) => (),
            Ok(Admission::Skipped) => unreachable!("required send cannot skip"),
            Err(error) => {
                return Err(self.fail(error));
            }
        }
        Ok(())
    }

    /// Adopt a key already verified by the client application.
    #[cfg(feature = "legacy-rc4")]
    pub fn adopt_key(&mut self, key: [u8; 8]) -> io::Result<()> {
        self.check_key_change(Role::Client)?;
        let mut state = self.connection.active()?;
        self.legacy
            .as_mut()
            .expect("legacy key pending")
            .switch_key(key);
        state.deadlines().handshake = None;
        Ok(())
    }

    #[cfg(feature = "legacy-rc4")]
    fn check_key_change(&mut self, role: Role) -> io::Result<()> {
        if let Err(error) = self.connection.active().map(drop) {
            self.reader.take();
            return Err(error);
        }
        if self.role == role && self.key_pending() {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP legacy key change is unavailable",
        ))
    }

    #[cfg(feature = "legacy-rc4")]
    fn key_pending(&self) -> bool {
        self.legacy.as_ref().is_some_and(Legacy::pending)
    }

    fn snapshot(&self) -> OutboundSeal {
        #[cfg(feature = "legacy-rc4")]
        if let Some(legacy) = &self.legacy {
            return OutboundSeal::Legacy(legacy.snapshot());
        }
        OutboundSeal::Plain
    }

    fn closed(&self) -> io::Result<()> {
        self.connection.status().expect("TCP connection terminated")
    }

    fn fail(&mut self, error: io::Error) -> io::Error {
        self.reader.take();
        self.connection.finish(Err(error));
        self.closed().err().unwrap_or_else(closed_error)
    }

    /// Stop admissions and write the remaining FIFO until the given deadline.
    pub async fn drain_until(mut self, deadline: Instant) -> io::Result<()> {
        self.reader.take();
        if let Ok(mut state) = self.connection.active() {
            *state.deadlines() = ReadDeadlines::default();
        }
        self.sender.take();
        if timeout_at(deadline, &mut self.writer).await.is_err() {
            self.connection.finish(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "TCP drain timed out",
            )));
        }
        self.closed()
    }

    /// Close the stream and cancel pending writes.
    pub fn abort(&mut self) {
        self.reader.take();
        self.connection.finish(Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "TCP session aborted",
        )));
    }
}

impl Drop for TcpSession {
    fn drop(&mut self) {
        self.abort();
    }
}

enum OutboundSeal {
    Plain,
    #[cfg(feature = "legacy-rc4")]
    Legacy(Seal),
}

impl OutboundSeal {
    fn extra(&self) -> usize {
        match self {
            Self::Plain => 0,
            #[cfg(feature = "legacy-rc4")]
            Self::Legacy(seal) => seal.extra(),
        }
    }
}

struct SendFrame {
    body: Bytes,
    seal: OutboundSeal,
    _local: OwnedSemaphorePermit,
    _shared: OwnedSemaphorePermit,
}

enum Pressure {
    Local,
    Shared,
}

impl Pressure {
    fn message(&self) -> &'static str {
        match self {
            Self::Local => "TCP per-connection write quota exhausted",
            Self::Shared => "TCP shared write quota exhausted",
        }
    }
}

fn reserve<'a>(
    sender: &'a mpsc::Sender<SendFrame>,
    local: &Arc<Semaphore>,
    shared: &Arc<Semaphore>,
    total: usize,
) -> Result<
    (
        mpsc::Permit<'a, SendFrame>,
        OwnedSemaphorePermit,
        OwnedSemaphorePermit,
    ),
    Pressure,
> {
    // Acquisition order determines how Broadcast classifies simultaneous
    // pressure. A failed step drops every earlier reservation automatically.
    let local = Arc::clone(local)
        .try_acquire_many_owned(total as u32)
        .map_err(|_| Pressure::Local)?;
    let shared = Arc::clone(shared)
        .try_acquire_many_owned(total as u32)
        .map_err(|_| Pressure::Shared)?;
    let slot = sender.try_reserve().map_err(|_| Pressure::Local)?;
    Ok((slot, local, shared))
}

struct WriterGuard {
    connection: SharedIo,
}

impl Drop for WriterGuard {
    fn drop(&mut self) {
        self.connection
            .finish(Err(io::Error::other("TCP writer stopped")));
    }
}

async fn run_writer(
    mut writer: FrameWriter<SharedIo>,
    mut receiver: mpsc::Receiver<SendFrame>,
    guard: WriterGuard,
) {
    let write = async {
        while let Some(frame) = receiver.recv().await {
            match &frame.seal {
                OutboundSeal::Plain => writer.send(&frame.body).await?,
                #[cfg(feature = "legacy-rc4")]
                OutboundSeal::Legacy(seal) => {
                    writer
                        .send_with(&frame.body, seal.extra(), |body| seal.apply(body))
                        .await?;
                }
            }
        }
        writer.shutdown().await
    };
    tokio::select! {
        biased;
        () = guard.connection.0.cancel.cancelled() => {}
        () = guard.connection.wait_read_expiry() => {}
        result = write => guard.connection.finish(result),
    }
}

fn closed_error() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "TCP connection closed")
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<S> Stream for S where S: AsyncRead + AsyncWrite + Unpin + Send {}

#[derive(Default)]
struct ReadDeadlines {
    idle: Option<Instant>,
    handshake: Option<Instant>,
}

impl ReadDeadlines {
    fn earliest(&self) -> Option<(Instant, &'static str)> {
        match (self.handshake, self.idle) {
            (Some(handshake), idle) if idle.is_none_or(|idle| handshake <= idle) => {
                Some((handshake, "TCP key exchange timed out"))
            }
            (_, idle) => idle.map(|idle| (idle, "TCP read idle timeout")),
        }
    }
}

fn read_deadline(now: Instant, timeout: Duration) -> io::Result<Instant> {
    now.checked_add(timeout)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "TCP read deadline overflow"))
}

enum ConnectionState {
    Open {
        stream: Box<dyn Stream>,
        _permit: OwnedSemaphorePermit,
        deadlines: ReadDeadlines,
    },
    Closed(Option<Arc<io::Error>>),
}

impl ConnectionState {
    fn deadlines(&mut self) -> &mut ReadDeadlines {
        match self {
            Self::Open { deadlines, .. } => deadlines,
            Self::Closed(_) => unreachable!("TCP connection closed"),
        }
    }

    fn status(&self) -> Option<io::Result<()>> {
        match self {
            Self::Open { .. } => None,
            Self::Closed(None) => Some(Ok(())),
            Self::Closed(Some(error)) => Some(Err(io::Error::new(error.kind(), Arc::clone(error)))),
        }
    }

    fn ensure_open(&self) -> io::Result<()> {
        match self.status() {
            None => Ok(()),
            Some(Ok(())) => Err(closed_error()),
            Some(Err(error)) => Err(error),
        }
    }
}

struct Connection {
    state: Mutex<ConnectionState>,
    cancel: CancellationToken,
    // The stream never changes. Avoid locking twice per write to query this.
    write_vectored: bool,
}

// Both I/O halves share stream ownership so a fatal error in either half can
// close the underlying stream immediately. The lock is held only for a poll.
#[derive(Clone)]
struct SharedIo(Arc<Connection>);

impl SharedIo {
    fn new(
        stream: impl Stream + 'static,
        permit: OwnedSemaphorePermit,
        deadlines: ReadDeadlines,
    ) -> Self {
        Self(Arc::new(Connection {
            write_vectored: stream.is_write_vectored(),
            state: Mutex::new(ConnectionState::Open {
                stream: Box::new(stream),
                _permit: permit,
                deadlines,
            }),
            cancel: CancellationToken::new(),
        }))
    }

    fn state(&self) -> MutexGuard<'_, ConnectionState> {
        self.0
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn status(&self) -> Option<io::Result<()>> {
        self.state().status()
    }

    fn active(&self) -> io::Result<MutexGuard<'_, ConnectionState>> {
        let mut state = self.state();
        state.ensure_open()?;
        if let Some((deadline, message)) = state.deadlines().earliest()
            && Instant::now() >= deadline
        {
            self.finish_locked(state, Err(io::Error::new(io::ErrorKind::TimedOut, message)));
            return Err(io::Error::new(io::ErrorKind::TimedOut, message));
        }
        Ok(state)
    }

    async fn wait_read_expiry(&self) {
        loop {
            let current = match self.active() {
                Ok(mut state) => state.deadlines().earliest(),
                Err(_) => return,
            };
            let Some((deadline, _)) = current else {
                // Disabled deadlines never reappear. The write future owns
                // shutdown once the reader has stopped.
                std::future::pending::<()>().await;
                return;
            };
            // Activity can only move the deadline later. Recheck on wake so
            // ordinary reads do not need to notify the writer.
            tokio::time::sleep_until(deadline).await;
        }
    }

    fn finish(&self, result: io::Result<()>) {
        self.finish_locked(self.state(), result);
    }

    fn finish_locked(&self, mut state: MutexGuard<'_, ConnectionState>, result: io::Result<()>) {
        if matches!(*state, ConnectionState::Open { .. }) {
            // Preserve the first terminal outcome. Release the stream and slot
            // outside the lock before waking the other half of the session.
            let old = std::mem::replace(
                &mut *state,
                ConnectionState::Closed(result.err().map(Arc::new)),
            );
            drop(state);
            drop(old);
            self.0.cancel.cancel();
        }
    }

    fn poll_stream<T>(
        &self,
        f: impl FnOnce(Pin<&mut dyn Stream>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        match &mut *self.state() {
            ConnectionState::Open { stream, .. } => f(Pin::new(stream.as_mut())),
            state => Poll::Ready(Err(state.ensure_open().expect_err("TCP connection closed"))),
        }
    }
}

impl AsyncRead for SharedIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_stream(|stream| stream.poll_read(cx, buf))
    }
}

impl AsyncWrite for SharedIo {
    fn is_write_vectored(&self) -> bool {
        self.0.write_vectored
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_stream(|stream| stream.poll_write_vectored(cx, bufs))
    }

    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_stream(|stream| stream.poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_stream(|stream| stream.poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_stream(|stream| stream.poll_shutdown(cx))
    }
}
