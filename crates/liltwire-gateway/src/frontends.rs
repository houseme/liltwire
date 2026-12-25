//! Optional transport listeners. The backend always sees the same Data messages.
use super::invalid;
use bytes::Bytes;
use liltwire::{
    Role, TcpConfig,
    quic::{QuicConfig, QuicConnection, QuicEndpoint},
    websocket, webtransport as wt,
};
use liltwire_gateway::{Gateway, tls::ServerTls};
use serde::Deserialize;
use std::{hash::RandomState, io, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, UdpSocket},
    sync::mpsc,
    task::JoinSet,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

const HANDSHAKE: Duration = Duration::from_secs(10);
const UDP_MAX: usize = 1200;
const MAX_PEERS: usize = 1024;

/// Optional listeners and their shared browser and certificate settings.
#[derive(Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Ports {
    /// WebSocket or WSS listener for binary application messages.
    pub websocket: Option<SocketAddr>,
    /// Datagram listener with temporary peer-address sessions.
    pub udp: Option<SocketAddr>,
    /// QUIC endpoint using its reliable framed stream.
    pub quic: Option<SocketAddr>,
    /// HTTP/3 endpoint accepting a client-initiated bidirectional stream.
    pub webtransport: Option<SocketAddr>,
    /// PEM certificate chain for QUIC and WebTransport.
    pub cert: Option<PathBuf>,
    /// PEM private key corresponding to the leaf certificate.
    pub key: Option<PathBuf>,
    /// Exact origin to allow for browser requests that declare one.
    pub origin: Option<String>,
}

pub(super) fn conflict(a: SocketAddr, b: SocketAddr) -> bool {
    a.port() != 0
        && a.port() == b.port()
        && (a.ip() == b.ip() || a.ip().is_unspecified() || b.ip().is_unspecified())
}

impl Ports {
    /// Validate endpoints and load the legacy datagram identity once.
    /// A shared frontend policy supplies its own identity and forbids raw UDP.
    /// Returning the parsed configuration avoids reopening files between
    /// validation and binding.
    pub fn validate(
        &self,
        tcp: SocketAddr,
        secure: bool,
    ) -> io::Result<Option<rustls::ServerConfig>> {
        for group in [
            [Some(tcp), self.websocket, None],
            [self.udp, self.quic, self.webtransport],
        ] {
            for (i, addr) in group.iter().enumerate() {
                if let Some(addr) = addr
                    && ((!secure && !addr.ip().is_loopback())
                        || group[..i]
                            .iter()
                            .flatten()
                            .any(|other| conflict(*addr, *other)))
                {
                    return Err(invalid(
                        "listeners require distinct addresses and TLS outside loopback",
                    ));
                }
            }
        }
        if secure {
            if self.udp.is_some() {
                return Err(invalid("raw UDP is incompatible with a protected frontend"));
            }
            if self.cert.is_some() || self.key.is_some() {
                return Err(invalid("configure the listener identity only in [tls]"));
            }
            return Ok(None);
        }
        if self.quic.is_none()
            && self.webtransport.is_none()
            && self.cert.is_none()
            && self.key.is_none()
        {
            return Ok(None);
        }
        let (Some(cert), Some(key)) = (&self.cert, &self.key) else {
            return Err(invalid("QUIC and WebTransport require cert and key"));
        };
        ServerTls {
            cert: cert.clone(),
            key: key.clone(),
            client_ca: None,
        }
        .build()
        .map(Some)
    }
}

/// Handles to the same UDP sockets used by the accept loop.
#[derive(Clone)]
pub(super) struct SecureDatagrams {
    wt: Option<Arc<wt::Endpoint<wt::endpoint::endpoint_side::Server>>>,
    quic: Option<Arc<QuicEndpoint>>,
}

fn web_config(addr: SocketAddr, mut tls: rustls::ServerConfig) -> wt::ServerConfig {
    tls.alpn_protocols = vec![b"h3".to_vec()];
    wt::ServerConfig::builder()
        .with_bind_address(addr)
        .with_custom_tls(tls)
        .build()
}

impl SecureDatagrams {
    /// Prepare HTTP/3 settings before changing either listener. The two
    /// protocol configurations are installed sequentially on the original
    /// sockets. Keep overlapping trust roots throughout the transition.
    pub(super) fn reload(&self, tls: &rustls::ServerConfig) -> io::Result<()> {
        let web = self
            .wt
            .as_ref()
            .map(|ep| {
                ep.local_addr()
                    .map(|addr| (ep, web_config(addr, tls.clone())))
            })
            .transpose()?;
        if let Some(ep) = &self.quic {
            ep.reload_tls(tls.clone())?;
        }
        if let Some((ep, config)) = web {
            // Keep the bound socket and established HTTP/3 connections.
            ep.reload_config(config, false)?;
        }
        Ok(())
    }
}

/// Optional frontend sockets, pending QUIC accepts and live UDP peer queues.
pub struct Listeners {
    ws: Option<TcpListener>,
    pub(super) ws_tls: Option<tokio::sync::watch::Sender<TlsAcceptor>>,
    pub(super) datagrams: SecureDatagrams,
    udp: Option<Arc<UdpSocket>>,
    peers: hashbrown::HashMap<SocketAddr, mpsc::Sender<Bytes>, RandomState>,
    accepting: JoinSet<io::Result<QuicConnection>>,
}

impl Listeners {
    /// Open the enabled listeners together. A bind failure drops prior sockets.
    pub async fn bind(
        p: &Ports,
        primary: Option<Arc<rustls::ServerConfig>>,
        legacy: Option<rustls::ServerConfig>,
    ) -> io::Result<Self> {
        let ws_tls = primary
            .as_ref()
            .filter(|_| p.websocket.is_some())
            .map(|cfg| tokio::sync::watch::Sender::new(TlsAcceptor::from(cfg.clone())));
        let tls = match primary {
            Some(server) => Some((*server).clone()),
            None => legacy,
        };
        if tls.is_none() && (p.quic.is_some() || p.webtransport.is_some()) {
            return Err(invalid("missing QUIC or WebTransport identity"));
        }
        let ws = match p.websocket {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let udp = match p.udp {
            Some(addr) => Some(Arc::new(UdpSocket::bind(addr).await?)),
            None => None,
        };
        let quic = match (p.quic, tls.clone()) {
            (Some(addr), Some(tls)) => Some(Arc::new(QuicEndpoint::bind(
                addr,
                tls,
                QuicConfig::default(),
            )?)),
            _ => None,
        };
        let wt = match (p.webtransport, tls) {
            (Some(addr), Some(tls)) => Some(Arc::new(wt::Endpoint::server(web_config(addr, tls))?)),
            _ => None,
        };
        Ok(Self {
            ws,
            ws_tls,
            datagrams: SecureDatagrams { wt, quic },
            udp,
            peers: Default::default(),
            accepting: JoinSet::new(),
        })
    }

    /// Stop admitting peers on shutdown and keep forwarding for existing sessions.
    pub async fn run(
        mut self,
        gateway: Gateway,
        origin: Option<String>,
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> io::Result<()> {
        let mut sessions = JoinSet::new();
        let config = TcpConfig::plain();
        // The extra byte distinguishes a maximum-size datagram from a truncated one.
        let mut buf = [0; UDP_MAX + 1];
        let mut draining = false;
        loop {
            let active = !draining && sessions.len() < MAX_PEERS;
            if active && let Some(ep) = &self.datagrams.quic {
                while self.accepting.len() < 8 {
                    let ep = ep.clone();
                    self.accepting.spawn(async move { ep.accept().await });
                }
            }
            tokio::select! {
                _=&mut stop,if !draining=>{
                    draining=true;
                    self.ws=None;
                    self.accepting.abort_all();
                    if sessions.is_empty(){break}
                }
                Some(result)=sessions.join_next()=>{
                    super::report("frontend",result);
                    if draining && sessions.is_empty(){break}
                }
                incoming=async{self.ws.as_ref().unwrap().accept().await},if active && self.ws.is_some()=>{
                    let (stream,_)=incoming?;
                    let tls=self.ws_tls.as_ref().map(|config|config.borrow().clone());
                    let gateway=gateway.clone();
                    let origin=origin.clone();
                    sessions.spawn(async move{
                        match tls{
                            Some(acceptor)=>{
                                let secure=timeout(HANDSHAKE,acceptor.accept(stream)).await??;
                                serve_ws(gateway,secure,origin).await
                            }
                            None=>serve_ws(gateway,stream,origin).await,
                        }
                    });
                }
                incoming=async{self.datagrams.wt.as_ref().unwrap().accept().await},if active && self.datagrams.wt.is_some()=>{
                    let gateway=gateway.clone();
                    let config=config.clone();
                    let origin=origin.clone();
                    sessions.spawn(async move{
                        let (_conn,front)=timeout(HANDSHAKE,async{
                            let req=incoming.await.map_err(io::Error::other)?;
                            if req.origin().is_some() && req.origin()!=origin.as_deref(){
                                req.forbidden().await;
                                return Err(io::ErrorKind::PermissionDenied.into())
                            }
                            let conn=req.accept().await.map_err(io::Error::other)?;
                            let front=wt::session(&conn,config,Role::Server).await?;
                            io::Result::Ok((conn,front))
                        }).await??;
                        gateway.serve_session(front).await
                    });
                }
                Some(result)=self.accepting.join_next(),if active && !self.accepting.is_empty()=>{
                    let gateway=gateway.clone();
                    let config=config.clone();
                    sessions.spawn(async move{
                        let mut conn=result.map_err(io::Error::other)??;
                        let front=timeout(HANDSHAKE,conn.session(config)).await??;
                        gateway.serve_session(front).await
                    });
                }
                packet=async{self.udp.as_ref().unwrap().recv_from(&mut buf).await},if self.udp.is_some()=>{
                    let (n,peer)=packet?;
                    if !(1..=UDP_MAX).contains(&n){continue}
                    // One lookup for established peers. Reserve before copying so
                    // overloaded players don't allocate buffers for dropped packets.
                    if let Some(tx) = self.peers.get(&peer).filter(|tx| !tx.is_closed()) {
                        if let Ok(slot) = tx.try_reserve() {
                            slot.send(Bytes::copy_from_slice(&buf[..n]));
                        }
                        continue;
                    }
                    if !active { continue }
                    if self.peers.len() >= MAX_PEERS { self.peers.retain(|_,tx| !tx.is_closed()); }
                    let (tx,rx) = mpsc::channel(16);
                    let _ = tx.try_send(Bytes::copy_from_slice(&buf[..n]));
                    self.peers.insert(peer,tx);
                    sessions.spawn(serve_udp(gateway.clone(),self.udp.as_ref().unwrap().clone(),peer,rx));
                }
            }
        }
        Ok(())
    }
}

async fn serve_ws(
    gateway: Gateway,
    stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    origin: Option<String>,
) -> io::Result<()> {
    let mut ws = websocket::accept_origin(stream, origin.as_deref()).await?;
    let (tx, rx) = mpsc::channel(4);
    let (out, mut replies) = mpsc::channel(4);
    let pump = async {
        loop {
            tokio::select! {
                Some(body) = replies.recv() => ws.send(body).await?,
                msg = async {
                    // A full relay queue must exert backpressure before consuming the next message.
                    let permit = tx.reserve().await.map_err(io::Error::other)?;
                    io::Result::Ok((permit, ws.recv().await?))
                } => match msg? {
                    (permit, Some(body)) => {
                        permit.send(body);
                    }
                    (_, None) => return Ok(()),
                },
            }
        }
    };
    let result = tokio::select! {
        result = gateway.serve_messages(rx, out) => result,
        done = pump => return done,
    };
    let _ = ws.close().await;
    result
}

async fn serve_udp(
    gateway: Gateway,
    socket: Arc<UdpSocket>,
    peer: SocketAddr,
    mut packets: mpsc::Receiver<Bytes>,
) -> io::Result<()> {
    let (tx, rx) = mpsc::channel(16);
    let (out, mut replies) = mpsc::channel(16);
    let relay = gateway.serve_messages(rx, out);
    tokio::pin!(relay);
    let idle = tokio::time::sleep(Duration::from_secs(30));
    tokio::pin!(idle);
    loop {
        tokio::select! {
            result=&mut relay=>return result,
            _=&mut idle=>return Ok(()),
            Some(body)=replies.recv()=>{
                if !(1..=UDP_MAX).contains(&body.len()){return Err(io::ErrorKind::InvalidData.into())}
                socket.try_send_to(&body,peer)?;
            },
            Some(body)=packets.recv()=>{
                idle.as_mut().reset(tokio::time::Instant::now()+Duration::from_secs(30));
                let _=tx.try_send(body);
            }
        }
    }
}

#[cfg(test)]
mod tests;
