//! Unframed UDP for networks or application protocols that supply their own protection.

use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    time::{Duration, Instant},
};

use bytes::Bytes;
use tokio::net::{ToSocketAddrs, UdpSocket};

/// Payload ceiling that works with the standard IPv4 and IPv6 UDP length fields.
const MAX_UDP_PAYLOAD: usize = 65_507;

/// Per-socket constraints for raw UDP. All peers on a socket share these limits.
#[derive(Clone, Copy, Debug)]
pub struct UdpConfig {
    /// Payload ceiling in bytes, from 1 to 65,507. The default is 1,200.
    pub max_datagram_size: usize,
    /// Optional fixed-window quota, applied separately to sends and receives.
    pub rate_limit: Option<UdpRateLimit>,
}

impl Default for UdpConfig {
    fn default() -> Self {
        Self {
            max_datagram_size: 1_200,
            rate_limit: None,
        }
    }
}

/// Fixed one-second budgets. Sending and receiving use independent windows.
#[derive(Clone, Copy, Debug)]
pub struct UdpRateLimit {
    /// Maximum number of accepted packets, counting even zero-length datagrams.
    pub packets_per_second: usize,
    /// Payload bytes allowed per window. Must fit at least one maximum-size datagram.
    pub bytes_per_second: usize,
}

/// Saturating receive-side drop counters for the lifetime of this socket.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct UdpStats {
    /// Datagram exceeded the configured maximum or the operating system reported truncation.
    pub oversized_dropped: u64,
    /// Otherwise valid datagrams rejected by the receive window.
    pub rate_limited_dropped: u64,
}

/// Receives independent UDP datagrams from arbitrary source addresses.
pub struct RawUdp {
    socket: UdpSocket,
    buffer: Vec<u8>,
    max_datagram_size: usize,
    send_rate: Option<RateWindow>,
    recv_rate: Option<RateWindow>,
    stats: UdpStats,
}

/// A UDP endpoint with one destination and kernel-level filtering by peer address.
pub struct RawUdpPeer {
    inner: RawUdp,
    peer: SocketAddr,
}

impl RawUdp {
    /// Validate limits and bind an unconnected socket with a reusable receive buffer.
    pub async fn bind(addr: impl ToSocketAddrs, config: UdpConfig) -> io::Result<Self> {
        if !(1..=MAX_UDP_PAYLOAD).contains(&config.max_datagram_size) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid UDP datagram size",
            ));
        }
        if let Some(rate) = config.rate_limit
            && (rate.packets_per_second == 0 || rate.bytes_per_second < config.max_datagram_size)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid UDP rate limit",
            ));
        }

        let socket = UdpSocket::bind(addr).await?;
        Ok(Self {
            socket,
            // A spare byte distinguishes an exact fit from a truncated larger datagram.
            buffer: vec![0; config.max_datagram_size + 1],
            max_datagram_size: config.max_datagram_size,
            send_rate: config.rate_limit.map(RateWindow::new),
            recv_rate: config.rate_limit.map(RateWindow::new),
            stats: UdpStats::default(),
        })
    }

    /// Restrict this socket to one peer while retaining the rate windows and drop counters.
    pub async fn connect(self, peer: impl ToSocketAddrs) -> io::Result<RawUdpPeer> {
        self.socket.connect(peer).await?;
        let peer = self.socket.peer_addr()?;
        Ok(RawUdpPeer { inner: self, peer })
    }

    /// Return the socket's bound address, including any system-selected port.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Snapshot the cumulative receive-side drops across all sources.
    pub fn stats(&self) -> UdpStats {
        self.stats
    }

    /// Receives one datagram. Empty datagrams are returned as empty bytes.
    pub async fn recv_from(&mut self) -> io::Result<(Bytes, SocketAddr)> {
        self.receive(None).await
    }

    /// Validate the payload and send budget before waiting for socket writability.
    pub async fn send_to(&mut self, data: &[u8], peer: SocketAddr) -> io::Result<usize> {
        self.validate_send(data.len())?;
        let sent = self.socket.send_to(data, peer).await?;
        self.record_send(sent);
        Ok(sent)
    }

    /// Sends immediately or reports `WouldBlock` for backpressure or rate exhaustion.
    pub fn try_send_to(&mut self, data: &[u8], peer: SocketAddr) -> io::Result<usize> {
        self.validate_send(data.len())?;
        let sent = self.socket.try_send_to(data, peer)?;
        self.record_send(sent);
        Ok(sent)
    }

    async fn receive(&mut self, peer: Option<SocketAddr>) -> io::Result<(Bytes, SocketAddr)> {
        loop {
            #[cfg(windows)]
            let received = match peer {
                Some(peer) => self
                    .socket
                    .recv(&mut self.buffer)
                    .await
                    .map(|len| (len, peer)),
                None => self.socket.recv_from(&mut self.buffer).await,
            };
            #[cfg(not(windows))]
            let received = self.socket.recv_from(&mut self.buffer).await;
            let (len, from) = match received {
                // Some kernels retain traffic queued before connect.
                Ok((_, from)) if peer.is_some_and(|peer| peer != from) => continue,
                Ok((len, peer)) if len <= self.max_datagram_size => (len, peer),
                Ok(_) => {
                    self.stats.oversized_dropped = self.stats.oversized_dropped.saturating_add(1);
                    continue;
                }
                #[cfg(windows)]
                Err(err) if err.raw_os_error() == Some(10040) => {
                    // Winsock reports WSAEMSGSIZE when a datagram is truncated.
                    self.stats.oversized_dropped = self.stats.oversized_dropped.saturating_add(1);
                    continue;
                }
                Err(err) => return Err(err),
            };

            if let Some(rate) = &mut self.recv_rate {
                if !rate.allows(len) {
                    self.stats.rate_limited_dropped =
                        self.stats.rate_limited_dropped.saturating_add(1);
                    continue;
                }
                rate.record(len);
            }
            return Ok((Bytes::copy_from_slice(&self.buffer[..len]), from));
        }
    }

    fn validate_send(&mut self, len: usize) -> io::Result<()> {
        if len > self.max_datagram_size {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "UDP datagram exceeds payload ceiling",
            ));
        }
        if let Some(rate) = &mut self.send_rate
            && !rate.allows(len)
        {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "UDP send rate exceeded",
            ));
        }
        Ok(())
    }

    fn record_send(&mut self, len: usize) {
        if let Some(rate) = &mut self.send_rate {
            rate.record(len);
        }
    }
}

impl RawUdpPeer {
    /// Return the local address in use for this peer.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    /// Return the resolved destination of all sends through this handle.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }

    /// Include drops recorded before connecting this socket to its fixed peer.
    pub fn stats(&self) -> UdpStats {
        self.inner.stats()
    }

    /// Wait for the next permitted datagram from the fixed peer, preserving empty payloads.
    pub async fn recv(&mut self) -> io::Result<Bytes> {
        self.inner
            .receive(Some(self.peer))
            .await
            .map(|(data, _)| data)
    }

    /// Send one datagram to the peer. An exhausted send budget returns `WouldBlock`.
    pub async fn send(&mut self, data: &[u8]) -> io::Result<usize> {
        self.inner.validate_send(data.len())?;
        let sent = self.inner.socket.send(data).await?;
        self.inner.record_send(sent);
        Ok(sent)
    }

    /// Sends immediately or reports `WouldBlock` for backpressure or rate exhaustion.
    pub fn try_send(&mut self, data: &[u8]) -> io::Result<usize> {
        self.inner.validate_send(data.len())?;
        let sent = self.inner.socket.try_send(data)?;
        self.inner.record_send(sent);
        Ok(sent)
    }
}

struct RateWindow {
    limit: UdpRateLimit,
    opened: Instant,
    packets: usize,
    bytes: usize,
}

impl RateWindow {
    fn new(limit: UdpRateLimit) -> Self {
        Self {
            limit,
            opened: Instant::now(),
            packets: 0,
            bytes: 0,
        }
    }

    fn allows(&mut self, bytes: usize) -> bool {
        if self.opened.elapsed() >= Duration::from_secs(1) {
            self.opened = Instant::now();
            self.packets = 0;
            self.bytes = 0;
        }
        self.packets < self.limit.packets_per_second
            && bytes <= self.limit.bytes_per_second - self.bytes
    }

    fn record(&mut self, bytes: usize) {
        self.packets += 1;
        self.bytes += bytes;
    }
}
