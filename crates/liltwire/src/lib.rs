//! Framed streams and datagram endpoints for game clients and servers.
//!
//! Choose transport explicitly. The default feature set includes legacy game
//! interoperability. Use TLS or QUIC for new authenticated transports.

#[cfg(any(feature = "tcp", feature = "quic"))]
pub mod frame;
#[cfg(feature = "legacy-rc4")]
mod legacy;
#[cfg(feature = "quic")]
pub mod quic;
#[cfg(feature = "tcp")]
pub mod tcp;
#[cfg(feature = "tls")]
pub mod tls;
#[cfg(feature = "udp")]
pub mod udp;

#[cfg(any(feature = "tcp", feature = "quic"))]
pub use frame::{FrameReader, FrameWriter};
#[cfg(feature = "tcp")]
pub use tcp::{Admission, Policy, Role, Tcp, TcpConfig, TcpLimits, TcpListener, TcpSession};
#[cfg(feature = "udp")]
pub use udp::{RawUdp, UdpConfig};

#[cfg(feature = "websocket")]
pub mod websocket;
#[cfg(feature = "webtransport")]
pub mod webtransport;

#[cfg(feature = "codec")]
pub mod codec;
