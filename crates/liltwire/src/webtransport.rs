//! HTTP/3 WebTransport. Keep the connection alive for the session lifetime.
//! The endpoint also exposes native datagrams and independent streams.
use crate::{Role, TcpConfig, TcpSession};
use std::io;
use tokio::time::timeout;
pub use wtransport::{ClientConfig, Connection, Endpoint, Identity, ServerConfig, endpoint, tls};

/// One client-initiated ordered stream with standard liltwire framing.
/// Reserve capacity before waiting for a stream. The stream handshake uses
/// TcpLimits::handshake_timeout, independently of the HTTP/3 handshake.
pub async fn session(conn: &Connection, config: TcpConfig, role: Role) -> io::Result<TcpSession> {
    config.ensure_plain()?;
    let permit = config.connection_permit()?;
    let pair = timeout(config.handshake_timeout(), async {
        match role {
            Role::Client => conn
                .open_bi()
                .await
                .map_err(io::Error::other)?
                .await
                .map_err(io::Error::other),
            Role::Server => conn.accept_bi().await.map_err(io::Error::other),
        }
    })
    .await??;
    TcpSession::start(
        wtransport::stream::BiStream::join(pair),
        config,
        role,
        permit,
    )
}
