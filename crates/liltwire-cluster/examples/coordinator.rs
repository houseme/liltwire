//! Trusted loopback demo for one lifetime only. It does not persist authority.
//! Group deployment requires authenticated node identities and durable epoch allocation.
use liltwire::{Tcp, TcpConfig, TcpLimits};
use liltwire_cluster::{Coordinator, Limits, MAX_PAYLOAD};
use std::{io, net::SocketAddr};
use tokio::task::JoinSet;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let addr: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7200".into())
        .parse()
        .map_err(|_| io::ErrorKind::InvalidInput)?;
    if !addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the demo requires loopback",
        ));
    }
    let limits = Limits::default();
    // A few extra sockets allow registrations while old leases time out.
    let connections = limits.max_nodes + 8;
    let config = TcpConfig::plain().with_limits(TcpLimits {
        max_frame: MAX_PAYLOAD + 256,
        connections,
        ..TcpLimits::default()
    })?;
    let listener = Tcp::bind(addr, config).await?;
    let directory = Coordinator::new(limits)?;
    eprintln!(
        "cluster coordinator listening on {}",
        listener.local_addr()?
    );
    let mut nodes = JoinSet::new();
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            signal = &mut stop => {
                signal?;
                nodes.shutdown().await;
                return Ok(());
            }
            stream = listener.accept(), if nodes.len() < connections => {
                let stream = stream?;
                let directory = directory.clone();
                nodes.spawn(async move { directory.serve(stream).await });
            }
            Some(result) = nodes.join_next() => {
                if let Err(error) = result.map_err(io::Error::other)? {
                    eprintln!("node disconnected: {error}");
                }
            }
        }
    }
}
