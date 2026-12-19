//! Send a sequence of framed requests without reconnecting across a cutover.
use bytes::Bytes;
use liltwire::{Policy, Tcp, TcpConfig};
use std::{io, net::SocketAddr, time::Duration};
#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let invalid = |e| io::Error::new(io::ErrorKind::InvalidInput, e);
    let addr: SocketAddr = args
        .next()
        .unwrap_or_else(|| "127.0.0.1:7000".into())
        .parse()
        .map_err(|_| invalid("invalid address"))?;
    let count: u64 = args
        .next()
        .unwrap_or_else(|| "100".into())
        .parse()
        .map_err(|_| invalid("invalid count"))?;
    let mut client = Tcp::connect(addr, TcpConfig::plain()).await?;
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    for expected in 1..=count {
        interval.tick().await;
        client.try_send(Bytes::from_static(b"next"), Policy::Required)?;
        let reply = tokio::time::timeout(Duration::from_secs(3), client.recv())
            .await??
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        if reply.as_ref() != expected.to_le_bytes() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("out of order at {expected}"),
            ));
        }
        println!("{expected}");
    }
    Ok(())
}
