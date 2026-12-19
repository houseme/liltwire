//! cargo run -p liltwire --no-default-features --features udp --example udp_echo
use liltwire::{RawUdp, UdpConfig};
use std::{io, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let addr = "127.0.0.1:0";
        let mut server = RawUdp::bind(addr, UdpConfig::default()).await?;
        let socket = RawUdp::bind(addr, UdpConfig::default()).await?;
        let mut client = socket.connect(server.local_addr()?).await?;

        // A connected client uses a fixed peer. The server replies to the sender.
        let position = [10, 20, 30];
        client.send(&position).await?;
        let (packet, peer) = server.recv_from().await?;
        assert_eq!(peer, client.local_addr()?);
        server.send_to(&packet, peer).await?;
        assert_eq!(client.recv().await?.as_ref(), position);
        println!("UDP echoed a {}-byte datagram", packet.len());
        Ok(())
    })
    .await?
}
