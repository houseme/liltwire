//! cargo run -p liltwire --no-default-features --features tcp --example tcp_echo
use bytes::Bytes;
use liltwire::{Policy, Tcp, TcpConfig};
use std::{io, time::Duration};
use tokio::time::{Instant, timeout};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let deadline = Duration::from_secs(5);
    timeout(deadline, async {
        let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
        let (mut client, mut server) = tokio::try_join!(
            Tcp::connect(listener.local_addr()?, TcpConfig::plain()),
            listener.accept()
        )?;

        // The library adds the length prefix and preserves message boundaries.
        for body in [Bytes::from_static(b"join"), Bytes::from_static(b"move")] {
            client.try_send(body.clone(), Policy::Required)?;
            let frame = server.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
            server.try_send(frame, Policy::Required)?;
            assert_eq!(client.recv().await?, Some(body));
        }
        client.drain_until(Instant::now() + deadline).await?;
        assert_eq!(server.recv().await?, None);
        println!("TCP echoed two ordered frames and reached EOF");
        Ok(())
    })
    .await?
}
