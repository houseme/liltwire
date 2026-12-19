//! cargo run -p liltwire --no-default-features --features websocket --example websocket_echo
use bytes::Bytes;
use liltwire::websocket;
use std::{io, time::Duration};
use tokio::net::TcpListener;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}/play", listener.local_addr()?);
        let accept = async {
            let (stream, _) = listener.accept().await?;
            // This native client does not send Origin. Allow a specific origin for browsers.
            websocket::accept_origin(stream, None).await
        };
        let (mut client, mut server) = tokio::try_join!(websocket::connect(&url), accept)?;
        let body = Bytes::from_static(b"ready");
        client.send(body.clone()).await?;
        let message = server.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
        server.send(message).await?;
        assert_eq!(client.recv().await?, Some(body));
        client.close().await?;
        assert_eq!(server.recv().await?, None);
        println!("WebSocket echoed a binary message and received Close");
        Ok(())
    })
    .await?
}
