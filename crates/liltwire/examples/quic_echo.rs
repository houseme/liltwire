//! cargo run -p liltwire --no-default-features --features quic --example quic_echo
#[path = "support/cert.rs"]
mod cert;

use bytes::Bytes;
use liltwire::quic::{QuicConfig, QuicEndpoint};
use std::{error::Error, io, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let addr = "127.0.0.1:0".parse()?;
    let (tls, roots) = cert::localhost()?;
    let client_tls = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_protocol_versions(&[&rustls::version::TLS13])?
    .with_root_certificates(roots)
    .with_no_client_auth();
    let server = QuicEndpoint::bind(addr, tls, QuicConfig::default())?;
    let client = QuicEndpoint::client(addr, QuicConfig::default())?;

    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut outgoing, mut incoming) = tokio::try_join!(
            client.connect(server.local_addr()?, "localhost", client_tls),
            server.accept()
        )?;
        // QUIC streams become visible to the peer after the first write.
        let mut tx = outgoing.control_stream().await?;
        tx.send(b"join").await?;
        let mut rx = incoming.control_stream().await?;
        let request = rx.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
        rx.send(&request).await?;
        assert_eq!(tx.recv().await?, Some(Bytes::from_static(b"join")));

        // The local peers are trusted here. Authenticate players before
        // admission in a real game and validate the generation on each packet.
        incoming.enable_datagrams().await?;
        outgoing.enable_datagrams().await?;
        outgoing.send_datagram(Bytes::from_static(b"position"))?;
        incoming.send_datagram(incoming.recv_datagram().await?)?;
        assert_eq!(outgoing.recv_datagram().await?, &b"position"[..]);
        io::Result::Ok(())
    })
    .await??;
    println!("QUIC echoed a reliable frame and a datagram");
    Ok(())
}
