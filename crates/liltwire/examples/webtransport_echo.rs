//! cargo run -p liltwire --no-default-features --features webtransport --example webtransport_echo
use bytes::Bytes;
use liltwire::{
    Policy, Role, TcpConfig,
    webtransport::{self, ClientConfig, Endpoint, Identity, ServerConfig, tls},
};
use std::{error::Error, io, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let addr = "127.0.0.1:0".parse()?;
    let pair = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let mut roots = tls::rustls::RootCertStore::empty();
    roots.add(pair.cert.der().clone())?;
    let identity = Identity::new(
        tls::CertificateChain::single(tls::Certificate::from_der(pair.cert.der().to_vec())?),
        tls::PrivateKey::from_der_pkcs8(pair.signing_key.serialize_der()),
    );
    let server = Endpoint::server(
        ServerConfig::builder()
            .with_bind_address(addr)
            .with_identity(identity)
            .build(),
    )?;
    let tls = tls::client::build_default_tls_config(roots.into(), None);
    let client = Endpoint::client(
        ClientConfig::builder()
            .with_bind_address(addr)
            .with_custom_tls(tls)
            .build(),
    )?;
    let url = format!("https://{}/play", server.local_addr()?);
    tokio::time::timeout(Duration::from_secs(5), async {
        let accept = async {
            let request = server.accept().await.await.map_err(io::Error::other)?;
            request.accept().await.map_err(io::Error::other)
        };
        let connect = async { client.connect(url).await.map_err(io::Error::other) };
        let (outgoing, incoming) = tokio::try_join!(connect, accept)?;
        // Keep both HTTP/3 connections alive while their streams are in use.
        let mut tx = webtransport::session(&outgoing, TcpConfig::plain(), Role::Client).await?;
        let body = Bytes::from_static(b"play");
        tx.try_send(body.clone(), Policy::Required)?;
        let mut rx = webtransport::session(&incoming, TcpConfig::plain(), Role::Server).await?;
        let request = rx.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
        rx.try_send(request, Policy::Required)?;
        assert_eq!(tx.recv().await?, Some(body));
        io::Result::Ok(())
    })
    .await??;
    println!("WebTransport echoed a frame over an HTTP/3 session");
    Ok(())
}
