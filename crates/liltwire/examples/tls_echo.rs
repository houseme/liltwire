//! cargo run -p liltwire --no-default-features --features tls --example tls_echo
#[path = "support/cert.rs"]
mod cert;

use bytes::Bytes;
use liltwire::{
    Policy, TcpConfig,
    tls::{TlsClient, TlsListener},
};
use std::{error::Error, io, num::NonZeroUsize, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let (tls, roots) = cert::localhost()?;
    let deadline = Duration::from_secs(5);
    let mut listener = TlsListener::bind(
        "127.0.0.1:0",
        tls.into(),
        TcpConfig::plain(),
        NonZeroUsize::new(4).unwrap(),
        deadline,
    )
    .await?;
    let connector = TlsClient::new(roots, "localhost".try_into()?, deadline, None)?;
    let addr = listener.local_addr()?;
    tokio::time::timeout(deadline, async {
        // TLS protects the connection. Use plain length framing inside it.
        let (mut client, mut server) = tokio::try_join!(
            connector.connect(addr, TcpConfig::plain()),
            listener.accept()
        )?;
        let body = Bytes::from_static(b"join");
        client.try_send(body.clone(), Policy::Required)?;
        let request = server.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
        server.try_send(request, Policy::Required)?;
        assert_eq!(client.recv().await?, Some(body));
        io::Result::Ok(())
    })
    .await??;
    println!("TLS 1.3 verified localhost and echoed a frame");
    Ok(())
}
