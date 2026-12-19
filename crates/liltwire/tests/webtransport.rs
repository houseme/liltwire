#![cfg(feature = "webtransport")]

use bytes::Bytes;
use liltwire::{
    Policy, Role, TcpConfig, TcpLimits,
    webtransport::{self, ClientConfig, Endpoint, Identity, ServerConfig, tls},
};
use std::{io::ErrorKind, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn idle_stream_admission_is_bounded_and_next_attempt_can_resume() {
    timeout(Duration::from_secs(5), async {
        let addr = "127.0.0.1:0".parse().unwrap();
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let mut roots = tls::rustls::RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let identity = Identity::new(
            tls::CertificateChain::single(tls::Certificate::from_der(cert.der().to_vec()).unwrap()),
            tls::PrivateKey::from_der_pkcs8(signing_key.serialize_der()),
        );
        let server = Endpoint::server(
            ServerConfig::builder()
                .with_bind_address(addr)
                .with_identity(identity)
                .build(),
        )
        .unwrap();
        let tls = tls::client::build_default_tls_config(roots.into(), None);
        let client = Endpoint::client(
            ClientConfig::builder()
                .with_bind_address(addr)
                .with_custom_tls(tls)
                .build(),
        )
        .unwrap();
        let (incoming, outgoing) = tokio::join!(
            async { server.accept().await.await.unwrap().accept().await.unwrap() },
            client.connect(format!("https://{}/", server.local_addr().unwrap())),
        );
        let outgoing = outgoing.unwrap();
        let config = TcpConfig::plain()
            .with_limits(TcpLimits {
                connections: 1,
                handshake_timeout: Duration::from_millis(250),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            webtransport::session(&incoming, config.clone(), Role::Server)
                .await
                .err()
                .unwrap()
                .kind(),
            ErrorKind::TimedOut
        );
        let mut sender = webtransport::session(&outgoing, TcpConfig::plain(), Role::Client)
            .await
            .unwrap();
        let body = Bytes::from_static(b"ready");
        sender.try_send(body.clone(), Policy::Required).unwrap();
        let mut receiver = webtransport::session(&incoming, config.clone(), Role::Server)
            .await
            .unwrap();
        assert_eq!(receiver.recv().await.unwrap(), Some(body));
        assert_eq!(
            webtransport::session(&incoming, config, Role::Server)
                .await
                .err()
                .unwrap()
                .kind(),
            ErrorKind::OutOfMemory
        );
    })
    .await
    .unwrap();
}
