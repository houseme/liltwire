#![cfg(feature = "quic")]

use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use liltwire::quic::{ALPN, QuicConfig, QuicEndpoint};
use rustls::pki_types::PrivatePkcs8KeyDer;
use tokio::{
    net::UdpSocket,
    sync::oneshot,
    time::{sleep, timeout},
};

const LOOPBACK: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));

#[tokio::test]
async fn incompatible_endpoint_limits_fail_before_binding() {
    let config = QuicConfig::default();
    for invalid in [
        QuicConfig {
            max_connections: config.max_handshakes - 1,
            ..config
        },
        QuicConfig {
            max_control_frame_size: 4,
            ..config
        },
        QuicConfig {
            admission_timeout: Duration::ZERO,
            ..config
        },
        // A full datagram must fit together with its queue metadata.
        QuicConfig {
            datagram_buffer_bytes: config.max_datagram_size,
            ..config
        },
    ] {
        assert!(
            matches!(
                QuicEndpoint::client(LOOPBACK, invalid),
                Err(e) if e.kind() == ErrorKind::InvalidInput
            ),
            "{invalid:?}"
        );
    }
}

fn tls_configs() -> (rustls::ServerConfig, rustls::ClientConfig) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(signing_key.serialize_der());
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key.into())
        .unwrap();
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (server, client)
}

fn quinn_client_config(
    mut tls: rustls::ClientConfig,
    datagram_receive_bytes: Option<usize>,
) -> quinn::ClientConfig {
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let mut transport = quinn::TransportConfig::default();
    transport.datagram_receive_buffer_size(datagram_receive_bytes);
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
    let mut config = quinn::ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport));
    config
}

#[tokio::test]
async fn bidirectional_datagrams_require_control_stream_admission() {
    timeout(Duration::from_secs(5), async {
        let (server_tls, client_tls) = tls_configs();
        let server = QuicEndpoint::bind(LOOPBACK, server_tls, QuicConfig::default()).unwrap();
        let client = QuicEndpoint::client(LOOPBACK, QuicConfig::default()).unwrap();
        let (incoming, outgoing) = tokio::join!(
            server.accept(),
            client.connect(server.local_addr().unwrap(), "localhost", client_tls)
        );
        let mut incoming = incoming.unwrap();
        let mut outgoing = outgoing.unwrap();

        assert_eq!(
            incoming.recv_datagram().await.unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            outgoing
                .send_datagram(Bytes::from_static(b"pre-admission"))
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            outgoing.enable_datagrams().await.unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );

        let mut client_control = outgoing.control_stream().await.unwrap();
        client_control
            .send(b"synthetic test credential")
            .await
            .unwrap();
        let mut server_control = incoming.control_stream().await.unwrap();
        assert_eq!(
            server_control.recv().await.unwrap().unwrap(),
            &b"synthetic test credential"[..]
        );
        server_control.send(b"admitted generation 1").await.unwrap();
        assert_eq!(
            client_control.recv().await.unwrap().unwrap(),
            &b"admitted generation 1"[..]
        );
        assert_eq!(
            outgoing.control_stream().await.err().unwrap().kind(),
            ErrorKind::AlreadyExists
        );

        incoming.enable_datagrams().await.unwrap();
        outgoing.enable_datagrams().await.unwrap();
        assert_eq!(
            outgoing
                .send_datagram(Bytes::from(vec![
                    0;
                    outgoing.max_datagram_size().unwrap() + 1
                ]))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        outgoing
            .send_datagram(Bytes::from_static(b"generation 1 client update"))
            .unwrap();
        incoming
            .send_datagram(Bytes::from_static(b"generation 1 server update"))
            .unwrap();
        assert_eq!(
            outgoing.recv_datagram().await.unwrap(),
            &b"generation 1 server update"[..]
        );
        assert_eq!(
            incoming.recv_datagram().await.unwrap(),
            &b"generation 1 client update"[..]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wrong_identity_and_untrusted_root_fail_the_handshake() {
    let (server_tls, client_tls) = tls_configs();
    let (_, other_client_tls) = tls_configs();
    let config = QuicConfig {
        handshake_timeout: Duration::from_secs(2),
        ..QuicConfig::default()
    };
    let server = QuicEndpoint::bind(LOOPBACK, server_tls, config).unwrap();
    let client = QuicEndpoint::client(LOOPBACK, config).unwrap();

    for (name, tls) in [
        ("wrong.example", client_tls),
        ("localhost", other_client_tls),
    ] {
        let (incoming, outgoing) = tokio::join!(
            server.accept(),
            client.connect(server.local_addr().unwrap(), name, tls)
        );
        assert!(incoming.is_err());
        assert!(outgoing.is_err());
    }
}

#[tokio::test]
async fn handshake_and_application_admission_have_separate_deadlines() {
    let blackhole = UdpSocket::bind(LOOPBACK).await.unwrap();
    let config = QuicConfig {
        handshake_timeout: Duration::from_millis(30),
        ..QuicConfig::default()
    };
    let client = QuicEndpoint::client(LOOPBACK, config).unwrap();
    let (_, tls) = tls_configs();
    let error = client
        .connect(blackhole.local_addr().unwrap(), "localhost", tls)
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), ErrorKind::TimedOut);

    let (server_tls, client_tls) = tls_configs();
    let config = QuicConfig {
        admission_timeout: Duration::from_millis(50),
        ..QuicConfig::default()
    };
    let server = QuicEndpoint::bind(LOOPBACK, server_tls, config).unwrap();
    let client = QuicEndpoint::client(LOOPBACK, QuicConfig::default()).unwrap();
    let (incoming, outgoing) = tokio::join!(
        server.accept(),
        client.connect(server.local_addr().unwrap(), "localhost", client_tls)
    );
    let mut incoming = incoming.unwrap();
    let outgoing = outgoing.unwrap();
    assert!(
        timeout(Duration::from_secs(2), incoming.control_stream())
            .await
            .unwrap()
            .is_err()
    );
    assert!(outgoing.max_datagram_size().is_err());
}

#[tokio::test]
async fn reliable_control_does_not_imply_peer_datagram_support() {
    timeout(Duration::from_secs(5), async {
        let (server_tls, client_tls) = tls_configs();
        let client_config = quinn_client_config(client_tls, None);
        let config = QuicConfig {
            admission_timeout: Duration::from_millis(500),
            ..QuicConfig::default()
        };
        let server = QuicEndpoint::bind(LOOPBACK, server_tls, config).unwrap();
        let client = quinn::Endpoint::client(LOOPBACK).unwrap();
        let (incoming, outgoing) = tokio::join!(
            server.accept(),
            client
                .connect_with(client_config, server.local_addr().unwrap(), "localhost")
                .unwrap()
        );
        let mut incoming = incoming.unwrap();
        let outgoing = outgoing.unwrap();

        let (mut send, mut recv) = outgoing.open_bi().await.unwrap();
        send.write_all(&[5, 0, 0, 0, b'a']).await.unwrap();
        let mut control = incoming.control_stream().await.unwrap();
        assert_eq!(control.recv().await.unwrap().unwrap(), &b"a"[..]);
        assert_eq!(
            incoming.enable_datagrams().await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            incoming.recv_datagram().await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );

        sleep(config.admission_timeout + Duration::from_millis(50)).await;
        send.write_all(&[5, 0, 0, 0, b'b']).await.unwrap();
        assert_eq!(control.recv().await.unwrap().unwrap(), &b"b"[..]);
        control.send(b"c").await.unwrap();
        let mut reply = [0; 5];
        recv.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply, [5, 0, 0, 0, b'c']);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_finishes_during_peer_datagram_traffic() {
    timeout(Duration::from_secs(5), async {
        let (server_tls, client_tls) = tls_configs();
        let config = QuicConfig::default();
        let server = QuicEndpoint::bind(LOOPBACK, server_tls, config).unwrap();
        let client = quinn::Endpoint::client(LOOPBACK).unwrap();
        let (incoming, outgoing) = tokio::join!(
            server.accept(),
            client
                .connect_with(
                    quinn_client_config(client_tls, Some(config.datagram_buffer_bytes)),
                    server.local_addr().unwrap(),
                    "localhost"
                )
                .unwrap()
        );
        let mut incoming = incoming.unwrap();
        let outgoing = outgoing.unwrap();

        let (first_batch, started) = oneshot::channel();
        let traffic = tokio::spawn({
            let conn = outgoing.clone();
            async move {
                let mut first_batch = Some(first_batch);
                loop {
                    for _ in 0..64 {
                        conn.send_datagram_wait(Bytes::from_static(b"before admission"))
                            .await
                            .unwrap();
                    }
                    if let Some(first_batch) = first_batch.take() {
                        first_batch.send(()).unwrap();
                    }
                    tokio::task::yield_now().await;
                }
            }
        });
        started.await.unwrap();
        let (mut send, _recv) = outgoing.open_bi().await.unwrap();
        send.write_all(&[5, 0, 0, 0, b'a']).await.unwrap();
        let mut control = incoming.control_stream().await.unwrap();
        assert_eq!(control.recv().await.unwrap().unwrap(), &b"a"[..]);

        let admission = timeout(Duration::from_secs(1), incoming.enable_datagrams()).await;
        assert!(!traffic.is_finished());
        traffic.abort();
        let _ = traffic.await;
        admission.unwrap().unwrap();
        incoming
            .send_datagram(Bytes::from_static(b"admitted"))
            .unwrap();
        assert_eq!(outgoing.read_datagram().await.unwrap(), &b"admitted"[..]);
    })
    .await
    .unwrap();
}

#[cfg(feature = "tcp")]
#[tokio::test]
async fn stream_only_admission_releases_quota_and_preserves_the_only_stream_on_retry() {
    use liltwire::{Policy, Role, TcpConfig, TcpLimits, TcpSession};
    timeout(Duration::from_secs(5), async {
        let (server_tls, client_tls) = tls_configs();
        let server = QuicEndpoint::bind(LOOPBACK, server_tls, QuicConfig::default()).unwrap();
        let client = QuicEndpoint::client(LOOPBACK, QuicConfig::default()).unwrap();
        let (incoming, outgoing) = tokio::join!(
            server.accept(),
            client.connect(server.local_addr().unwrap(), "localhost", client_tls)
        );
        let mut incoming = incoming.unwrap();
        let mut outgoing = outgoing.unwrap();
        let config = TcpConfig::plain()
            .with_limits(TcpLimits {
                connections: 1,
                handshake_timeout: Duration::from_millis(250),
                ..Default::default()
            })
            .unwrap();
        let (other, _peer) = tokio::io::duplex(512);
        let occupied = TcpSession::from_io(other, config.clone(), Role::Server).unwrap();
        assert_eq!(
            incoming.session(config.clone()).await.err().unwrap().kind(),
            ErrorKind::OutOfMemory
        );
        drop(occupied);
        assert_eq!(
            incoming.session(config.clone()).await.err().unwrap().kind(),
            ErrorKind::TimedOut
        );

        let mut caller = outgoing.session(TcpConfig::plain()).await.unwrap();
        let body = Bytes::from_static(b"first frame");
        caller.try_send(body.clone(), Policy::Required).unwrap();
        let mut receiver = incoming.session(config).await.unwrap();
        assert_eq!(receiver.recv().await.unwrap(), Some(body));
        assert_eq!(
            incoming.enable_datagrams().await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    })
    .await
    .unwrap();
}
