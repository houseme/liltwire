#![cfg(feature = "tls")]

use std::{io, num::NonZeroUsize, sync::Arc, time::Duration};

use bytes::Bytes;
use liltwire::{
    tcp::{Policy, TcpConfig},
    tls::{ClientIdentity, TlsClient, TlsListener, from_established, server_config_builder},
};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::aws_lc_rs::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
    server::WebPkiClientVerifier,
};
use tokio::{io::duplex, net::TcpStream, time::timeout};
use tokio_rustls::{TlsAcceptor, TlsConnector};

const SERVICE: &str = "game.example";
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn identity(name: &str) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(vec![name.into()]).unwrap();
    (
        cert.der().clone(),
        PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
    )
}

fn roots(cert: CertificateDer<'static>) -> RootCertStore {
    let mut roots = RootCertStore::empty();
    roots.add(cert).unwrap();
    roots
}

fn server_config() -> (Arc<ServerConfig>, RootCertStore) {
    let (cert, key) = identity(SERVICE);
    let server = server_config_builder()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    (Arc::new(server), roots(cert))
}

async fn listener(
    server: Arc<ServerConfig>,
    limit: usize,
    handshake_timeout: Duration,
) -> TlsListener {
    TlsListener::bind(
        "127.0.0.1:0",
        server,
        TcpConfig::plain(),
        NonZeroUsize::new(limit).unwrap(),
        handshake_timeout,
    )
    .await
    .unwrap()
}

fn client(roots: RootCertStore, name: &'static str, identity: Option<ClientIdentity>) -> TlsClient {
    TlsClient::new(
        roots,
        ServerName::try_from(name).unwrap(),
        TEST_TIMEOUT,
        identity,
    )
    .unwrap()
}

#[tokio::test]
async fn framed_tls_connection_completes_while_another_peer_stalls() {
    let (server, roots) = server_config();
    let mut listener = listener(server, 2, TEST_TIMEOUT).await;
    let address = listener.local_addr().unwrap();
    let stalled = TcpStream::connect(address).await.unwrap();
    let client = client(roots, SERVICE, None);

    let (server, client) = timeout(Duration::from_secs(2), async {
        tokio::join!(
            listener.accept(),
            client.connect(address, TcpConfig::plain())
        )
    })
    .await
    .unwrap();
    let mut server = server.unwrap();
    let mut client = client.unwrap();

    let request = Bytes::from_static(b"request");
    client.try_send(request.clone(), Policy::Required).unwrap();
    assert_eq!(
        timeout(TEST_TIMEOUT, server.recv()).await.unwrap().unwrap(),
        Some(request)
    );
    let reply = Bytes::from_static(b"reply");
    server.try_send(reply.clone(), Policy::Required).unwrap();
    assert_eq!(
        timeout(TEST_TIMEOUT, client.recv()).await.unwrap().unwrap(),
        Some(reply)
    );
    drop(stalled);
}

#[tokio::test]
async fn tls_rejects_untrusted_certificates_and_mismatched_service_names() {
    let (server, trusted_roots) = server_config();
    let mut listener = listener(server, 2, TEST_TIMEOUT).await;
    let address = listener.local_addr().unwrap();
    let (unrelated_cert, _) = identity(SERVICE);

    for client in [
        client(roots(unrelated_cert), SERVICE, None),
        client(trusted_roots, "other.example", None),
    ] {
        let (server, client) = timeout(TEST_TIMEOUT, async {
            tokio::join!(
                listener.accept(),
                client.connect(address, TcpConfig::plain())
            )
        })
        .await
        .unwrap();
        assert!(server.is_err());
        assert_eq!(client.err().unwrap().kind(), io::ErrorKind::InvalidData);
    }
}

#[tokio::test]
async fn a_stalled_handshake_times_out_and_releases_its_slot() {
    let (server, roots) = server_config();
    let mut listener = listener(server, 1, Duration::from_secs(1)).await;
    let address = listener.local_addr().unwrap();
    let stalled = TcpStream::connect(address).await.unwrap();

    let result = timeout(TEST_TIMEOUT, listener.accept()).await.unwrap();
    assert_eq!(result.err().unwrap().kind(), io::ErrorKind::TimedOut);
    drop(stalled);

    let client = client(roots, SERVICE, None);
    let (server, client) = timeout(TEST_TIMEOUT, async {
        tokio::join!(
            listener.accept(),
            client.connect(address, TcpConfig::plain())
        )
    })
    .await
    .unwrap();
    assert!(server.is_ok());
    assert!(client.is_ok());
}

#[tokio::test]
async fn mutual_tls_requires_the_configured_client_certificate() {
    let (server_cert, server_key) = identity(SERVICE);
    let (client_cert, client_key) = identity("client.example");
    let verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(client_cert.clone())),
        Arc::new(default_provider()),
    )
    .build()
    .unwrap();
    let server = server_config_builder()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![server_cert.clone()], server_key)
        .unwrap();
    let mut listener = listener(Arc::new(server), 2, TEST_TIMEOUT).await;
    let address = listener.local_addr().unwrap();

    let unauthenticated = client(roots(server_cert.clone()), SERVICE, None);
    let (server, _) = timeout(TEST_TIMEOUT, async {
        tokio::join!(
            listener.accept(),
            unauthenticated.connect(address, TcpConfig::plain()),
        )
    })
    .await
    .unwrap();
    assert!(server.is_err());

    let authenticated = client(
        roots(server_cert),
        SERVICE,
        Some(ClientIdentity {
            certificate_chain: vec![client_cert],
            private_key: client_key,
        }),
    );
    let (server, client) = timeout(TEST_TIMEOUT, async {
        tokio::join!(
            listener.accept(),
            authenticated.connect(address, TcpConfig::plain()),
        )
    })
    .await
    .unwrap();
    assert!(server.is_ok());
    assert!(client.is_ok());
}

#[tokio::test]
async fn established_tls_streams_support_framing() {
    let (server_config, roots) = server_config();
    let client_config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let acceptor = TlsAcceptor::from(server_config);
    let connector = TlsConnector::from(Arc::new(client_config));
    let (client_io, server_io) = duplex(16_384);
    let (server_stream, client_stream) = timeout(TEST_TIMEOUT, async {
        tokio::join!(
            acceptor.accept(server_io),
            connector.connect(ServerName::try_from(SERVICE).unwrap(), client_io),
        )
    })
    .await
    .unwrap();
    let mut server = from_established(server_stream.unwrap().into(), TcpConfig::plain()).unwrap();
    let mut client = from_established(client_stream.unwrap().into(), TcpConfig::plain()).unwrap();

    let frame = Bytes::from_static(b"adapted");
    server.try_send(frame.clone(), Policy::Required).unwrap();
    assert_eq!(
        timeout(TEST_TIMEOUT, client.recv()).await.unwrap().unwrap(),
        Some(frame)
    );
}

#[tokio::test]
async fn securing_a_bound_listener_preserves_the_real_peer_and_recovers_after_a_bad_handshake()
-> io::Result<()> {
    let (tls, roots) = server_config();
    let mut service =
        liltwire::Tcp::bind("127.0.0.1:0".parse().unwrap(), TcpConfig::plain()).await?;
    let address = service.local_addr()?;
    service.set_tls(tls, 2.try_into().unwrap(), TEST_TIMEOUT)?;
    assert_eq!(service.local_addr()?, address);
    let plain = TcpStream::connect(address).await?;
    drop(plain);
    assert!(timeout(TEST_TIMEOUT, service.accept()).await?.is_err());
    let client = client(roots, SERVICE, None);
    let (accepted, connected) =
        tokio::try_join!(service.accept_with_addr(), client.connect_stream(address))?;
    assert_eq!(accepted.1, connected.get_ref().0.local_addr()?);
    Ok(())
}
