//! Drive the runner's real listeners against counters and a shared room on loopback.
use super::*;
use liltwire::{Policy, RawUdp, Tcp, UdpConfig};
use liltwire_gateway::{Backend, Config};
use std::fs;

#[allow(dead_code)]
#[path = "../../examples/counter_backend.rs"]
mod counter;

#[test]
fn reject_conflicts_and_missing_identity() {
    let addr = "127.0.0.1:7000".parse().unwrap();
    let mut p = Ports {
        udp: Some(addr),
        ..Default::default()
    };
    p.validate(addr, false).unwrap();
    p.websocket = Some(addr);
    assert!(p.validate(addr, false).is_err());
    p.websocket = None;
    p.quic = Some(addr);
    assert!(p.validate(addr, false).is_err());
    p.udp = None;
    assert!(p.validate(addr, false).is_err());
    p.quic = None;
    p.udp = Some("0.0.0.0:7000".parse().unwrap());
    assert!(p.validate(addr, false).is_err());
}

#[tokio::test]
async fn all_five_keep_counter_across_drain() {
    timeout(Duration::from_secs(45), exercise())
        .await
        .unwrap()
        .unwrap();
}

async fn exercise() -> io::Result<()> {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut backends = std::collections::BTreeMap::new();
    for name in ["blue", "green"] {
        let listener = TcpListener::bind(addr).await?;
        backends.insert(
            name.into(),
            Backend {
                addr: listener.local_addr()?,
                capacity: 10,
            },
        );
        tokio::spawn(counter::run(listener));
    }
    let gateway = Gateway::new(Config {
        service: "test".into(),
        revision: 1,
        target: "blue".into(),
        window_ms: 5000,
        max_pause_ms: 2000,
        parallelism: 5,
        backends,
    })?;
    let identity =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    let dir = std::env::temp_dir().join(format!(
        "liltwire-{}-{}",
        std::process::id(),
        identity.cert.der().len()
    ));
    fs::create_dir(&dir)?;
    let cert = dir.join("cert.pem");
    let key = dir.join("key.pem");
    fs::write(&cert, identity.cert.pem())?;
    fs::write(&key, identity.signing_key.serialize_pem())?;
    let p = Ports {
        websocket: Some(addr),
        udp: Some(addr),
        quic: Some(addr),
        webtransport: Some(addr),
        cert: Some(cert.clone()),
        key: Some(key.clone()),
        origin: None,
    };
    let listeners = Listeners::bind(&p, None, p.validate(addr, false)?).await;
    fs::remove_file(cert)?;
    fs::remove_file(key)?;
    fs::remove_dir(dir)?;
    let listeners = listeners?;
    let ws_addr = listeners.ws.as_ref().unwrap().local_addr()?;
    let udp_addr = listeners.udp.as_ref().unwrap().local_addr()?;
    let quic_addr = listeners.datagrams.quic.as_ref().unwrap().local_addr()?;
    let wt_addr = listeners.datagrams.wt.as_ref().unwrap().local_addr()?;
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let runner = tokio::spawn(listeners.run(gateway.clone(), None, shutdown));
    let tcp = Tcp::bind(addr, TcpConfig::plain()).await?;
    let mut plain = Tcp::connect(tcp.local_addr()?, TcpConfig::plain()).await?;
    let front = tcp.accept().await?;
    let g = gateway.clone();
    tokio::spawn(async move { g.serve_session(front).await });
    let mut roots = rustls::RootCertStore::empty();
    roots.add(identity.cert.der().clone()).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let qe = QuicEndpoint::client(addr, QuicConfig::default())?;
    let mut qc = qe.connect(quic_addr, "localhost", tls.clone()).await?;
    let mut quic = qc.session(TcpConfig::plain()).await?;
    assert!(qc.enable_datagrams().await.is_err());
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let we = wt::Endpoint::client(
        wt::ClientConfig::builder()
            .with_bind_address(addr)
            .with_custom_tls(tls)
            .build(),
    )?;
    let wc = we
        .connect(format!("https://{wt_addr}/"))
        .await
        .map_err(io::Error::other)?;
    let mut web = wt::session(&wc, TcpConfig::plain(), Role::Client).await?;
    let mut ws = websocket::connect(&format!("ws://{ws_addr}/")).await?;
    let mut udp = RawUdp::bind(addr, UdpConfig::default())
        .await?
        .connect(udp_addr)
        .await?;
    let body = Bytes::from_static(b"next");
    for count in 1u64..=2 {
        if count == 2 {
            assert_eq!(gateway.drain("blue", "green").await?, 5);
        }
        let expected = Bytes::copy_from_slice(&count.to_le_bytes());
        for stream in [&mut plain, &mut quic, &mut web] {
            stream.try_send(body.clone(), Policy::Required)?;
            assert_eq!(stream.recv().await?, Some(expected.clone()));
        }
        ws.send(body.clone()).await?;
        assert_eq!(ws.recv().await?, Some(expected.clone()));
        udp.send(&body).await?;
        assert_eq!(udp.recv().await?, expected);
    }
    ws.close().await?;
    drop((quic, qc, web, wc, plain));
    stop.send(()).unwrap();
    while gateway.sessions().len() > 1 {
        tokio::task::yield_now().await;
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    runner.await.unwrap()?;
    assert!(gateway.sessions().is_empty());
    Ok(())
}

#[allow(dead_code)]
#[path = "../../examples/room_backend.rs"]
mod boss;

fn health(body: Bytes) -> u64 {
    assert_eq!(body.len(), 16);
    u64::from_le_bytes(body[8..].try_into().unwrap())
}

#[tokio::test]
async fn tcp_and_websocket_share_a_room_and_ignore_replayed_inputs() {
    timeout(Duration::from_secs(5), async {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let backend = TcpListener::bind(addr).await?;
        let mut settings: crate::Settings =
            toml::from_str(include_str!("../../../../room.toml")).unwrap();
        settings.routes.backends.get_mut("arena").unwrap().addr = backend.local_addr()?;
        let candidate = TcpListener::bind(addr).await?;
        settings.routes.backends.insert(
            "candidate".into(),
            Backend {
                addr: candidate.local_addr()?,
                capacity: 1,
            },
        );
        let candidate = tokio::spawn(counter::run(candidate));
        let gateway = Gateway::with_limits(settings.routes, settings.limits)?;
        let (finish, done) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(boss::run(backend, async {
            done.await.map_err(io::Error::other)
        }));
        settings.transports.websocket = Some(addr);
        let listeners = Listeners::bind(&settings.transports, None, None).await?;
        let ws_addr = listeners.ws.as_ref().unwrap().local_addr()?;
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let runner = tokio::spawn(listeners.run(gateway.clone(), None, shutdown));
        let tcp = Tcp::bind(addr, TcpConfig::plain()).await?;
        let mut first = Tcp::connect(tcp.local_addr()?, TcpConfig::plain()).await?;
        let front = tcp.accept().await?;
        let g = gateway.clone();
        let player = tokio::spawn(async move { g.serve_session(front).await });
        let mut second = websocket::connect(&format!("ws://{ws_addr}/")).await?;
        assert_eq!(health(first.recv().await?.unwrap()), 100);
        assert_eq!(health(second.recv().await?.unwrap()), 100);
        let before = gateway.sessions();
        assert_eq!(
            gateway
                .move_session(before[0].id, 1, "candidate")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::ConnectionRefused
        );
        assert_eq!(before, gateway.sessions());
        assert_eq!(gateway.stats().uncertain_backends, 0);
        candidate.abort();
        let hit = Bytes::copy_from_slice(&1u64.to_le_bytes());
        first.try_send(hit.clone(), Policy::Required)?;
        while health(second.recv().await?.unwrap()) == 100 {}
        first.try_send(hit.clone(), Policy::Required)?;
        second.send(hit).await?;
        while health(second.recv().await?.unwrap()) > 98 {}
        while health(first.recv().await?.unwrap()) > 98 {}
        for _ in 0..3 {
            assert_eq!(health(first.recv().await?.unwrap()), 98);
            assert_eq!(health(second.recv().await?.unwrap()), 98);
        }
        assert_eq!(gateway.stats().active_sessions, 2);
        assert_eq!(gateway.stats().client_messages, 3);
        assert_eq!(gateway.stats().client_bytes, 24);
        gateway.close_admissions();
        stop.send(()).unwrap();
        second.close().await?;
        drop(first);
        runner.await.unwrap()?;
        player.await.unwrap()?;
        finish.send(()).unwrap();
        server.await.unwrap()?;
        assert_eq!(gateway.stats().active_sessions, 0);
        io::Result::Ok(())
    })
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test]
async fn shared_client_ca_guards_quic_and_webtransport() -> io::Result<()> {
    use rustls::pki_types::PrivatePkcs8KeyDer;
    timeout(Duration::from_secs(15), async {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let backend = TcpListener::bind(addr).await?;
        let mut settings: crate::Settings =
            toml::from_str(include_str!("../../../../room.toml")).unwrap();
        settings.routes.backends.get_mut("arena").unwrap().addr = backend.local_addr()?;
        let gateway = Gateway::with_limits(settings.routes, settings.limits)?;
        let backend = tokio::spawn(counter::run(backend));
        let dir = tempfile::tempdir()?;
        let server =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()])
                .unwrap();
        let player = rcgen::generate_simple_self_signed(vec!["player.test".into()]).unwrap();
        let config = ServerTls {
            cert: dir.path().join("server.pem"),
            key: dir.path().join("server.key"),
            client_ca: Some(dir.path().join("player.pem")),
        };
        fs::write(&config.cert, server.cert.pem())?;
        fs::write(&config.key, server.signing_key.serialize_pem())?;
        fs::write(config.client_ca.as_ref().unwrap(), player.cert.pem())?;
        let ports = Ports {
            quic: Some(addr),
            webtransport: Some(addr),
            ..Default::default()
        };
        let listeners = Listeners::bind(&ports, Some(config.build()?.into()), None).await?;
        let handles = listeners.datagrams.clone();
        let quic = listeners.datagrams.quic.as_ref().unwrap().local_addr()?;
        let web = listeners.datagrams.wt.as_ref().unwrap().local_addr()?;
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let runner = tokio::spawn(listeners.run(gateway, None, shutdown));
        let exchange = async |session: &mut liltwire::TcpSession, count: u64| -> io::Result<()> {
            session.try_send(Bytes::from_static(b"next"), Policy::Required)?;
            let reply = session.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
            assert_eq!(reply, count.to_le_bytes()[..]);
            Ok(())
        };
        let policy = |authority: &rcgen::CertifiedKey<rcgen::KeyPair>,
                      identity: Option<&rcgen::CertifiedKey<rcgen::KeyPair>>| {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(authority.cert.der().clone()).unwrap();
            let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots);
            match identity {
                Some(id) => builder
                    .with_client_auth_cert(
                        vec![id.cert.der().clone()],
                        PrivatePkcs8KeyDer::from(id.signing_key.serialize_der()).into(),
                    )
                    .unwrap(),
                None => builder.with_no_client_auth(),
            }
        };
        let connect_quic = async |tls| {
            let ep = QuicEndpoint::client(addr, QuicConfig::default())?;
            let mut conn = ep.connect(quic, "localhost", tls).await?;
            let mut session = conn.session(TcpConfig::plain()).await?;
            exchange(&mut session, 1).await?;
            io::Result::Ok((ep, conn, session))
        };
        let connect_web = async |mut tls: rustls::ClientConfig| {
            tls.alpn_protocols = vec![b"h3".to_vec()];
            let ep = wt::Endpoint::client(
                wt::ClientConfig::builder()
                    .with_bind_address(addr)
                    .with_custom_tls(tls)
                    .build(),
            )?;
            let conn = ep
                .connect(format!("https://{web}/"))
                .await
                .map_err(io::Error::other)?;
            let mut session = wt::session(&conn, TcpConfig::plain(), Role::Client).await?;
            exchange(&mut session, 1).await?;
            io::Result::Ok((ep, conn, session))
        };
        let reject = async |tls: rustls::ClientConfig| {
            assert!(connect_quic(tls.clone()).await.is_err());
            assert!(connect_web(tls).await.is_err());
        };
        reject(policy(&server, None)).await;
        let mut q = connect_quic(policy(&server, Some(&player))).await?;
        let mut w = connect_web(policy(&server, Some(&player))).await?;
        let next = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()])
            .unwrap();
        let replacement = rcgen::generate_simple_self_signed(vec!["new.test".into()]).unwrap();
        fs::write(&config.cert, next.cert.pem())?;
        fs::write(&config.key, next.signing_key.serialize_pem())?;
        fs::write(config.client_ca.as_ref().unwrap(), replacement.cert.pem())?;
        let fresh = config.build()?;
        assert!(q.0.reload_tls(fresh.clone()).is_err());
        handles.reload(&fresh)?;
        exchange(&mut q.2, 2).await?;
        exchange(&mut w.2, 2).await?;
        drop((q, w));
        reject(policy(&server, Some(&replacement))).await;
        reject(policy(&next, Some(&player))).await;
        reject(policy(&next, None)).await;
        connect_quic(policy(&next, Some(&replacement))).await?;
        connect_web(policy(&next, Some(&replacement))).await?;
        stop.send(()).unwrap();
        runner.await??;
        backend.abort();
        Ok(())
    })
    .await?
}
