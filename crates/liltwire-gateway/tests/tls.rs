//! Validate file-based TLS before a listener starts admitting traffic.
use liltwire_gateway::tls::{ClientTls, ServerTls};
use std::{fs, io};

#[test]
fn pem_files_are_relative_to_the_profile_and_invalid_identities_fail_closed() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let cert = rcgen::generate_simple_self_signed(vec!["world.test".into()]).unwrap();
    fs::write(root.join("cert.pem"), cert.cert.pem())?;
    fs::write(root.join("key.pem"), cert.signing_key.serialize_pem())?;
    fs::write(
        root.join("server.toml"),
        "cert='cert.pem'\nkey='key.pem'\nclient_ca='cert.pem'",
    )?;
    let config = ServerTls::load(root.join("server.toml"))?;
    config.build()?;
    let client = root.join("client.toml");
    fs::write(
        &client,
        "ca='cert.pem'\nserver_name='world.test'\ncert='cert.pem'\nkey='key.pem'",
    )?;
    ClientTls::load(&client)?.build()?;
    let wrong = rcgen::generate_simple_self_signed(vec!["wrong.test".into()]).unwrap();
    fs::write(root.join("key.pem"), wrong.signing_key.serialize_pem())?;
    assert!(config.build().is_err());
    assert!(ClientTls::load(&client)?.build().is_err());
    for invalid in [
        "cert='cert.pem'",
        "key='key.pem'",
        "cert='cert.pem'\nkey='missing.pem'",
    ] {
        fs::write(
            &client,
            format!("ca='cert.pem'\nserver_name='world.test'\n{invalid}"),
        )?;
        assert!(ClientTls::load(&client)?.build().is_err());
    }
    fs::write(
        &client,
        "ca='cert.pem'\nserver_name='world.test'\nignore_errors=true",
    )?;
    assert!(ClientTls::load(&client).is_err());
    fs::write(&client, "ca='cert.pem'\nserver_name='bad name'")?;
    assert!(ClientTls::load(&client)?.build().is_err());
    fs::write(&client, "ca='empty.pem'\nserver_name='world.test'")?;
    fs::write(root.join("empty.pem"), "")?;
    assert!(ClientTls::load(&client)?.build().is_err());
    fs::write(
        root.join("key.pem"),
        cert.signing_key.serialize_pem().repeat(2),
    )?;
    assert!(config.build().is_err());
    Ok(())
}

use liltwire::{Policy, TcpConfig, tls::TlsListener};
use liltwire_gateway::wire::Message;
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

fn pem(dir: &Path, label: &str) -> io::Result<()> {
    let id = rcgen::generate_simple_self_signed(vec![format!("{label}.test")]).unwrap();
    fs::write(dir.join(format!("{label}.pem")), id.cert.pem())?;
    fs::write(
        dir.join(format!("{label}.key")),
        id.signing_key.serialize_pem(),
    )
}

fn tcp_client(root: &Path, server: &str, client: &str) -> ClientTls {
    ClientTls {
        ca: root.join(format!("{server}.pem")),
        server_name: format!("{server}.test"),
        cert: Some(root.join(format!("{client}.pem"))),
        key: Some(root.join(format!("{client}.key"))),
    }
}

#[test]
fn check_refuses_ambiguous_or_incomplete_transport_configs() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    pem(root, "edge")?;
    let path = root.join("gateway.toml");
    let check = |input: &str| -> io::Result<bool> {
        fs::write(&path, input)?;
        Ok(
            std::process::Command::new(env!("CARGO_BIN_EXE_liltwire-gateway"))
                .arg("check")
                .arg(&path)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()?
                .success(),
        )
    };
    let base = include_str!("../../../room.toml");
    let tls = "[tls]\ncert='edge.pem'\nkey='edge.key'\n";
    assert!(check(&format!("{base}\n{tls}"))?);
    for bad in [
        "[tls]\ncert='edge.pem'",
        "[tls]\ncert='edge.pem'\nkey='edge.key'\nclient_ca='missing.pem'",
        "[backend_tls]\nca='edge.pem'\nserver_name='world.test'\ncert='edge.pem'",
        "[backend_tls]\nca='edge.pem'\nserver_name='world.test'\ninsecure=true",
        "[admin_tls]\ncert='edge.pem'\nkey='edge.key'\nclient_ca='edge.pem'",
    ] {
        assert!(!check(&format!("{base}\n{bad}"))?, "{bad}");
    }
    assert!(!check(&format!(
        "metrics='127.0.0.1:7999'\n{base}\n[admin_tls]\ncert='edge.pem'\nkey='edge.key'"
    ))?);
    let raw = base.replace("[transports]", "[transports]\nudp='127.0.0.1:9111'");
    assert!(!check(&format!("{raw}\n{tls}"))?);
    let public = base.replace("127.0.0.1:7100", "0.0.0.0:7100");
    assert!(!check(&public)?);
    assert!(check(&format!("{public}\n{tls}"))?);
    let remote = base.replace("127.0.0.1:7101", "192.0.2.1:7101");
    assert!(!check(&format!("{remote}\n{tls}"))?);
    let upstream = "[backend_tls]\nca='edge.pem'\nserver_name='world.test'";
    assert!(check(&format!("{remote}\n{upstream}"))?);
    assert!(!check(&format!("{public}\n{upstream}"))?);
    assert!(!check(&format!(
        "metrics='127.0.0.1:7100'\n{public}\n{tls}"
    ))?);
    assert!(!check(&format!(
        "{base}\n{tls}\n[tls.client_ca]\npath='edge.pem'"
    ))?);
    let legacy = base.replace(
        "[transports]",
        "[transports]\ncert='edge.pem'\nkey='edge.key'",
    );
    assert!(!check(&format!("{legacy}\n{tls}"))?);
    Ok(())
}

#[tokio::test]
async fn standalone_gateway_terminates_mutual_tls_and_wss_and_dials_mtls() -> io::Result<()> {
    timeout(Duration::from_secs(15), async {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        for name in ["edge", "player", "world", "gateway", "admin", "operator"] {
            pem(root, name)?;
        }
        let world = ServerTls {
            cert: root.join("world.pem"),
            key: root.join("world.key"),
            client_ca: Some(root.join("gateway.pem")),
        };
        let mut backend = TlsListener::bind(
            "127.0.0.1:0",
            world.build()?.into(),
            TcpConfig::plain(),
            4.try_into().unwrap(),
            Duration::from_secs(2),
        )
        .await?;
        let target = backend.local_addr()?;
        let echo = tokio::spawn(async move {
            for replies in [2, 1, 1] {
                let mut link = backend.accept().await?;
                assert!(matches!(
                    Message::decode(link.recv().await?.unwrap())?,
                    Message::Attach { .. }
                ));
                link.try_send(Message::Attached.encode()?, Policy::Required)?;
                for _ in 0..replies {
                    let msg = Message::decode(link.recv().await?.unwrap())?;
                    assert!(matches!(msg, Message::Data(_)));
                    link.try_send(msg.encode()?, Policy::Required)?;
                }
                let _ = link.recv().await;
            }
            io::Result::Ok(())
        });
        let main = TcpListener::bind("127.0.0.1:0").await?;
        let ws = TcpListener::bind("127.0.0.1:0").await?;
        let admin = TcpListener::bind("127.0.0.1:0").await?;
        let (addr, wss, metrics) = (main.local_addr()?, ws.local_addr()?, admin.local_addr()?);
        let path = root.join("gateway.toml");
        fs::write(
            &path,
            format!(
                r#"listen="{addr}"
metrics="{metrics}"
[tls]
cert="edge.pem"
key="edge.key"
client_ca="player.pem"
[backend_tls]
ca="world.pem"
server_name="world.test"
cert="gateway.pem"
key="gateway.key"
[admin_tls]
cert="admin.pem"
key="admin.key"
client_ca="operator.pem"
[transports]
websocket="{wss}"
quic="127.0.0.1:0"
webtransport="127.0.0.1:0"
origin="https://game.test"
[routes]
service="game"
revision=1
target="world"
window_ms=3000
max_pause_ms=500
parallelism=1
[routes.backends.world]
addr="{target}"
capacity=8
"#
            ),
        )?;
        drop((main, ws, admin));
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_liltwire-gateway"))
            .arg("serve")
            .arg(&path)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        while TcpStream::connect(addr).await.is_err() {
            assert!(child.try_wait()?.is_none(), "gateway failed to start");
            sleep(Duration::from_millis(15)).await;
        }
        use tokio::io::AsyncBufReadExt;
        let mut diagnostics = tokio::io::BufReader::new(child.stderr.take().unwrap()).lines();
        let mut input = child.stdin.take().unwrap();
        let mut reload = async || -> io::Result<()> {
            input.write_all(b"reload-tls\nstats\n").await?;
            while let Some(line) = diagnostics.next_line().await? {
                if line.contains("GatewayStats") {
                    return Ok(());
                }
            }
            Err(io::ErrorKind::UnexpectedEof.into())
        };
        let reader = tcp_client(root, "admin", "operator").build()?;
        let mut request = reader.connect_stream(metrics).await?;
        request
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut reply = String::new();
        request.read_to_string(&mut reply).await?;
        assert!(reply.starts_with("HTTP/1.1 204"));
        let client = tcp_client(root, "edge", "player").build()?;
        // A partial update must leave the old client trust and server key active.
        let old_cert = fs::read(root.join("edge.pem"))?;
        let replacement = rcgen::generate_simple_self_signed(vec!["edge.test".into()]).unwrap();
        fs::write(root.join("edge.pem"), replacement.cert.pem())?;
        reload().await?;
        let mut link = client.connect(addr, TcpConfig::plain()).await?;
        link.try_send(bytes::Bytes::from_static(b"framed"), Policy::Required)?;
        assert_eq!(link.recv().await?.unwrap(), b"framed"[..]);
        fs::write(
            root.join("edge.key"),
            replacement.signing_key.serialize_pem(),
        )?;
        reload().await?;
        // The admitted connection survives. New dials must see the replacement.
        link.try_send(bytes::Bytes::from_static(b"existing"), Policy::Required)?;
        assert_eq!(link.recv().await?.unwrap(), b"existing"[..]);
        drop(link);
        fs::write(root.join("previous.pem"), old_cert)?;
        let previous = ClientTls {
            ca: root.join("previous.pem"),
            ..tcp_client(root, "edge", "player")
        }
        .build()?;
        assert!(previous.connect_stream(addr).await.is_err());
        let client = tcp_client(root, "edge", "player").build()?;
        let mut new_link = client.connect(addr, TcpConfig::plain()).await?;
        new_link.try_send(bytes::Bytes::from_static(b"rotated"), Policy::Required)?;
        assert_eq!(new_link.recv().await?.unwrap(), b"rotated"[..]);
        drop(new_link);
        let url = format!("wss://{wss}/");
        let ws = liltwire::websocket::WebSocketConfig::default();
        for invalid in [
            "wss://localhost:0/",
            "wss://localhost:70000/",
            "wss://localhost:bad/",
        ] {
            assert_eq!(
                ws.connect_tls(invalid, &client, None)
                    .await
                    .err()
                    .unwrap()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
        }
        let anonymous = ClientTls {
            cert: None,
            key: None,
            ..tcp_client(root, "edge", "player")
        }
        .build()?;
        assert!(
            ws.connect_tls(&url, &anonymous, Some("https://game.test"))
                .await
                .is_err()
        );
        let wrong = tcp_client(root, "edge", "operator").build()?;
        assert!(
            ws.connect_tls(&url, &wrong, Some("https://game.test"))
                .await
                .is_err()
        );
        assert!(
            ws.connect_tls(&format!("ws://{wss}/"), &client, None)
                .await
                .is_err()
        );
        assert!(
            ws.connect_tls(&url, &client, Some("https://different.test"))
                .await
                .is_err()
        );
        let mut socket = ws
            .connect_tls(&url, &client, Some("https://game.test"))
            .await?;
        socket.send(bytes::Bytes::from_static(b"secure")).await?;
        assert_eq!(socket.recv().await?.unwrap(), b"secure"[..]);
        socket.close().await?;
        echo.await??;
        child.kill().await?;
        io::Result::Ok(())
    })
    .await?
}

#[tokio::test]
async fn mutual_tls_covers_watch_reserve_migration_and_release() -> io::Result<()> {
    use bytes::Bytes;
    use liltwire::TcpSession;
    use liltwire_gateway::{Backend, Config, Gateway};
    async fn receive(link: &mut TcpSession) -> io::Result<Message> {
        Message::decode(link.recv().await?.ok_or(io::ErrorKind::UnexpectedEof)?)
    }
    fn send(link: &mut TcpSession, message: Message) -> io::Result<()> {
        link.try_send(message.encode()?, Policy::Required)?;
        Ok(())
    }
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        for name in ["world", "gateway", "edge", "player"] {
            pem(root, name)?;
        }
        let server = |name: &str, ca: &str| ServerTls {
            cert: root.join(format!("{name}.pem")),
            key: root.join(format!("{name}.key")),
            client_ca: Some(root.join(format!("{ca}.pem"))),
        };
        let bind = async |name: &str, ca: &str| {
            TlsListener::bind(
                "127.0.0.1:0",
                server(name, ca).build()?.into(),
                TcpConfig::plain(),
                4.try_into().unwrap(),
                Duration::from_secs(3),
            )
            .await
        };
        let mut blue = bind("world", "gateway").await?;
        let mut green = bind("world", "gateway").await?;
        let mut front = bind("edge", "player").await?;
        let g = Gateway::new(Config {
            service: "game".into(),
            revision: 1,
            target: "blue".into(),
            window_ms: 5000,
            max_pause_ms: 2000,
            parallelism: 1,
            backends: [
                (
                    "blue".into(),
                    Backend {
                        addr: blue.local_addr()?,
                        capacity: 2,
                    },
                ),
                (
                    "green".into(),
                    Backend {
                        addr: green.local_addr()?,
                        capacity: 2,
                    },
                ),
            ]
            .into(),
        })?;
        g.set_backend_tls(tcp_client(root, "world", "gateway").build()?);
        let client = tcp_client(root, "edge", "player").build()?;
        let (mut player, link) = tokio::try_join!(
            client.connect(front.local_addr()?, TcpConfig::plain()),
            front.accept()
        )?;
        let service = g.clone();
        let worker = tokio::spawn(async move { service.serve_session(link).await });
        let mut source = blue.accept().await?;
        let Message::Attach { id, epoch } = receive(&mut source).await? else {
            panic!("expected attach")
        };
        send(&mut source, Message::Attached)?;
        let controller = g.clone();
        let movement = tokio::spawn(async move { controller.watch_backend("blue", "green").await });
        let mut control = blue.accept().await?;
        assert_eq!(receive(&mut control).await?, Message::Watch);
        send(&mut control, Message::Drain)?;
        let mut target = green.accept().await?;
        assert_eq!(
            receive(&mut target).await?,
            Message::Reserve {
                id,
                epoch: epoch + 1
            }
        );
        send(&mut target, Message::Ready)?;
        assert_eq!(receive(&mut source).await?, Message::Freeze);
        let state = Bytes::from_static(b"room");
        send(&mut source, Message::Snapshot(state.clone()))?;
        assert_eq!(receive(&mut target).await?, Message::Restore(state.clone()));
        send(&mut target, Message::Restored)?;
        assert_eq!(receive(&mut target).await?, Message::Activate);
        send(&mut target, Message::Active)?;
        assert_eq!(receive(&mut source).await?, Message::Release);
        send(&mut source, Message::Released)?;
        assert_eq!(receive(&mut control).await?, Message::SafeToStop);
        send(&mut control, Message::StopAccepted)?;
        assert_eq!(movement.await??, 1);
        player.try_send(state.clone(), Policy::Required)?;
        let forward = receive(&mut target).await?;
        assert_eq!(forward, Message::Data(state.clone()));
        send(&mut target, forward)?;
        assert_eq!(player.recv().await?, Some(state));
        player
            .drain_until(tokio::time::Instant::now() + Duration::from_secs(2))
            .await?;
        worker.await??;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn client_certificate_binds_cluster_registration_to_roster() -> io::Result<()> {
    use liltwire_cluster::{Client, Coordinator};
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    timeout(Duration::from_secs(5), async {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        pem(root, "cluster")?;
        pem(root, "node")?;
        let mut policy = ServerTls {
            cert: root.join("cluster.pem"),
            key: root.join("cluster.key"),
            client_ca: Some(root.join("node.pem")),
        };
        let leaf = CertificateDer::from_pem_file(root.join("node.pem")).unwrap();
        let bind = async |policy: &ServerTls| {
            TlsListener::bind(
                "127.0.0.1:0",
                policy.build()?.into(),
                TcpConfig::plain(),
                2.try_into().unwrap(),
                Duration::from_secs(2),
            )
            .await
        };
        let mut listener = bind(&policy).await?;
        let client = tcp_client(root, "cluster", "node").build()?;
        let addr = listener.local_addr()?;
        let directory = Coordinator::new(Default::default())?;
        for claimed in [8, 7] {
            let (session, (incoming, _, verified)) = tokio::try_join!(
                client.connect(addr, TcpConfig::plain()),
                listener.accept_authenticated(|der| (der == leaf.as_ref())
                    .then_some(7)
                    .ok_or(io::ErrorKind::PermissionDenied.into())),
            )?;
            let service = directory.clone();
            let task = tokio::spawn(async move { service.serve_as(incoming, verified).await });
            let result = Client::register(session, claimed, 1).await;
            if claimed == 7 {
                assert_eq!(result?.assign(1).await?.node, 7);
                task.abort();
            } else {
                assert_eq!(
                    result.err().unwrap().kind(),
                    io::ErrorKind::PermissionDenied
                );
                task.await??;
            }
        }
        let (denied, _) = tokio::join!(
            listener.accept_authenticated::<u64>(|_| Err(io::ErrorKind::PermissionDenied.into())),
            client.connect(addr, TcpConfig::plain()),
        );
        assert_eq!(
            denied.err().unwrap().kind(),
            io::ErrorKind::PermissionDenied
        );
        policy.client_ca = None;
        let mut unauthenticated = bind(&policy).await?;
        let addr = unauthenticated.local_addr()?;
        let (missing, _) = tokio::join!(
            unauthenticated.accept_authenticated::<u64>(|_| panic!("missing client certificate")),
            client.connect(addr, TcpConfig::plain()),
        );
        assert_eq!(
            missing.err().unwrap().kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    })
    .await?
}
