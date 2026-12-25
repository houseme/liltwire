//! Separate certificate authorities for players, World ingress and diagnostics.
use liltwire_app::{
    gateway::tls::{ClientTls, ServerTls},
    network::{Tcp, TcpConfig, tls::TlsClient},
    prelude::*,
};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair,
};
use std::{fs, io, net::SocketAddr, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(6);

fn pair(dir: &Path, name: &str) -> (ServerTls, ClientTls) {
    let mut root = CertificateParams::default();
    root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    root.distinguished_name
        .push(DnType::CommonName, format!("{name} CA"));
    let ca = CertifiedIssuer::self_signed(root, KeyPair::generate().unwrap()).unwrap();
    let trust = dir.join(format!("{name}.ca"));
    fs::write(&trust, ca.pem()).unwrap();
    let leaf = |label: &str, purpose| {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![name.into()]).unwrap();
        params.extended_key_usages = vec![purpose];
        let cert = params.signed_by(&key, &ca).unwrap();
        let chain = dir.join(format!("{name}-{label}.pem"));
        let private = dir.join(format!("{name}-{label}.key"));
        fs::write(&chain, cert.pem()).unwrap();
        fs::write(&private, key.serialize_pem()).unwrap();
        (chain, private)
    };
    let (cert, key) = leaf("server", ExtendedKeyUsagePurpose::ServerAuth);
    let (client, private) = leaf("client", ExtendedKeyUsagePurpose::ClientAuth);
    (
        ServerTls {
            cert,
            key,
            client_ca: Some(trust.clone()),
        },
        ClientTls {
            ca: trust,
            server_name: name.into(),
            cert: Some(client),
            key: Some(private),
        },
    )
}

fn config() -> AppConfig {
    let local = "127.0.0.1:0".parse().unwrap();
    AppConfig {
        listen: local,
        world: local,
        gateway_admin: local,
        world_admin: local,
        capacity: 8,
    }
}

struct Echo;
impl Route for Echo {
    const ID: u16 = 1;
    const NAME: &'static str = "echo";
    type Request = u32;
    type Response = u32;
}
impl Module for Echo {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Echo, _, _>(|_, x| async move { Ok(x) })
    }
}
fn world() -> io::Result<World> {
    World::builder(3, |key| {
        if key == b"test" {
            Ok(VerifiedPlayer {
                player: 5,
                last_sequence: 0,
            })
        } else {
            Err(io::ErrorKind::PermissionDenied.into())
        }
    })
    .mount(Echo)?
    .build(8, LIMIT)
}
fn start(server: Server) -> (oneshot::Sender<()>, tokio::task::JoinHandle<io::Result<()>>) {
    let (stop, rx) = oneshot::channel();
    (
        stop,
        tokio::spawn(server.run_until(async move { rx.await.map_err(io::Error::other) })),
    )
}
async fn request(tls: &TlsClient, address: SocketAddr, path: &str) -> io::Result<String> {
    let mut stream = tls.connect_stream(address).await?;
    stream
        .write_all(
            format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut data = String::new();
    stream.read_to_string(&mut data).await?;
    Ok(data)
}
async fn login(tls: &ClientTls, address: SocketAddr) -> io::Result<Client> {
    let link = tls.build()?.connect(address, TcpConfig::plain()).await?;
    Client::login(link, b"test").await
}

#[tokio::test]
async fn split_mutual_tls_requires_each_identity_and_protects_probes_and_admin() -> io::Result<()> {
    timeout(Duration::from_secs(15), async {
        let tmp = tempfile::tempdir()?;
        let (front, player) = pair(tmp.path(), "gateway.test");
        let (world_tls, upstream) = pair(tmp.path(), "world.test");
        let (admin, operator) = pair(tmp.path(), "admin.test");
        let mut cfg = config();
        let backend = Server::world(&cfg, world()?).await?.with_tls(&world_tls)?;
        cfg.world = backend.local_addr()?;
        let (stop_world, world_task) = start(backend);
        let gateway = Server::gateway(&cfg)
            .await?
            .with_tls(&front)?
            .with_backend_tls(upstream.build()?)?
            .with_admin_tls(&admin)?;
        let address = gateway.local_addr()?;
        let diagnostics = gateway.admin_addr()?;
        let (stop_gateway, gateway_task) = start(gateway);
        let reader = operator.build()?;
        loop {
            if request(&reader, diagnostics, "readyz")
                .await?
                .starts_with("HTTP/1.1 204")
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        let no_cert = ClientTls {
            cert: None,
            key: None,
            ..player.clone()
        };
        assert!(login(&no_cert, address).await.is_err());
        let wrong = ClientTls {
            cert: upstream.cert.clone(),
            key: upstream.key.clone(),
            ..player.clone()
        };
        assert!(login(&wrong, address).await.is_err());
        let anonymous = ClientTls {
            cert: None,
            key: None,
            ..operator.clone()
        }
        .build()?;
        assert!(
            !request(&anonymous, diagnostics, "metrics")
                .await
                .is_ok_and(|s| s.contains("200 OK"))
        );
        let plain = Tcp::connect(address, TcpConfig::plain()).await?;
        assert!(Client::login(plain, b"test").await.is_err());
        let mut c = login(&player, address).await?;
        assert_eq!(c.call::<Echo>(42).await?, 42);
        let mut resumed = Client::resume(
            player.build()?.connect(address, TcpConfig::plain()).await?,
            c.disconnect(),
        )
        .await?;
        assert_eq!(resumed.call::<Echo>(7).await?, 7);
        resumed.logout().await?;
        assert!(
            request(&reader, diagnostics, "metrics")
                .await?
                .contains("liltwire_gateway_")
        );
        stop_gateway.send(()).unwrap();
        gateway_task.await??;
        // A gateway without its own certificate cannot mark this World ready.
        let wrong = ClientTls {
            cert: None,
            key: None,
            ..upstream
        };
        let gateway = Server::gateway(&cfg)
            .await?
            .with_tls(&front)?
            .with_backend_tls(wrong.build()?)?
            .with_admin_tls(&admin)?;
        let address = gateway.local_addr()?;
        let diagnostics = gateway.admin_addr()?;
        let (stop, task) = start(gateway);
        assert!(login(&player, address).await.is_err());
        assert!(
            request(&reader, diagnostics, "readyz")
                .await?
                .starts_with("HTTP/1.1 503")
        );
        stop.send(()).unwrap();
        task.await??;
        stop_world.send(()).unwrap();
        world_task.await??;
        io::Result::Ok(())
    })
    .await?
}

#[tokio::test]
async fn server_only_tls_still_requires_game_credentials() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let (mut server, mut client) = pair(tmp.path(), "mono.test");
    server.client_ca = None;
    client.key = None;
    client.cert = None;
    assert!(
        Server::monolith(&config(), world()?)
            .await?
            .with_admin_tls(&server)
            .is_err()
    );
    let service = Server::monolith(&config(), world()?)
        .await?
        .with_tls(&server)?;
    let addr = service.local_addr()?;
    let (stop, task) = start(service);
    let stream = client.build()?.connect(addr, TcpConfig::plain()).await?;
    assert!(Client::login(stream, b"wrong").await.is_err());
    let mut c = login(&client, addr).await?;
    assert_eq!(c.call::<Echo>(12).await?, 12);
    c.logout().await?;
    stop.send(()).unwrap();
    timeout(LIMIT, task).await???;
    Ok(())
}

#[cfg(all(feature = "adapters", feature = "profile", feature = "fjall"))]
#[tokio::test]
async fn two_mtls_gateways_reject_revoked_tickets_across_an_offline_world_restart() -> io::Result<()>
{
    use liltwire_app::{
        adapters::state::MutableAccountVersionStore,
        infrastructure::{AccountFloors, GatewayAdapters},
        profile::Store,
        storage::Database,
    };
    use std::sync::Arc;

    timeout(Duration::from_secs(15), async {
        let tmp = tempfile::tempdir()?;
        let (front, player) = pair(tmp.path(), "gateway.test");
        let (world_tls, upstream) = pair(tmp.path(), "world.test");
        let player = player.build()?;
        let dial = |addr: SocketAddr| player.connect(addr, TcpConfig::plain());
        let open = async || {
            let db = Database::fjall(tmp.path().join("floors"), "auth", Default::default()).await?;
            io::Result::Ok(Arc::new(AccountFloors::new(Store::database(db))))
        };
        let launch = async |room: u64, floors: Arc<AccountFloors>| {
            let world = World::ticketed(room, TicketPolicy::default())
                .account_versions(floors.clone())?
                .mount(Echo)?
                .build(4, LIMIT)?;
            let mut cfg = config();
            let backend = Server::world(&cfg, world.clone())
                .await?
                .with_tls(&world_tls)?;
            cfg.world = backend.local_addr()?;
            let issuer = world.clone();
            let mut adapters = GatewayAdapters::new(&format!("edge-{room}"), move |frame| {
                std::future::ready(issuer.verify_ticket(&frame))
            });
            adapters.versions = Some(floors);
            let gateway = Server::gateway(&cfg)
                .await?
                .with_tls(&front)?
                .with_backend_tls(upstream.build()?)?
                .with_gateway_adapters(adapters)?;
            io::Result::Ok((
                world,
                gateway.local_addr()?,
                [start(gateway), start(backend)],
            ))
        };
        let identity = |generation| Identity {
            region_id: 1,
            realm_id: 1,
            account_id: 9,
            user_id: 3,
            generation,
        };
        let old = {
            let floors = open().await?;
            let (one, addr, live) = launch(1, floors.clone()).await?;
            let (two, other, retiring) = launch(2, floors.clone()).await?;
            let first = one.issue_checked(identity(2), 0).await?;
            let second = two.issue_checked(identity(2), 0).await?;
            let mut a = Client::login(dial(addr).await?, first.as_bytes()).await?;
            let mut b = Client::login(dial(other).await?, second.as_bytes()).await?;
            assert_eq!(a.call::<Echo>(1).await?, 1);
            assert_eq!(b.call::<Echo>(2).await?, 2);
            b.logout().await?;
            let old = two.issue_checked(identity(2), 0).await?;
            for (stop, task) in retiring {
                stop.send(()).unwrap();
                task.await??;
            }
            assert_eq!(floors.raise(9, 3).await?, 3);
            assert!(a.call::<Echo>(3).await.is_err());
            assert!(
                Client::resume(dial(addr).await?, a.disconnect())
                    .await
                    .is_err()
            );
            for (stop, task) in live {
                stop.send(()).unwrap();
                task.await??;
            }
            old
        };
        // Every issuer and the shared store are reopened after the revocation.
        let (issuer, addr, services) = launch(2, open().await?).await?;
        assert!(issuer.issue_checked(identity(2), 0).await.is_err());
        assert!(
            Client::login(dial(addr).await?, old.as_bytes())
                .await
                .is_err()
        );
        let fresh = issuer.issue_checked(identity(3), 0).await?;
        let mut c = Client::login(dial(addr).await?, fresh.as_bytes()).await?;
        assert_eq!(c.call::<Echo>(4).await?, 4);
        c.logout().await?;
        for (stop, task) in services {
            stop.send(()).unwrap();
            task.await??;
        }
        Ok(())
    })
    .await?
}
