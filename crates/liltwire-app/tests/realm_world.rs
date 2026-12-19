use liltwire_app::{
    cluster::{
        Limits,
        realm::{Realm, WorldClient, WorldNode},
    },
    network::{Tcp, TcpConfig},
    prelude::*,
};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::Mutex;

struct Where;
impl Route for Where {
    const ID: u16 = 1;
    const NAME: &'static str = "scope";
    type Request = ();
    type Response = u64;
}
struct Location;
impl Module for Location {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Where, _, _>(|ctx, ()| async move { Ok(ctx.room) })
    }
}

async fn node(directory: &Realm, id: u32) -> io::Result<WorldClient> {
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let socket = listener.accept().await?;
    let directory = directory.clone();
    tokio::spawn(async move { directory.serve_as(socket, id).await });
    WorldClient::register(stream, 7, id).await
}

fn world(authority: &Authority) -> io::Result<World> {
    authority
        .world(|data| {
            if data != b"member" {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok(VerifiedPlayer {
                player: 10,
                last_sequence: 0,
            })
        })
        .mount(Location)?
        .build(10, Duration::from_secs(1))
}

#[tokio::test]
async fn commands_require_the_exact_live_world_and_generation() -> io::Result<()> {
    let directory = Realm::new(
        7,
        Limits::default(),
        [1, 2].map(|id| WorldNode {
            id,
            capacity: 1,
            backend: format!("world-{id}"),
        }),
    )?;
    let first = Arc::new(Mutex::new(node(&directory, 1).await?));
    let second = Arc::new(Mutex::new(node(&directory, 2).await?));
    let original = first.lock().await.assign(8).await?;
    let owner = Authority::new(first.clone(), original.clone());
    let wrong = world(&Authority::new(second.clone(), original.clone()))?;
    assert!(wrong.start().await.is_err());
    let service = world(&owner)?;
    service.start().await?;
    let mut player = service.local_client(b"member").await?;
    assert_eq!(player.call::<Where>(()).await?, (7u64 << 32) | 8);
    let moving = first.lock().await.prepare(&original, 2).await?;
    assert_eq!(
        player
            .call::<Where>(())
            .await
            .unwrap_err()
            .get_ref()
            .unwrap()
            .downcast_ref(),
        Some(&Failure::Busy)
    );
    // The test module is stateless. Stateful games must transfer and verify their checkpoint here.
    second.lock().await.client_mut().ready(moving).await?;
    first.lock().await.client_mut().commit(moving).await?;
    let destination = second.lock().await.lookup(8).await?;
    assert!(destination.epoch > original.epoch);
    assert_eq!(
        player
            .call::<Where>(())
            .await
            .unwrap_err()
            .get_ref()
            .unwrap()
            .downcast_ref(),
        Some(&Failure::Stale)
    );
    assert!(owner.maintain(Duration::from_secs(1)).await.is_err());
    player.logout().await?;
    service.stop().await?;
    let active = world(&Authority::new(second, destination))?;
    active.start().await?;
    let mut player = active.local_client(b"member").await?;
    assert_eq!(player.call::<Where>(()).await?, (7u64 << 32) | 8);
    player.logout().await?;
    active.stop().await
}

#[tokio::test]
async fn ticketed_scope_and_gateway_placement_do_not_replace_the_room_epoch_check() -> io::Result<()>
{
    use liltwire_app::gateway::{
        Backend, Config, Gateway, GatewayLimits, Placement, discovery::Discovery, routing::RouteKey,
    };
    let deadline = Duration::from_secs(5);
    let directory = Realm::new(
        7,
        Limits::default(),
        [1, 2].map(|id| WorldNode {
            id,
            capacity: 1,
            backend: format!("world-{id}"),
        }),
    )?;
    let first = Arc::new(Mutex::new(node(&directory, 1).await?));
    let mut second = node(&directory, 2).await?;
    let assignment = first.lock().await.assign(8).await?;
    let owner = Authority::new(first.clone(), assignment.clone());
    assert!(owner.ticketed_world(TicketPolicy::default()).is_err());
    let service = owner
        .ticketed_world(TicketPolicy {
            realm_id: 7,
            ..Default::default()
        })?
        .mount(Location)?
        .build(1, deadline)?;
    service.start().await?;
    let identity = Identity {
        account_id: 41,
        region_id: 1,
        realm_id: 7,
        user_id: 10,
        generation: 9,
    };
    assert!(
        service
            .issue_login(
                Identity {
                    realm_id: 6,
                    ..identity
                },
                0
            )
            .is_err()
    );
    let ticket = service.issue_login(identity, 11)?;
    let key = RouteKey {
        region_id: identity.region_id,
        realm_id: identity.realm_id,
        route: Where::ID,
    };
    let backend = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let revision = 73;
    let name = assignment.backend.clone();
    let gateway = Gateway::with_routes(
        Config {
            service: "location".into(),
            revision,
            target: name.clone(),
            backends: [(
                name.clone(),
                Backend {
                    addr: backend.local_addr()?,
                    capacity: 1,
                },
            )]
            .into(),
            window_ms: 5_000,
            max_pause_ms: 500,
            parallelism: 1,
        },
        GatewayLimits::default(),
        Discovery {
            healthy: [name.clone()].into(),
            failure_threshold: 2,
            cooldown_ms: 100,
        },
        [(key, [name].into())].into(),
    )?;
    let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
    let link = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
    let front = listener.accept().await?;
    let world = async { service.serve_backend(backend.accept().await?).await };
    let relay = gateway.serve_session_for(
        front,
        key,
        Some(Placement {
            revision,
            backend: &assignment.backend,
        }),
    );
    let play = async {
        let mut client = Client::login(link, ticket.as_bytes()).await?;
        assert_eq!(client.call::<Where>(()).await?, assignment.owner().room);
        assert_eq!(client.sequence(), 12);
        let moving = first.lock().await.prepare(&assignment, 2).await?;
        second.client_mut().ready(moving).await?;
        first.lock().await.client_mut().commit(moving).await?;
        assert_eq!(
            client
                .call::<Where>(())
                .await
                .unwrap_err()
                .get_ref()
                .unwrap()
                .downcast_ref(),
            Some(&Failure::Stale)
        );
        client.logout().await
    };
    tokio::time::timeout(deadline, async { tokio::try_join!(play, relay, world) }).await??;
    service.stop().await
}
