//! Run a ticketed World and a separate Gateway on ephemeral loopback ports.
//! Both share the local issuer only for this example.
use liltwire_app::{
    adapters::{
        admission::RealmAdmission,
        messaging::{MemoryBus, OnlineDirectoryTargetResolver, PushTarget},
        online::{MemoryOnlineDirectory, OnlineStatsReader},
        state::MemoryReplayStore,
    },
    infrastructure::GatewayAdapters,
    network::{Tcp, TcpConfig},
    prelude::*,
};
use serde::{Deserialize, Serialize};
use std::{io, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

struct Ready;
impl Route for Ready {
    const ID: u16 = 10;
    const NAME: &'static str = "party.ready";
    type Request = ();
    type Response = usize;
}

#[derive(Serialize, Deserialize)]
struct Welcome(u64);
impl Event for Welcome {
    const ID: u16 = 1;
}

impl Module for Ready {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Self, _, _>(|ctx, ()| async move {
            let id = ctx.identity.ok_or(Failure::Denied)?;
            let target = PushTarget::User {
                region_id: id.region_id,
                realm_id: id.realm_id,
                user_id: id.user_id,
            };
            ctx.push_to(&target, &Welcome(ctx.room)).await
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let directory = Arc::new(MemoryOnlineDirectory::new());
    let bus = Arc::new(MemoryBus::new(32)?);
    let resolver = Arc::new(OnlineDirectoryTargetResolver::new(directory.clone()));
    let world = World::ticketed(42, TicketPolicy::default())
        .mount(Ready)?
        .push_transport(bus.clone(), resolver)
        .build(8, Duration::from_secs(30))?;

    let local = ([127, 0, 0, 1], 0).into();
    let mut config = AppConfig {
        listen: local,
        world: local,
        gateway_admin: local,
        world_admin: local,
        capacity: 8,
    };
    let backend = Server::world(&config, world.clone()).await?;
    config.world = backend.local_addr()?;
    let issuer = world.clone();
    let mut adapters = GatewayAdapters::new("gateway-a", move |frame| {
        std::future::ready(issuer.verify_ticket(&frame))
    });
    adapters
        .admission
        .push(Arc::new(RealmAdmission::new([(1, 1)])?));
    adapters.replay = Some(Arc::new(MemoryReplayStore::new()));
    adapters.directory = Some(directory.clone());
    adapters.realm_capacity.insert((1, 1), 8);
    adapters.push = Some(bus);
    let gateway = Server::gateway(&config)
        .await?
        .with_gateway_adapters(adapters)?;
    let address = gateway.local_addr()?;

    let shutdown = CancellationToken::new();
    let stop = || async {
        shutdown.cancelled().await;
        io::Result::Ok(())
    };
    let play = async {
        let ticket = world.issue_login(
            Identity {
                account_id: 11,
                user_id: 7,
                generation: 1,
                region_id: 1,
                realm_id: 1,
            },
            0,
        )?;
        let socket = Tcp::connect(address, TcpConfig::plain()).await?;
        let mut client = Client::login(socket, ticket.as_bytes()).await?;
        let queued = client.call::<Ready>(()).await?;
        let event = tokio::time::timeout(Duration::from_secs(3), client.next_event()).await??;
        let Welcome(room) = event.decode().map_err(io::Error::other)?;
        let stats = directory.stats(1, 1).await?;
        assert_eq!(
            (room, queued, stats.user_count, stats.session_count),
            (42, 1, 1, 1)
        );
        println!(
            "room={room} queued={queued} players={} sessions={}",
            stats.user_count, stats.session_count
        );
        client.logout().await?;
        shutdown.cancel();
        io::Result::Ok(())
    };
    tokio::try_join!(backend.run_until(stop()), gateway.run_until(stop()), play)?;
    assert_eq!(directory.stats(1, 1).await?.session_count, 0);
    Ok(())
}
