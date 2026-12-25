#![cfg(feature = "adapters")]

use liltwire_app::{
    adapters::state::MemoryReplayStore,
    gateway::{Backend, Config, discovery::Discovery, routing::RouteKey},
    infrastructure::GatewayAdapters,
    network::{Tcp, TcpConfig},
    prelude::*,
    providers::DiscoverySnapshot,
};
use std::{io, sync::Arc, time::Duration};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

struct Profile;
impl Route for Profile {
    const ID: u16 = 25;
    const NAME: &'static str = "profile";
    type Request = ();
    type Response = (u64, Identity);
}
impl Module for Profile {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Self, _, _>(|ctx, ()| async move {
            Ok((ctx.room, ctx.identity.ok_or(Failure::Denied)?))
        })
    }
}

const WAIT: Duration = Duration::from_secs(5);
fn id(realm_id: u32) -> Identity {
    Identity {
        region_id: 7,
        realm_id,
        user_id: 5,
        account_id: 6,
        generation: 2,
    }
}
fn world(realm_id: u32) -> io::Result<World> {
    World::ticketed(
        100 + u64::from(realm_id),
        TicketPolicy {
            region_id: 7,
            realm_id,
            ..Default::default()
        },
    )
    .mount(Profile)?
    .build(2, WAIT)
}

#[tokio::test(start_paused = true)]
async fn ticket_inspection_cannot_consume_extend_or_repurpose_a_grant() -> io::Result<()> {
    let world = world(1)?;
    let ticket = world.issue_login(id(1), 4)?;
    let mut login = vec![1];
    login.extend_from_slice(ticket.as_bytes());
    let a = world.verify_ticket(&login)?;
    assert_eq!(a.identity, id(1));
    assert_eq!(
        a.ticket.as_ref().unwrap().0,
        world.verify_ticket(&login)?.ticket.unwrap().0
    );
    assert_eq!(world.online_generation(id(1).user_id), None);
    let mut resume = vec![2];
    resume.extend_from_slice(&id(1).user_id.to_le_bytes());
    resume.extend_from_slice(ticket.as_bytes());
    assert!(world.verify_ticket(&resume).is_err());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(world.verify_ticket(&login).is_err());
    let grant = world.issue_login(id(1), 4)?;
    login[1..].copy_from_slice(grant.as_bytes());
    let a = world.local_client(grant.as_bytes()).await?;
    assert!(world.verify_ticket(&login).is_err());
    a.logout().await
}

#[tokio::test]
async fn gateway_derives_realm_from_the_grant_before_selecting_the_issuer() -> io::Result<()> {
    let addr = "127.0.0.1:0".parse().unwrap();
    let settings = AppConfig {
        listen: addr,
        world: addr,
        gateway_admin: addr,
        world_admin: addr,
        capacity: 8,
    };
    let a = world(1)?;
    let b = world(2)?;
    let primary = Server::world(&settings, a.clone()).await?;
    let secondary = Server::world(&settings, b.clone()).await?;
    let snapshot = DiscoverySnapshot {
        routes: Config {
            service: "profiles".into(),
            revision: 1,
            target: "a".into(),
            window_ms: 5000,
            max_pause_ms: 500,
            parallelism: 1,
            backends: [
                (
                    "a".into(),
                    Backend {
                        addr: primary.local_addr()?,
                        capacity: 4,
                    },
                ),
                (
                    "b".into(),
                    Backend {
                        addr: secondary.local_addr()?,
                        capacity: 4,
                    },
                ),
            ]
            .into(),
        },
        discovery: Discovery {
            healthy: ["a".into(), "b".into()].into(),
            failure_threshold: 3,
            cooldown_ms: 5000,
        },
    };
    let key = |realm_id, route| RouteKey {
        region_id: 7,
        realm_id,
        route,
    };
    let groups = [
        (key(1, 0), ["a".into()].into()),
        (key(2, 0), ["a".into()].into()),
        (key(2, Profile::ID), ["b".into()].into()),
    ]
    .into();
    let issuers = [a.clone(), b.clone()];
    let mut adapters = GatewayAdapters::new("profiles", move |frame| {
        std::future::ready(
            issuers[0]
                .verify_ticket(&frame)
                .or_else(|_| issuers[1].verify_ticket(&frame)),
        )
    });
    adapters.replay = Some(Arc::new(MemoryReplayStore::new()));
    let gateway =
        Server::gateway_with_routes(&settings, snapshot, groups, Profile::ID, adapters).await?;
    let listen = gateway.local_addr()?;
    let stop = CancellationToken::new();
    let tasks = [primary, secondary, gateway].map(|service| {
        let quit = stop.clone();
        tokio::spawn(service.run_until(async move {
            quit.cancelled().await;
            Ok(())
        }))
    });
    let connect = || Tcp::connect(listen, TcpConfig::plain());
    let grant = b.issue_login(id(2), 4)?;
    let mut player = Client::login(connect().await?, grant.as_bytes()).await?;
    assert_eq!(player.call::<Profile>(()).await?, (102, id(2)));
    assert!(
        Client::login(connect().await?, grant.as_bytes())
            .await
            .is_err()
    );
    assert_eq!(a.stats().online, 0);
    player.renew_ticket().await?;
    let mut resumed = Client::resume(connect().await?, player.disconnect()).await?;
    assert_eq!(resumed.sequence(), 5);
    assert_eq!(resumed.call::<Profile>(()).await?, (102, id(2)));
    let mut other = Client::login(connect().await?, a.issue_login(id(1), 1)?.as_bytes()).await?;
    assert_eq!(other.call::<Profile>(()).await?, (101, id(1)));
    resumed.logout().await?;
    other.logout().await?;
    stop.cancel();
    for task in tasks {
        timeout(WAIT, task).await???;
    }
    Ok(())
}

#[tokio::test]
async fn account_canary_cutover_and_rollback_keep_live_links_and_verified_resumes() -> io::Result<()>
{
    use liltwire_app::gateway::rollout::{Rollout, SplitBy, Variant};
    let addr = "127.0.0.1:0".parse().unwrap();
    let settings = AppConfig {
        listen: addr,
        world: addr,
        gateway_admin: addr,
        world_admin: addr,
        capacity: 12,
    };
    let stable = world(1)?;
    let candidate = World::ticketed(
        202,
        TicketPolicy {
            region_id: 7,
            realm_id: 1,
            ..Default::default()
        },
    )
    .mount(Profile)?
    .build(5, WAIT)?;
    let blue = Server::world(&settings, stable.clone()).await?;
    let green = Server::world(&settings, candidate.clone()).await?;
    let key = RouteKey {
        region_id: 7,
        realm_id: 1,
        route: Profile::ID,
    };
    let names = std::collections::BTreeSet::from(["blue".into(), "green".into()]);
    let snapshot = DiscoverySnapshot {
        routes: Config {
            service: "profiles".into(),
            revision: 1,
            target: "blue".into(),
            window_ms: 5000,
            max_pause_ms: 500,
            parallelism: 1,
            backends: [
                (
                    "blue".into(),
                    Backend {
                        addr: blue.local_addr()?,
                        capacity: 5,
                    },
                ),
                (
                    "green".into(),
                    Backend {
                        addr: green.local_addr()?,
                        capacity: 5,
                    },
                ),
            ]
            .into(),
        },
        discovery: Discovery {
            healthy: names.clone(),
            failure_threshold: 3,
            cooldown_ms: 5000,
        },
    };
    let a = stable.clone();
    let b = candidate.clone();
    let mut adapters = GatewayAdapters::new_with_issuer("profiles", move |frame| {
        std::future::ready(
            a.verify_ticket(&frame)
                .map(|login| (login, "blue".into()))
                .or_else(|_| b.verify_ticket(&frame).map(|login| (login, "green".into()))),
        )
    });
    adapters.replay = Some(Arc::new(MemoryReplayStore::new()));
    let mut events = adapters.subscribe_sessions();
    let (server, gateway) = Server::gateway_with_routes(
        &settings,
        snapshot,
        [(key, names)].into(),
        Profile::ID,
        adapters,
    )
    .await?
    .with_account_rollout(Rollout {
        by: SplitBy::Account,
        experiment: "profile-v2".into(),
        stable: ["blue".into()].into(),
        candidate: ["green".into()].into(),
        candidate_bps: 0,
        include_accounts: [42].into(),
        exclude_accounts: Default::default(),
    })?;
    let listen = server.local_addr()?;
    let stop = CancellationToken::new();
    let tasks = [blue, green, server].map(|service| {
        let quit = stop.clone();
        tokio::spawn(service.run_until(async move {
            quit.cancelled().await;
            Ok(())
        }))
    });
    let connect = || Tcp::connect(listen, TcpConfig::plain());
    let selected = Identity {
        account_id: 42,
        user_id: 42,
        ..id(1)
    };
    let control = id(1);
    let mut a = Client::login(connect().await?, stable.issue_login(control, 0)?.as_bytes()).await?;
    let mut b = Client::login(
        connect().await?,
        candidate.issue_login(selected, 0)?.as_bytes(),
    )
    .await?;
    assert_eq!(a.call::<Profile>(()).await?, (101, control));
    assert_eq!(b.call::<Profile>(()).await?, (202, selected));
    let next = Identity {
        account_id: 88,
        user_id: 88,
        ..id(1)
    };
    let grant = candidate.issue_login(next, 0)?;
    // A mismatched issuer must not spend a ticket or reserve it in the replay store.
    assert!(
        Client::login(connect().await?, grant.as_bytes())
            .await
            .is_err()
    );
    assert_eq!(gateway.cutover(1, Variant::Candidate)?, 2);
    let mut c = Client::login(connect().await?, grant.as_bytes()).await?;
    assert_eq!(c.call::<Profile>(()).await?, (202, next));
    assert_eq!(a.call::<Profile>(()).await?, (101, control));
    let mut a = Client::resume(connect().await?, a.disconnect()).await?;
    assert_eq!(a.call::<Profile>(()).await?, (101, control));
    assert!(gateway.drain("blue", "green").await.is_err());
    assert_eq!(gateway.cutover(2, Variant::Stable)?, 3);
    let mut b = Client::resume(connect().await?, b.disconnect()).await?;
    assert_eq!(b.call::<Profile>(()).await?, (202, selected));
    assert_eq!(c.call::<Profile>(()).await?, (202, next));
    c.logout().await?;
    let mut fresh =
        Client::login(connect().await?, stable.issue_login(next, 0)?.as_bytes()).await?;
    assert_eq!(fresh.call::<Profile>(()).await?, (101, next));
    let mut exposures = vec![];
    while let Ok(event) = events.try_recv() {
        if event.phase == liltwire_app::SessionPhase::Authenticated {
            exposures.push((event.identity.unwrap().account_id, event.rollout));
        } else if event.identity.is_none() {
            assert!(event.rollout.is_none());
        }
    }
    assert_eq!(
        exposures,
        [
            (6, Some((1, Variant::Stable))),
            (42, Some((1, Variant::Candidate))),
            (88, Some((2, Variant::Candidate))),
            (6, None),
            (42, None),
            (88, Some((3, Variant::Stable))),
        ]
    );
    fresh.logout().await?;
    a.logout().await?;
    b.logout().await?;
    stop.cancel();
    for task in tasks {
        timeout(WAIT, task).await???;
    }
    Ok(())
}

#[tokio::test]
async fn shared_revocation_reaches_two_gateways_and_a_restarted_issuer() -> io::Result<()> {
    use liltwire_app::adapters::state::{MemoryAccountVersionStore, MutableAccountVersionStore};
    let versions = Arc::new(MemoryAccountVersionStore::new());
    let issuer = |room| {
        World::ticketed(
            room,
            TicketPolicy {
                region_id: 7,
                realm_id: 1,
                ..Default::default()
            },
        )
        .account_versions(versions.clone())?
        .mount(Profile)?
        .build(4, WAIT)
    };
    let mut clients = Vec::new();
    let stop = CancellationToken::new();
    let mut tasks = Vec::new();
    let mut issuers = Vec::new();
    for n in 1..=2 {
        let world = issuer(n)?;
        let bind = "127.0.0.1:0".parse().unwrap();
        let mut config = AppConfig {
            listen: bind,
            world: bind,
            gateway_admin: bind,
            world_admin: bind,
            capacity: 8,
        };
        let backend = Server::world(&config, world.clone()).await?;
        config.world = backend.local_addr()?;
        let w = world.clone();
        let mut adapters = GatewayAdapters::new(&format!("gateway-{n}"), move |frame| {
            std::future::ready(w.verify_ticket(&frame))
        });
        adapters.versions = Some(versions.clone());
        let gateway = Server::gateway(&config)
            .await?
            .with_gateway_adapters(adapters)?;
        let addr = gateway.local_addr()?;
        for service in [backend, gateway] {
            let quit = stop.clone();
            tasks.push(tokio::spawn(service.run_until(async move {
                quit.cancelled().await;
                Ok(())
            })));
        }
        let ticket = world.issue_checked(id(1), 0).await?;
        let mut c = Client::login(
            Tcp::connect(addr, TcpConfig::plain()).await?,
            ticket.as_bytes(),
        )
        .await?;
        assert_eq!(c.call::<Profile>(()).await?.0, n);
        clients.push((addr, c, world.issue_checked(id(1), 1).await?));
        issuers.push(world);
    }
    versions.raise(6, 3).await?;
    for (addr, mut client, old) in clients {
        assert!(client.call::<Profile>(()).await.is_err());
        assert!(
            Client::resume(
                Tcp::connect(addr, TcpConfig::plain()).await?,
                client.disconnect()
            )
            .await
            .is_err()
        );
        assert!(
            Client::login(
                Tcp::connect(addr, TcpConfig::plain()).await?,
                old.as_bytes()
            )
            .await
            .is_err()
        );
    }
    let restarted = issuer(1)?;
    assert!(restarted.issue_checked(id(1), 0).await.is_err());
    let ticket = restarted
        .issue_checked(
            Identity {
                generation: 3,
                ..id(1)
            },
            0,
        )
        .await?;
    restarted
        .local_client(ticket.as_bytes())
        .await?
        .logout()
        .await?;
    stop.cancel();
    for task in tasks {
        timeout(WAIT, task).await???;
    }
    Ok(())
}
