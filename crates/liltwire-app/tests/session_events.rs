use liltwire_app::{SessionPhase, prelude::*};
use std::{io, time::Duration};
use tokio::{sync::broadcast::error::TryRecvError, time::timeout};

const GRACE: Duration = Duration::from_secs(30);
const ID: Identity = Identity {
    account_id: 4,
    user_id: 7,
    region_id: 1,
    realm_id: 1,
    generation: 12,
};

struct Inspect;
impl Route for Inspect {
    const ID: u16 = 1;
    const NAME: &'static str = "profile.inspect";
    type Request = ();
    type Response = (Identity, u64);
}
impl Module for Inspect {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Self, _, _>(|ctx, ()| async move {
            Ok((ctx.identity.ok_or(Failure::Denied)?, ctx.connection))
        })
    }
}

#[tokio::test(start_paused = true)]
async fn session_events_distinguish_unauthenticated_links_replacement_and_revocation()
-> io::Result<()> {
    let world = World::ticketed(
        9,
        TicketPolicy {
            duplicate: DuplicateLogin::KickExisting,
            ..Default::default()
        },
    )
    .mount(Inspect)?
    .build(1, GRACE)?;
    let mut events = world.subscribe_sessions();
    let _anonymous = world.local_stream()?;
    let open = events.recv().await.unwrap();
    assert_eq!(open.phase, SessionPhase::Connected);
    assert_eq!(open.identity, None);
    let closed = timeout(Duration::from_secs(6), events.recv())
        .await?
        .unwrap();
    assert_eq!(
        (closed.phase, closed.connection, closed.player),
        (SessionPhase::Closed, open.connection, None)
    );

    let mut first = world
        .local_client(world.issue_login(ID, 3)?.as_bytes())
        .await?;
    let connected = events.recv().await.unwrap();
    let auth = events.recv().await.unwrap();
    assert_eq!(connected.phase, SessionPhase::Connected);
    assert_eq!(auth.connection, connected.connection);
    assert_eq!(auth.phase, SessionPhase::Authenticated);
    assert_eq!(auth.player.unwrap().generation, first.generation());
    assert_eq!(auth.identity, Some(ID));
    assert_eq!(first.call::<Inspect>(()).await?, (ID, auth.connection));
    let mut second = world
        .local_client(world.issue_login(ID, 2)?.as_bytes())
        .await?;
    assert_eq!(second.sequence(), 4);
    assert!(
        timeout(Duration::from_secs(1), first.next_event())
            .await?
            .is_err()
    );
    let batch = [
        events.recv().await.unwrap(),
        events.recv().await.unwrap(),
        events.recv().await.unwrap(),
    ];
    let old = batch
        .iter()
        .find(|ev| ev.phase == SessionPhase::Closed)
        .unwrap();
    assert_eq!(
        (old.connection, old.player, old.identity),
        (auth.connection, auth.player, Some(ID))
    );
    let new = batch
        .iter()
        .find(|ev| ev.phase == SessionPhase::Authenticated)
        .unwrap();
    assert_ne!(new.connection, auth.connection);
    assert_eq!(
        world.online_generation(ID.user_id),
        Some(second.generation())
    );
    assert_eq!(second.call::<Inspect>(()).await?, (ID, new.connection));

    assert_eq!(world.revoke_before(ID.account_id, ID.generation + 1)?, 1);
    assert_eq!(world.online_generation(ID.user_id), None);
    assert!(
        timeout(Duration::from_secs(1), second.next_event())
            .await?
            .is_err()
    );
    let closed = events.recv().await.unwrap();
    assert_eq!(
        (closed.phase, closed.identity, closed.connection),
        (SessionPhase::Closed, Some(ID), new.connection)
    );
    assert_eq!(events.try_recv(), Err(TryRecvError::Empty));
    assert!(
        Client::resume(world.local_stream()?, second.disconnect())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn a_panicking_command_fails_once_and_releases_the_lane() -> io::Result<()> {
    struct Broken;
    impl Module for Broken {
        fn register(self, routes: &mut Routes) -> io::Result<()> {
            routes.register::<Inspect, _, _>(|ctx, ()| async move {
                tokio::task::yield_now().await;
                assert_ne!(ctx.sequence, 1, "handler diagnostic");
                Ok((ctx.identity.unwrap(), ctx.connection))
            })
        }
    }
    let world = World::ticketed(9, TicketPolicy::default())
        .guard(|ctx| {
            assert_ne!(ctx.sequence, 2, "guard diagnostic");
            Ok(())
        })
        .mount(Broken)?
        .build(1, GRACE)?;
    let mut a = world
        .local_client(world.issue_login(ID, 0)?.as_bytes())
        .await?;
    for seq in 1..=2 {
        let e = a.call::<Inspect>(()).await.unwrap_err();
        assert_eq!(
            e.get_ref().unwrap().downcast_ref(),
            Some(&Failure::Internal)
        );
        assert_eq!(a.sequence(), seq);
    }
    assert_eq!(a.call::<Inspect>(()).await?.0, ID);
    assert_eq!(world.stats().calls, 3);
    assert_eq!(world.stats().failures, 2);
    assert_eq!(world.stats().panics, 2);
    assert_eq!(world.stats().timeouts, 0);
    a.logout().await
}
