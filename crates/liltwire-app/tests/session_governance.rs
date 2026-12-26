#![cfg(feature = "adapters")]

use liltwire_app::{
    SessionPhase,
    adapters::state::{AccountVersionStore, MemoryAccountVersionStore, MutableAccountVersionStore},
    prelude::*,
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(1);

struct Echo;
impl Route for Echo {
    const ID: u16 = 72;
    const NAME: &'static str = "session.echo";
    type Request = ();
    type Response = u64;
}
impl Module for Echo {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Echo, _, _>(|ctx, ()| async move { Ok(ctx.player) })
    }
}

fn world(store: Arc<dyn AccountVersionStore>) -> io::Result<World> {
    World::ticketed(8, TicketPolicy::default())
        .account_versions(store)?
        .account_recheck_interval(WAIT)
        .mount(Echo)?
        .build(4, WAIT * 10)
}

fn identity(user_id: u64, generation: u64) -> Identity {
    Identity {
        user_id,
        generation,
        account_id: 9,
        region_id: 1,
        realm_id: 1,
    }
}

async fn exercise(store: Arc<dyn MutableAccountVersionStore>) -> io::Result<()> {
    let a = world(store.clone())?;
    let b = world(store.clone())?;
    let mut events = a.subscribe_sessions();
    let ticket = a.issue_checked(identity(1, 2), 0).await?;
    let idle = a.local_client(ticket.as_bytes()).await?;
    let current = b.issue_checked(identity(2, 3), 0).await?;
    let mut fresh = b.local_client(current.as_bytes()).await?;
    let queued = b.issue_checked(identity(3, 1), 0).await?;
    // Drop every control message. No player traffic is needed to evict a stale writer.
    assert_eq!(store.raise(9, 3).await?, 3);
    assert_eq!(store.raise(9, 1).await?, 3);
    timeout(WAIT * 4, async {
        while events.recv().await.unwrap().phase != SessionPhase::Closed {}
    })
    .await?;
    assert_eq!(a.stats().online, 0);
    assert_eq!(fresh.call::<Echo>(()).await?, 2);
    assert!(
        Client::resume(a.local_stream()?, idle.disconnect())
            .await
            .is_err()
    );
    assert!(b.local_client(queued.as_bytes()).await.is_err());
    assert!(
        world(store)?
            .issue_checked(identity(1, 2), 0)
            .await
            .is_err()
    );
    fresh.logout().await?;
    a.stop().await?;
    b.stop().await
}

#[tokio::test(start_paused = true)]
async fn missed_notice_evicts_idle_session_only_below_the_shared_floor() -> io::Result<()> {
    exercise(Arc::new(MemoryAccountVersionStore::new())).await
}

struct Failing(AtomicBool);
#[async_trait::async_trait]
impl AccountVersionStore for Failing {
    async fn minimum_generation(&self, _: u64) -> io::Result<u64> {
        if self.0.load(SeqCst) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(0)
    }
}

#[tokio::test(start_paused = true)]
async fn store_outage_stops_idle_use_and_cannot_become_a_zero_floor() -> io::Result<()> {
    let store = Arc::new(Failing(AtomicBool::new(false)));
    let w = world(store.clone())?;
    let mut events = w.subscribe_sessions();
    let _idle = w
        .local_client(w.issue_checked(identity(1, 2), 0).await?.as_bytes())
        .await?;
    store.0.store(true, SeqCst);
    timeout(WAIT * 3, async {
        while events.recv().await.unwrap().phase != SessionPhase::Closed {}
    })
    .await?;
    assert!(w.issue_checked(identity(1, 2), 0).await.is_err());
    assert_eq!(w.stats().online, 0);
    w.stop().await
}

#[test]
fn version_checks_require_a_ticket_store_and_a_valid_interval() {
    let versions = Arc::new(MemoryAccountVersionStore::new());
    assert!(
        World::builder(1, |_| unreachable!())
            .account_versions(versions.clone())
            .is_err()
    );
    for period in [Duration::ZERO, Duration::MAX] {
        assert!(
            World::ticketed(1, TicketPolicy::default())
                .account_versions(versions.clone())
                .unwrap()
                .account_recheck_interval(period)
                .mount(Echo)
                .unwrap()
                .build(1, WAIT)
                .is_err()
        );
    }
    assert!(
        World::ticketed(1, TicketPolicy::default())
            .account_recheck_interval(WAIT)
            .mount(Echo)
            .unwrap()
            .build(1, WAIT)
            .is_err()
    );
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable LILTWIRE_TEST_REDIS"]
async fn redis_revocations_close_idle_sessions() -> io::Result<()> {
    use liltwire_app::adapters::{SessionId, redis::RedisBackend, state::RedisAccountVersionStore};
    let url = std::env::var("LILTWIRE_TEST_REDIS").map_err(io::Error::other)?;
    let backend = RedisBackend::connect(&url, &format!("idle:{}", SessionId::new_v4())).await?;
    exercise(Arc::new(RedisAccountVersionStore::new(backend))).await
}

macro_rules! sql {
    ($feature:literal, $backend:ident, $pool:ty, $var:literal) => {
        #[cfg(feature=$feature)]
        #[tokio::test]
        #[ignore = "requires an empty disposable SQL database"]
        async fn $backend() -> Result<(), Box<dyn std::error::Error>> {
            use liltwire_app::adapters::state::SqlAccountVersionStore;
            let url = std::env::var($var)?;
            let store = SqlAccountVersionStore::$backend(<$pool>::connect(&url).await?);
            store.ensure_schema().await?;
            exercise(Arc::new(store)).await?;
            let reopened = SqlAccountVersionStore::$backend(<$pool>::connect(&url).await?);
            assert_eq!(reopened.minimum_generation(9).await?, 3);
            assert!(
                world(Arc::new(reopened))?
                    .issue_checked(identity(1, 2), 0)
                    .await
                    .is_err()
            );
            Ok(())
        }
    };
}
sql!("postgres", postgres, sqlx::PgPool, "LILTWIRE_TEST_POSTGRES");
sql!("mysql", mysql, sqlx::MySqlPool, "LILTWIRE_TEST_MYSQL");

#[tokio::test]
async fn floor_raised_inside_a_handler_fences_the_late_reply() -> io::Result<()> {
    struct Block(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
    impl Module for Block {
        fn register(self, routes: &mut Routes) -> io::Result<()> {
            routes.register::<Echo, _, _>(move |ctx, ()| {
                let entered = self.0.clone();
                let release = self.1.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(ctx.player)
                }
            })
        }
    }
    let versions = Arc::new(MemoryAccountVersionStore::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let w = World::ticketed(8, TicketPolicy::default())
        .account_versions(versions.clone())?
        .mount(Block(entered.clone(), release.clone()))?
        .build(2, WAIT)?;
    let mut client = w
        .local_client(w.issue_checked(identity(8, 2), 0).await?.as_bytes())
        .await?;
    let active = tokio::spawn(async move { client.call::<Echo>(()).await });
    timeout(WAIT, entered.notified()).await?;
    versions.raise(9, 3).await?;
    release.notify_one();
    assert!(timeout(WAIT, active).await??.is_err());
    assert_eq!(w.online_generation(8), None);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn partial_fanout_reports_missing_replicas_without_undoing_the_floor() -> io::Result<()> {
    use liltwire_app::{
        adapters::messaging::{Handler, SessionControl, SessionControlTransport},
        infrastructure::revoke_account_report,
    };
    use tokio_util::sync::CancellationToken;
    struct Bus;
    #[async_trait::async_trait]
    impl SessionControlTransport for Bus {
        async fn send_control(&self, name: &str, control: SessionControl) -> io::Result<()> {
            assert!(matches!(
                control,
                SessionControl::Revoke {
                    account_id: 9,
                    min_generation: 3
                }
            ));
            match name {
                "stalled" => std::future::pending().await,
                "offline" => Err(io::ErrorKind::NotConnected.into()),
                "healthy" => Ok(()),
                _ => panic!("unexpected gateway"),
            }
        }
        async fn subscribe_control(
            &self,
            _: &str,
            _: CancellationToken,
            _: &Handler<'_, SessionControl>,
        ) -> io::Result<()> {
            unreachable!()
        }
    }
    let versions = Arc::new(MemoryAccountVersionStore::new());
    let issuer = world(versions.clone())?;
    let ticket = issuer.issue_checked(identity(5, 2), 0).await?;
    let report = timeout(
        WAIT * 6,
        revoke_account_report(
            versions.as_ref(),
            9,
            3,
            std::slice::from_ref(&issuer),
            &Bus,
            &["stalled", "offline", "healthy"],
        ),
    )
    .await??;
    assert_eq!(report.floor, 3);
    assert!(report.world_failures.is_empty());
    assert_eq!(
        report.gateway_failures,
        [
            (0, io::ErrorKind::TimedOut),
            (1, io::ErrorKind::NotConnected)
        ]
    );
    assert_eq!(versions.minimum_generation(9).await?, 3);
    assert!(issuer.local_client(ticket.as_bytes()).await.is_err());
    assert_eq!(
        liltwire_app::infrastructure::revoke_account(
            versions.as_ref(),
            9,
            2,
            &[issuer],
            &Bus,
            &["healthy"]
        )
        .await?,
        3
    );
    Ok(())
}

#[cfg(all(feature = "profile", feature = "fjall"))]
#[tokio::test]
async fn persisted_floors_survive_loss_of_every_issuer() -> io::Result<()> {
    use liltwire_app::{infrastructure::AccountFloors, profile::Store, storage::Database};
    let tmp = tempfile::tempdir()?;
    let open = async || {
        let db = Database::fjall(tmp.path(), "floors", Default::default()).await?;
        io::Result::Ok(Arc::new(AccountFloors::new(Store::database(db))))
    };
    {
        let floor = open().await?;
        exercise(floor.clone()).await?;
        let (a, b) = tokio::try_join!(floor.raise(9, 7), floor.raise(9, 5))?;
        assert_eq!(a.max(b), 7);
    }
    let floor = open().await?;
    assert_eq!(floor.minimum_generation(9).await?, 7);
    assert_eq!(floor.raise(9, 2).await?, 7);
    let w = world(floor)?;
    assert!(w.issue_checked(identity(1, 6), 0).await.is_err());
    let fresh = w.issue_checked(identity(1, 7), 0).await?;
    w.local_client(fresh.as_bytes()).await?.logout().await?;
    w.stop().await
}

#[cfg(feature = "profile")]
mod retries {
    use super::*;
    use liltwire_app::{
        adapters::messaging::{Handler, SessionControl, SessionControlTransport},
        infrastructure::AccountFloors,
        profile::Store,
    };
    use std::sync::Mutex;
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;

    #[derive(Default)]
    struct Bus {
        reject: AtomicBool,
        suspend: AtomicBool,
        started: Notify,
        release: Notify,
        calls: Mutex<Vec<(String, u64)>>,
    }

    #[async_trait::async_trait]
    impl SessionControlTransport for Bus {
        async fn send_control(&self, name: &str, control: SessionControl) -> io::Result<()> {
            let SessionControl::Revoke {
                account_id: 9,
                min_generation,
            } = control
            else {
                panic!("unexpected control")
            };
            self.calls
                .lock()
                .unwrap()
                .push((name.to_owned(), min_generation));
            if name == "b" && self.suspend.swap(false, SeqCst) {
                self.started.notify_one();
                self.release.notified().await;
                return Ok(());
            }
            if name == "b" && self.reject.load(SeqCst) {
                return Err(io::ErrorKind::NotConnected.into());
            }
            Ok(())
        }
        async fn subscribe_control(
            &self,
            _: &str,
            _: CancellationToken,
            _: &Handler<'_, SessionControl>,
        ) -> io::Result<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn queue_pressure_cannot_block_the_authoritative_floor() -> io::Result<()> {
        let versions = AccountFloors::new(Store::memory());
        let offline = liltwire_app::adapters::messaging::MemoryBus::new(1)?;
        let names: Vec<_> = (0..64).map(|i| format!("gw{i}")).collect();
        let targets: Vec<_> = names.iter().map(String::as_str).collect();
        let attempt = versions
            .revoke_and_notify(9, 2, &[], &offline, &targets)
            .await?;
        assert_eq!(attempt.gateway_failures.len(), 64);
        let error = versions
            .revoke_and_notify(9, 6, &[], &offline, &["extra"])
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        assert_eq!(versions.minimum_generation(9).await?, 6);
        let bus = Bus::default();
        let next = versions.retry_revocation(9, &[], &bus).await?.unwrap();
        assert_eq!(next.floor, 6);
        assert_eq!(bus.calls.lock().unwrap().len(), 64);
        assert!(versions.pending_revocations(0, 1).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn old_completion_cannot_drop_newer_work_or_a_recreated_entry() -> io::Result<()> {
        let versions = AccountFloors::new(Store::memory());
        let bus = Bus::default();
        for invalid in [vec![""], vec!["a", "a"], vec!["a:b"], vec!["b"; 65]] {
            assert!(
                versions
                    .revoke_and_notify(9, 1, &[], &bus, &invalid)
                    .await
                    .is_err()
            );
        }
        assert_eq!(versions.minimum_generation(9).await?, 0);
        assert!(versions.pending_revocations(0, 0).await.is_err());
        for (old, new, recreate) in [(2, 3, false), (3, 3, true)] {
            bus.suspend.store(true, SeqCst);
            let slow = versions.revoke_and_notify(9, old, &[], &bus, &["b"]);
            tokio::pin!(slow);
            tokio::select! {
                result=&mut slow => panic!("unexpected result {result:?}"),
                ()=bus.started.notified()=> {}
            }
            if recreate {
                assert!(
                    versions
                        .retry_revocation(9, &[], &bus)
                        .await?
                        .unwrap()
                        .gateway_failures
                        .is_empty()
                );
                assert!(versions.pending_revocations(0, 1).await?.is_empty());
            }
            bus.reject.store(true, SeqCst);
            let report = versions
                .revoke_and_notify(9, new, &[], &bus, &["b", "a"])
                .await?;
            assert_eq!(
                report.gateway_failures,
                [("b".to_owned(), io::ErrorKind::NotConnected)]
            );
            bus.release.notify_one();
            assert!(slow.await?.gateway_failures.is_empty());
            assert_eq!(versions.minimum_generation(9).await?, new);
            assert_eq!(versions.pending_revocations(0, 1).await?, [9]);
            assert!(versions.pending_revocations(9, 1).await?.is_empty());
            bus.reject.store(false, SeqCst);
            bus.calls.lock().unwrap().clear();
            let report = versions.retry_revocation(9, &[], &bus).await?.unwrap();
            assert_eq!(report.floor, new);
            assert!(report.gateway_failures.is_empty());
            assert_eq!(*bus.calls.lock().unwrap(), [("b".to_owned(), new)]);
            assert!(versions.retry_revocation(9, &[], &bus).await?.is_none());
        }
        Ok(())
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an empty disposable LILTWIRE_TEST_POSTGRES database"]
    async fn postgres_retries_from_an_independent_replica() -> Result<(), Box<dyn std::error::Error>>
    {
        let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
        let open = async || {
            let db = liltwire_app::storage::Database::postgres(&url, "retry", Default::default())
                .await?;
            io::Result::Ok(AccountFloors::new(Store::database(db)))
        };
        let a = open().await?;
        let b = open().await?;
        let issuer = world(Arc::new(b.clone()))?;
        let ticket = issuer.issue_checked(identity(1, 2), 0).await?;
        let bus = Bus::default();
        bus.reject.store(true, SeqCst);
        let (left, right) = tokio::try_join!(
            a.revoke_and_notify(9, 3, &[], &bus, &["a", "b"]),
            b.revoke_and_notify(9, 6, &[], &bus, &["b"])
        )?;
        assert_eq!(left.floor.max(right.floor), 6);
        assert_eq!(b.pending_revocations(0, 1).await?, [9]);
        assert!(issuer.local_client(ticket.as_bytes()).await.is_err());
        bus.reject.store(false, SeqCst);
        bus.calls.lock().unwrap().clear();
        let report = b
            .retry_revocation(9, std::slice::from_ref(&issuer), &bus)
            .await?
            .unwrap();
        assert_eq!(report.floor, 6);
        assert!(report.gateway_failures.is_empty());
        assert_eq!(*bus.calls.lock().unwrap(), [("b".to_owned(), 6)]);
        assert!(a.pending_revocations(0, 1).await?.is_empty());
        issuer.stop().await?;
        Ok(())
    }

    #[cfg(feature = "fjall")]
    #[tokio::test]
    async fn cancelled_and_partial_revocations_survive_reopen() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let open = async || {
            let db =
                liltwire_app::storage::Database::fjall(tmp.path(), "retry", Default::default())
                    .await?;
            io::Result::Ok(AccountFloors::new(Store::database(db)))
        };
        let bus = Bus::default();
        {
            let versions = open().await?;
            bus.suspend.store(true, SeqCst);
            tokio::select! {
                result=versions.revoke_and_notify(9,5,&[],&bus,&["b","a"])=>panic!("unexpected result {result:?}"),
                ()=bus.started.notified()=>{}
            }
            assert_eq!(versions.minimum_generation(9).await?, 5);
        }
        {
            let versions = open().await?;
            assert_eq!(versions.pending_revocations(0, 4).await?, [9]);
            bus.reject.store(true, SeqCst);
            let report = versions.retry_revocation(9, &[], &bus).await?.unwrap();
            assert_eq!(
                report.gateway_failures,
                [("b".to_owned(), io::ErrorKind::NotConnected)]
            );
            versions.raise(9, 6).await?;
        }
        let versions = open().await?;
        bus.reject.store(false, SeqCst);
        bus.calls.lock().unwrap().clear();
        let report = versions.retry_revocation(9, &[], &bus).await?.unwrap();
        assert_eq!(report.floor, 6);
        assert_eq!(*bus.calls.lock().unwrap(), [("b".to_owned(), 6)]);
        assert!(versions.pending_revocations(0, 1).await?.is_empty());
        Ok(())
    }
}
