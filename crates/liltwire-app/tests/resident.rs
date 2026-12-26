//! Long-running recovery tasks use the normal merchant and account stores.
#![cfg(all(feature = "adapters", feature = "profile"))]

use liltwire_app::{
    adapters::{
        messaging::{Handler, SessionControl, SessionControlTransport},
        state::AccountVersionStore,
    },
    infrastructure::AccountFloors,
    maintenance::{CancellationToken, SweepPolicy},
    profile::Store,
};
use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

fn policy() -> SweepPolicy {
    SweepPolicy {
        interval: Duration::from_secs(1),
        page_size: 1,
        timeout: Duration::from_secs(6),
        max_backoff: Duration::from_secs(8),
    }
}

#[derive(Default)]
struct Bus(Mutex<Vec<(u64, u64)>>);

#[async_trait::async_trait]
impl SessionControlTransport for Bus {
    async fn send_control(&self, name: &str, control: SessionControl) -> io::Result<()> {
        let SessionControl::Revoke {
            account_id,
            min_generation,
        } = control
        else {
            panic!("unexpected notice")
        };
        self.0.lock().unwrap().push((account_id, min_generation));
        match name {
            "down" => Err(io::ErrorKind::NotConnected.into()),
            "stuck" => std::future::pending().await,
            _ => Ok(()),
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

#[tokio::test(start_paused = true)]
async fn revocation_sweeps_advance_past_failure_and_pick_up_late_work() -> io::Result<()> {
    let store = Store::memory();
    let floors = AccountFloors::new(store.clone());
    let offline = liltwire_app::adapters::messaging::MemoryBus::new(1)?;
    for (id, name) in [(1, "down"), (9, "up")] {
        let r = floors
            .revoke_and_notify(id, 5, &[], &offline, &[name])
            .await?;
        assert_eq!(r.gateway_failures.len(), 1);
    }
    let bus = Arc::new(Bus::default());
    let stop = CancellationToken::new();
    let (send, mut reports) = tokio::sync::mpsc::unbounded_channel();
    let worker = tokio::spawn({
        let stop = stop.clone();
        let bus = bus.clone();
        async move {
            AccountFloors::new(store)
                .run_revocation_retries(&[], &*bus, policy(), stop, move |r| {
                    send.send(r).unwrap();
                })
                .await
        }
    });
    let first = reports.recv().await.unwrap();
    assert_eq!(first.failures, [(1, io::ErrorKind::NotConnected)]);
    assert_eq!(reports.recv().await.unwrap().completed, 1);
    assert_eq!(floors.pending_revocations(0, 64).await?, [1]);
    let _ = floors
        .revoke_and_notify(3, 7, &[], &offline, &["up"])
        .await?;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if reports.recv().await.unwrap().completed == 1 {
                break;
            }
        }
    })
    .await?;
    stop.cancel();
    worker.await??;
    assert!(bus.0.lock().unwrap().contains(&(3, 7)));
    assert_eq!(floors.minimum_generation(3).await?, 7);
    assert_eq!(floors.pending_revocations(0, 64).await?, [1]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelled_notification_is_retained_and_invalid_policy_cannot_start() -> io::Result<()> {
    let floors = AccountFloors::new(Store::memory());
    let offline = liltwire_app::adapters::messaging::MemoryBus::new(1)?;
    let _ = floors
        .revoke_and_notify(8, 3, &[], &offline, &["stuck"])
        .await?;
    let bus = Bus::default();
    for invalid in [
        SweepPolicy {
            page_size: 0,
            ..policy()
        },
        SweepPolicy {
            interval: Duration::ZERO,
            ..policy()
        },
        SweepPolicy {
            timeout: Duration::ZERO,
            ..policy()
        },
    ] {
        assert_eq!(
            floors
                .run_revocation_retries(&[], &bus, invalid, CancellationToken::new(), |_| {})
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    let stop = CancellationToken::new();
    let worker = floors.run_revocation_retries(&[], &bus, policy(), stop.clone(), |_| {
        panic!("no completed page")
    });
    tokio::pin!(worker);
    tokio::select! {
        result=&mut worker=>panic!("unexpected exit {result:?}"),
        ()=tokio::time::sleep(Duration::from_millis(5))=>{}
    }
    stop.cancel();
    worker.await?;
    assert_eq!(*bus.0.lock().unwrap(), [(8, 3)]);
    assert_eq!(floors.pending_revocations(0, 64).await?, [8]);
    Ok(())
}

#[cfg(feature = "commerce")]
mod payments {
    use super::*;
    use liltwire_app::{
        adapters::outbox::{MemoryOutbox, OutboxStore},
        commerce::{OrderStatus, PaymentReconciler, PaymentTask, Product, Purchase, Shop},
        economy::{Bank, Economy},
        mailbox::Mailbox,
        providers::{
            ProviderError, ProviderResult,
            payment::{
                Money, Payment, PaymentCapabilities, PaymentLookup, PaymentProvider,
                PaymentRegistry, PaymentStatus,
            },
        },
    };
    const PLAYER: (u32, u32, u64) = (1, 2, 3);
    #[derive(Default)]
    struct Channel(Arc<Mutex<Vec<(String, tokio::time::Instant)>>>);
    #[async_trait::async_trait]
    impl PaymentProvider for Channel {
        fn name(&self) -> &str {
            "primary"
        }
        fn capabilities(&self) -> PaymentCapabilities {
            PaymentCapabilities {
                query: true,
                ..Default::default()
            }
        }
        async fn query(&self, lookup: PaymentLookup) -> ProviderResult<Payment> {
            let id = lookup.value()?.to_owned();
            let repeated = {
                let mut calls = self.0.lock().unwrap();
                let repeated = calls.iter().any(|(prior, _)| prior == &id);
                calls.push((id.clone(), tokio::time::Instant::now()));
                repeated
            };
            if id == "1" {
                return Err(ProviderError::RateLimited {
                    retry_after: Some(Duration::from_secs(17)),
                });
            }
            if id == "4" {
                return std::future::pending().await;
            }
            Ok(Payment {
                provider_order_id: Some(format!("charge-{id}")),
                merchant_order_id: id.clone(),
                payer_id: Some("buyer".into()),
                status: if repeated && id == "6" {
                    PaymentStatus::Refunded
                } else {
                    PaymentStatus::Succeeded
                },
                amount: Some(Money::new("USD", if id == "3" { 1 } else { 10 })?),
                paid_at: None,
            })
        }
    }

    async fn reserve(shop: &Shop, ids: &[u64]) -> io::Result<()> {
        shop.publish(
            Product {
                sku: 5,
                revision: 1,
                price: Money::new("USD", 10).unwrap(),
                currency: 4,
                units: 8,
            },
            10,
        )
        .await?;
        for &order in ids {
            shop.reserve(Purchase {
                order,
                player: PLAYER,
                sku: 5,
                revision: 1,
                quantity: 1,
                provider: "primary".into(),
                payer: Some("buyer".into()),
                environment: None,
            })
            .await?;
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn provider_refund_and_paid_after_cancellation_are_reported_without_automatic_adjustments()
    -> io::Result<()> {
        let store = Store::memory();
        let shop = Shop::new(store.clone());
        reserve(&shop, &[6, 7]).await?;
        let registry = PaymentRegistry::new();
        registry.register(Channel::default()).unwrap();
        let _ = shop
            .reconcile_order_total(&registry, "primary", 6, 77)
            .await
            .unwrap();
        let bank = Bank::new(store.clone());
        let mail = Mailbox::new(store);
        let outbox = MemoryOutbox::new();
        let op = shop.fulfill(6, &bank, &mail, &outbox).await?;
        shop.cancel_unpaid(7).await?;
        let service = PaymentReconciler {
            shop: &shop,
            registry: &registry,
            order_total_channels: &["primary"],
            bank: &bank,
            mail: &mail,
            outbox: &outbox,
        };
        let stop = CancellationToken::new();
        service
            .run(
                SweepPolicy {
                    page_size: 8,
                    ..policy()
                },
                stop.clone(),
                |task, page| {
                    if matches!(task, PaymentTask::Lookup(_)) {
                        assert_eq!(
                            page.failures,
                            [
                                (6, io::ErrorKind::InvalidData),
                                (7, io::ErrorKind::InvalidData)
                            ]
                        );
                        stop.cancel();
                    }
                },
            )
            .await?;
        assert_eq!(bank.balance(PLAYER, 4).await?, 8);
        assert_eq!(shop.status(6).await?, OrderStatus::Fulfilled(op));
        assert_eq!(shop.status(7).await?, OrderStatus::Cancelled);
        assert_eq!(outbox.stats().await?.pending, 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_audit_detects_missing_receipt_without_issuing_a_second_credit()
    -> io::Result<()> {
        let store = Store::memory();
        let shop = Shop::new(store.clone());
        reserve(&shop, &[2]).await?;
        let registry = PaymentRegistry::new();
        registry.register(Channel::default()).unwrap();
        let _ = shop
            .reconcile_order_total(&registry, "primary", 2, 77)
            .await
            .unwrap();
        let mail = Mailbox::new(store.clone());
        let outbox = MemoryOutbox::new();
        let original = Bank::new(store);
        let op = shop.fulfill(2, &original, &mail, &outbox).await?;
        let wrong = Bank::new(Store::memory());
        let service = PaymentReconciler {
            shop: &shop,
            registry: &registry,
            order_total_channels: &[],
            bank: &wrong,
            mail: &mail,
            outbox: &outbox,
        };
        let stop = CancellationToken::new();
        let invalid = PaymentReconciler {
            order_total_channels: &["primary", "primary"],
            ..service
        };
        assert_eq!(
            invalid
                .run(policy(), stop.clone(), |_, _| {})
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        tokio::time::timeout(
            Duration::from_secs(3),
            service.run(policy(), stop.clone(), |task, page| {
                if task == PaymentTask::Audit {
                    assert_eq!(page.failures, [(2, io::ErrorKind::InvalidData)]);
                    stop.cancel();
                }
            }),
        )
        .await??;
        assert_eq!(shop.status(2).await?, OrderStatus::Fulfilled(op));
        assert_eq!(original.balance(PLAYER, 4).await?, 8);
        assert_eq!(wrong.balance(PLAYER, 4).await?, 0);
        assert_eq!(outbox.stats().await?.pending, 1);
        Ok(())
    }

    // Exercise a complete handoff with independent directory and business
    // connections. No manual fulfillment or revocation retry is called.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated LILTWIRE_TEST_POSTGRES database"]
    async fn postgres_recovery_starts_both_workers_after_reopening_the_archive()
    -> Result<(), Box<dyn std::error::Error>> {
        use liltwire_app::{
            adapters::outbox::SqlOutbox,
            cluster::{
                Client, Coordinator, Limits, OpenMode, TakeoverController, TakeoverPolicy,
                TakeoverState,
            },
            economy::SqlBank,
            network::{Tcp, TcpConfig},
            recovery::RoomArchive,
            storage::Database,
        };
        async fn node(directory: Coordinator) -> io::Result<Client> {
            let listener = Tcp::bind(([127, 0, 0, 1], 0).into(), TcpConfig::plain()).await?;
            let stream = Tcp::connect(listener.local_addr()?, TcpConfig::plain()).await?;
            let link = listener.accept().await?;
            tokio::spawn(async move { directory.serve_as(link, 7).await });
            Client::register(stream, 7, 4).await
        }
        let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
        let pool = sqlx::PgPool::connect(&url).await?;
        Coordinator::ensure_postgres_schema(&pool).await?;
        let open = async || Database::postgres(&url, "resident", Default::default()).await;
        let old = Coordinator::postgres(
            pool.clone(),
            "resident",
            Limits::default(),
            OpenMode::Create,
            Duration::from_secs(30),
        )
        .await?;
        let mut stale = node(old.clone()).await?;
        let owner = stale.assign(56).await?;
        {
            let db = open().await?;
            let archive = RoomArchive::new(db.clone());
            archive
                .save(&mut stale, owner, 0, 8, vec![4; 90_000])
                .await?;
            let store = Store::database(db);
            reserve(&Shop::new(store.clone()), &[9001]).await?;
            let offline = liltwire_app::adapters::messaging::MemoryBus::new(1)?;
            let r = AccountFloors::new(store)
                .revoke_and_notify(7, 3, &[], &offline, &["gw"])
                .await?;
            assert_eq!(r.gateway_failures.len(), 1);
        }
        let db = open().await?;
        let archive = RoomArchive::new(db.clone());
        let store = Store::database(db);
        let shop = Shop::new(store.clone());
        let floors = AccountFloors::new(store.clone());
        let bus = Bus::default();
        let bank = SqlBank::postgres(pool.clone());
        bank.ensure_schema().await?;
        let mail = Mailbox::new(store);
        let outbox = SqlOutbox::postgres(pool.clone());
        let registry = PaymentRegistry::new();
        registry.register(Channel::default()).unwrap();
        let payments = PaymentReconciler {
            shop: &shop,
            registry: &registry,
            order_total_channels: &["primary"],
            bank: &bank,
            mail: &mail,
            outbox: &outbox,
        };
        let leader = TakeoverController::new(
            sqlx::PgPool::connect(&url).await?,
            "resident",
            Limits::default(),
            old.stats()?.revision,
            TakeoverPolicy {
                poll: Duration::from_millis(30),
                ..Default::default()
            },
        )?;
        let state = leader.subscribe();
        let stop = CancellationToken::new();
        let settings = SweepPolicy {
            interval: Duration::from_millis(30),
            ..policy()
        };
        let (done, mut events) = tokio::sync::mpsc::unbounded_channel();
        use liltwire_app::maintenance::{ResidentLimits, ResidentManager, ResidentTask};
        let manager = ResidentManager::new(
            payments,
            &floors,
            &[],
            &bus,
            settings,
            ResidentLimits::default(),
        )?;
        let monitor = manager.monitor();
        let work = manager.run_with_controller(
            leader,
            stop.clone(),
            |dir, owners, shutdown| {
                let archive = &archive;
                async move {
                    let mut peer = node(dir).await?;
                    assert_eq!(owners, [owner]);
                    let current = peer.recover(owner).await?;
                    let (_, snapshot) = archive.load(&mut peer, current, 8).await?;
                    assert_eq!(snapshot.payload, vec![4; 90_000]);
                    Ok(async move {
                        while !shutdown.is_cancelled() {
                            peer.heartbeat().await?;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                        io::Result::Ok(())
                    })
                }
            },
            |task, page| {
                if page.completed == 1
                    && matches!(task, ResidentTask::Audit | ResidentTask::Revocations)
                {
                    let _ = done.send(task);
                }
            },
        );
        fn assert_send(_: &impl Send) {}
        assert_send(&work);
        let verify = async {
            sqlx::query(
                "UPDATE liltwire_authority SET expires=clock_timestamp() WHERE name='resident'",
            )
            .execute(&pool)
            .await
            .map_err(io::Error::other)?;
            let mut seen = std::collections::BTreeSet::new();
            while seen.len() < 2 {
                seen.insert(events.recv().await.unwrap());
            }
            assert!(matches!(
                *state.borrow(),
                TakeoverState::Serving { term: 2, .. }
            ));
            let mut text = String::new();
            monitor.append_metrics(&mut text);
            assert!(text.contains("liltwire_resident_serving_term 2"));
            assert!(stale.write_value(owner, 1, b"late").await.is_err());
            assert!(floors.pending_revocations(0, 64).await?.is_empty());
            assert_eq!(floors.minimum_generation(7).await?, 3);
            assert_eq!(*bus.0.lock().unwrap(), [(7, 3)]);
            let receipt = bank.purchase_receipt(9001).await?.unwrap();
            assert_eq!(
                shop.status(9001).await?,
                OrderStatus::Fulfilled(receipt.operation_id)
            );
            assert_eq!(bank.balance(PLAYER, 4).await?, 8);
            assert_eq!(mail.list(PLAYER, 0, 4, u64::MAX - 1).await?.len(), 1);
            stop.cancel();
            io::Result::Ok(())
        };
        tokio::time::timeout(Duration::from_secs(12), async {
            tokio::try_join!(work, verify)
        })
        .await??;
        assert_eq!(*state.borrow(), TakeoverState::Stopped);
        assert!(!monitor.ready());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn lookup_throttle_does_not_block_fulfillment_or_grant_bad_evidence() -> io::Result<()> {
        let store = Store::memory();
        let shop = Shop::new(store.clone());
        reserve(&shop, &[1, 2, 3, 4, 5]).await?;
        let registry = PaymentRegistry::new();
        let channel = Channel::default();
        let calls = channel.0.clone();
        registry.register(channel).unwrap();
        let _ = shop
            .reconcile_order_total(&registry, "primary", 5, 77)
            .await
            .unwrap();
        calls.lock().unwrap().clear();
        let bank = Bank::new(store.clone());
        let mail = Mailbox::new(store);
        let outbox = MemoryOutbox::new();
        let service = PaymentReconciler {
            shop: &shop,
            registry: &registry,
            order_total_channels: &["primary"],
            bank: &bank,
            mail: &mail,
            outbox: &outbox,
        };
        let stop = CancellationToken::new();
        let reports = Mutex::new(Vec::new());
        let task = service.run(
            SweepPolicy {
                page_size: 4,
                ..policy()
            },
            stop.clone(),
            |task, r| {
                reports.lock().unwrap().push((task, r));
            },
        );
        fn assert_send(_: &impl Send) {}
        assert_send(&task);
        tokio::pin!(task);
        tokio::select! {result=&mut task=>panic!("unexpected exit {result:?}"),()=tokio::time::sleep(Duration::from_secs(10))=>{}}
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert_eq!(bank.balance(PLAYER, 4).await?, 8);
        tokio::select! {result=&mut task=>panic!("unexpected exit {result:?}"),()=tokio::time::sleep(Duration::from_secs(16))=>{}}
        stop.cancel();
        task.await?;
        let first_two = calls.lock().unwrap()[0..2].to_vec();
        assert!(first_two[1].1 - first_two[0].1 >= Duration::from_secs(17));
        assert_eq!(bank.balance(PLAYER, 4).await?, 16);
        assert_eq!(outbox.stats().await?.pending, 2);
        assert!(matches!(shop.status(2).await?, OrderStatus::Fulfilled(_)));
        for id in [1, 3, 4] {
            assert_eq!(shop.status(id).await?, OrderStatus::Reserved);
        }
        let reports = reports.lock().unwrap();
        assert!(
            reports
                .iter()
                .any(|(task, r)| *task == PaymentTask::Lookup("primary") && r.failures.len() >= 2)
        );
        assert!(
            reports
                .iter()
                .any(|(task, r)| *task == PaymentTask::Audit && r.completed == 2)
        );
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn unreadable_index_backs_off_and_resumes_after_repair() -> io::Result<()> {
    let store = Store::memory();
    let key = "auth:revocations:v1";
    let floor = AccountFloors::new(store.clone());
    let offline = liltwire_app::adapters::messaging::MemoryBus::new(1)?;
    let _ = floor
        .revoke_and_notify(4, 7, &[], &offline, &["gw"])
        .await?;
    let valid = store.get(key).await?.unwrap();
    assert!(store.compare_exchange(key, Some(&valid), &[0xff]).await?);
    let bus = Bus::default();
    let stop = CancellationToken::new();
    let (send, mut recv) = tokio::sync::mpsc::unbounded_channel();
    let work = floor.run_revocation_retries(&[], &bus, policy(), stop.clone(), |r| {
        send.send(r).unwrap();
    });
    let repair = async {
        for expected in [2, 4, 8, 8] {
            let page = recv.recv().await.unwrap();
            assert_eq!(page.scan_error, Some(io::ErrorKind::InvalidData));
            assert_eq!(page.retry_in, Duration::from_secs(expected));
        }
        assert!(store.compare_exchange(key, Some(&[0xff]), &valid).await?);
        let page = recv.recv().await.unwrap();
        assert_eq!(page.completed, 1);
        assert_eq!(page.retry_in, policy().interval);
        stop.cancel();
        io::Result::Ok(())
    };
    tokio::try_join!(work, repair)?;
    assert_eq!(*bus.0.lock().unwrap(), [(4, 7)]);
    Ok(())
}
