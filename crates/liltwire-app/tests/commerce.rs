#![cfg(feature = "commerce")]
use liltwire_app::{
    adapters::outbox::{MemoryOutbox, OutboxStore},
    commerce::{OrderStatus, Product, Purchase, Shop},
    economy::{Bank, Economy},
    mailbox::Mailbox,
    profile::Store,
    providers::payment::{Money, PaymentEvent, PaymentStatus},
};
use std::io;

const P: (u32, u32, u64) = (1, 2, 11);
fn request(id: u64) -> Purchase {
    Purchase {
        order: id,
        player: P,
        sku: 7,
        revision: 1,
        quantity: 2,
        provider: "alipay".into(),
        payer: Some("verified".into()),
        environment: None,
    }
}
fn event() -> PaymentEvent {
    PaymentEvent {
        event_id: "notice-1".into(),
        merchant_order_id: "1".into(),
        provider_order_id: "tx1".into(),
        original_provider_order_id: None,
        payer_id: Some("verified".into()),
        product_id: Some("7".into()),
        quantity: 2,
        status: PaymentStatus::Succeeded,
        amount: Money::new("USD", 200).unwrap(),
        occurred_at: None,
        environment: None,
    }
}
async fn start(store: Store) -> io::Result<()> {
    let shop = Shop::new(store);
    shop.publish(
        Product {
            sku: 7,
            revision: 1,
            price: Money::new("USD", 100).unwrap(),
            currency: 2,
            units: 7,
        },
        4,
    )
    .await?;
    assert!(shop.reserve(request(1)).await?);
    assert!(!shop.reserve(request(1)).await?);
    shop.reserve(request(2)).await?;
    assert!(shop.reserve(request(3)).await.is_err());
    assert_eq!(shop.stock(7).await?, 0);
    let mut e = event();
    e.amount.minor_units = 1;
    assert!(shop.accept_verified("alipay", &e, 30).await.is_err());
    e = event();
    e.status = PaymentStatus::Pending;
    assert!(shop.accept_verified("alipay", &e, 30).await.is_err());
    e = event();
    e.payer_id = None;
    assert!(shop.accept_verified("alipay", &e, 30).await.is_err());
    assert!(shop.accept_verified("alipay", &event(), 30).await?);
    assert!(!shop.accept_verified("alipay", &event(), 31).await?);
    e = event();
    e.merchant_order_id = "2".into();
    e.event_id = "other".into();
    assert!(shop.accept_verified("alipay", &e, 30).await.is_err());
    assert!(shop.cancel_unpaid(1).await.is_err());
    assert!(shop.cancel_unpaid(2).await?);
    assert!(!shop.cancel_unpaid(2).await?);
    assert_eq!(shop.stock(7).await?, 2);
    Ok(())
}

async fn finish(store: Store) -> io::Result<()> {
    let shop = Shop::new(store.clone());
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store);
    let queue = MemoryOutbox::new();
    assert_eq!(shop.pending(0, 5).await?, [1]);
    let original = bank.credit(P, 2, 14, "shop:1", "purchase").await?;
    let (left, right) = tokio::try_join!(
        shop.fulfill(1, &bank, &mail, &queue),
        shop.fulfill(1, &bank, &mail, &queue)
    )?;
    assert_eq!(left, right);
    assert_eq!(left, original.operation_id);
    assert_eq!(shop.status(1).await?, OrderStatus::Fulfilled(left));
    assert_eq!(queue.stats().await?.pending, 1);
    assert_eq!(mail.list(P, 0, 4, 40).await?.len(), 1);
    assert_eq!(bank.balance(P, 2).await?, 14);
    assert!(shop.pending(0, 5).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn paid_orders_are_bound_before_effects() -> io::Result<()> {
    let store = Store::memory();
    start(store.clone()).await?;
    finish(store).await
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn reopen_after_credit_before_delivery() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let open = async || {
        liltwire_app::storage::Database::fjall(tmp.path(), "commerce", Default::default())
            .await
            .map(Store::database)
    };
    start(open().await?).await?;
    Bank::new(open().await?)
        .credit(P, 2, 14, "shop:1", "purchase")
        .await?;
    finish(open().await?).await
}

#[cfg(feature = "ops")]
#[tokio::test]
async fn audited_replays_reserve_the_operator_request_before_dispatch() -> io::Result<()> {
    use liltwire_app::{
        adapters::outbox::OutboxEvent,
        ops::{OperatorIdentity, Permission},
        repair::{ReplayBook, ReplayStatus},
    };
    use std::{sync::Arc, time::Duration};
    let q = Arc::new(MemoryOutbox::new());
    let event = OutboxEvent::new("shop.delivered", vec![7])?;
    let id = event.id;
    q.append(event).await?;
    let lease = q.claim("worker", Duration::from_secs(1)).await?.unwrap();
    q.dead_letter(&lease).await?;
    let store = Store::memory();
    let audit = ReplayBook::new(store.clone(), q.clone(), "delivery")?;
    let admin = OperatorIdentity {
        id: 9,
        permission: Permission::Admin,
    };
    assert!(
        audit
            .replay(
                OperatorIdentity {
                    permission: Permission::Support,
                    ..admin
                },
                7,
                id,
                20
            )
            .await
            .is_err()
    );
    assert_eq!(
        audit.replay(admin, 7, id, 20).await?,
        ReplayStatus::Replayed
    );
    let lease = q.claim("worker", Duration::from_secs(1)).await?.unwrap();
    q.dead_letter(&lease).await?;
    let restarted = ReplayBook::new(store.clone(), q.clone(), "delivery")?;
    assert_eq!(
        restarted.replay(admin, 7, id, 21).await?,
        ReplayStatus::Replayed
    );
    assert_eq!(q.stats().await?.dead, 1);
    assert_eq!(restarted.history(admin, 0, 10).await?[0].operator, 9);
    assert_eq!(restarted.replayed().await?, 1);
    // Simulate a crash immediately after recording the next replay intent.
    use liltwire_app::repair::ReplayRecord;
    store
        .update(
            "repair:v1:delivery",
            |log: &mut std::collections::BTreeMap<u64, ReplayRecord>| {
                log.insert(
                    8,
                    ReplayRecord {
                        request: 8,
                        operator: 9,
                        event: id,
                        at: 22,
                        status: ReplayStatus::Pending,
                    },
                );
                Ok(())
            },
        )
        .await?;
    assert!(restarted.replay(admin, 9, id, 23).await.is_err());
    assert!(restarted.resolve(admin, 8, 42).await.is_err());
    let reviewer = OperatorIdentity { id: 10, ..admin };
    assert!(restarted.resolve(reviewer, 8, 42).await?);
    assert!(!restarted.resolve(reviewer, 8, 42).await?);
    assert_eq!(q.stats().await?.dead, 1);
    assert_eq!(
        restarted.replay(admin, 9, id, 25).await?,
        ReplayStatus::Replayed
    );
    Ok(())
}

#[tokio::test]
async fn terminal_archive_keeps_receipts_and_all_three_uniqueness_checks() -> io::Result<()> {
    let store = Store::memory();
    start(store.clone()).await?;
    let shop = Shop::new(store.clone());
    assert_eq!(
        shop.archive(1, 7, 50).await.unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store.clone());
    let queue = MemoryOutbox::new();
    let op = shop.fulfill(1, &bank, &mail, &queue).await?;
    assert_eq!(shop.terminal_orders(0, 1).await?, [1]);
    assert_eq!(shop.terminal_orders(1, 1).await?, [2]);
    assert!(shop.archive(1, 7, 50).await?);
    assert!(!shop.archive(1, 8, 51).await?);
    assert!(shop.archive(2, 7, 50).await?);
    let stats = shop.stats().await?;
    assert_eq!(
        (stats.active, stats.archived, stats.available),
        (0, 2, 1024)
    );
    let audit = shop.archive_record(1).await?.unwrap();
    assert_eq!((audit.operator, audit.at), (7, 50));
    assert_eq!(shop.status(1).await?, OrderStatus::Fulfilled(op));
    assert_eq!(
        shop.expected(1).await?.provider_order_id.as_deref(),
        Some("tx1")
    );
    assert!(!shop.reserve(request(1)).await?);
    assert!(!shop.cancel_unpaid(2).await?);
    assert!(shop.cancel_unpaid(1).await.is_err());
    assert!(
        shop.reserve(Purchase {
            quantity: 1,
            ..request(1)
        })
        .await
        .is_err()
    );
    assert!(!shop.accept_verified("alipay", &event(), 52).await?);
    assert_eq!(shop.fulfill(1, &bank, &mail, &queue).await?, op);
    assert_eq!(bank.balance(P, 2).await?, 14);
    assert_eq!(queue.stats().await?.pending, 1);
    assert!(shop.reserve(request(3)).await?);
    for (tx, notice) in [("tx1", "new"), ("new", "notice-1")] {
        let other = PaymentEvent {
            merchant_order_id: "3".into(),
            provider_order_id: tx.into(),
            event_id: notice.into(),
            ..event()
        };
        assert_eq!(
            shop.accept_verified("alipay", &other, 53)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
    }
    assert_eq!(shop.status(3).await?, OrderStatus::Reserved);
    Ok(())
}

#[tokio::test]
async fn interrupted_archive_finishes_original_copy_and_retains_its_author() -> io::Result<()> {
    let s = Store::memory();
    start(s.clone()).await?;
    finish(s.clone()).await?;
    let shop = Shop::new(s.clone());
    let original = s.get("shop:v1").await?.unwrap();
    shop.archive(1, 5, 80).await?;
    let retired = s.get("shop:v1").await?.unwrap();
    // Recreate the crash point after copying the immutable keys but before
    // the active journal CAS. A retry must not replace the initial attribution.
    assert!(
        s.compare_exchange("shop:v1", Some(&retired), &original)
            .await?
    );
    assert_eq!(shop.archive_record(1).await?, None);
    assert_eq!(shop.stats().await?.archived, 0);
    assert!(shop.archive(1, 6, 90).await?);
    assert_eq!(shop.archive_record(1).await?.unwrap().operator, 5);
    assert_eq!(shop.stats().await?.archived, 1);
    assert_eq!(s.get("shop:v1").await?.unwrap(), retired);
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn archive_survives_reopen_and_parallel_retries() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let open = async || {
        liltwire_app::storage::Database::fjall(tmp.path(), "archive", Default::default())
            .await
            .map(Store::database)
    };
    {
        let store = open().await?;
        start(store.clone()).await?;
        finish(store.clone()).await?;
        let a = Shop::new(store.clone());
        let b = Shop::new(store);
        let (x, y) = tokio::try_join!(a.archive(1, 8, 60), b.archive(1, 7, 61))?;
        assert_ne!(x, y);
    }
    let shop = Shop::new(open().await?);
    assert!(matches!(shop.status(1).await?, OrderStatus::Fulfilled(_)));
    assert_eq!(shop.stats().await?.archived, 1);
    assert_eq!(shop.terminal_orders(0, 10).await?, [2]);
    assert!(!shop.reserve(request(1)).await?);
    assert!(!shop.accept_verified("alipay", &event(), 90).await?);
    Ok(())
}

#[tokio::test]
async fn reconcile_detects_a_lost_reply_and_a_mismatched_bank_without_posting() -> io::Result<()> {
    use liltwire_app::commerce::Settlement;
    let store = Store::memory();
    start(store.clone()).await?;
    let shop = Shop::new(store.clone());
    let bank = Bank::new(store.clone());
    assert_eq!(shop.settlement(1, &bank).await?, Settlement::AwaitingCredit);
    assert_eq!(shop.settlement(2, &bank).await?, Settlement::Unpaid);
    assert_eq!(bank.balance(P, 2).await?, 0);
    let id = bank
        .credit(P, 2, 14, "shop:1", "purchase")
        .await?
        .operation_id;
    assert_eq!(shop.settlement(1, &bank).await?, Settlement::Delivering(id));
    let mail = Mailbox::new(store.clone());
    shop.fulfill(1, &bank, &mail, &MemoryOutbox::new()).await?;
    shop.archive(1, 7, 100).await?;
    assert_eq!(shop.settlement(1, &bank).await?, Settlement::Confirmed(id));
    let wrong = Bank::memory();
    assert_eq!(
        shop.settlement(1, &wrong).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    wrong.credit(P, 2, 13, "shop:1", "purchase").await?;
    assert_eq!(
        shop.settlement(1, &wrong).await.unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    Ok(())
}

#[cfg(feature = "ops")]
mod reversals {
    use super::*;
    use liltwire_app::{
        commerce::{ReversalKind, ReversalNotice, ReversalState},
        ops::{OperatorIdentity, Permission},
    };

    fn actor(id: u64) -> OperatorIdentity {
        OperatorIdentity {
            id,
            permission: Permission::Admin,
        }
    }
    fn notice() -> ReversalNotice {
        ReversalNotice {
            order: 1,
            kind: ReversalKind::Refund,
            provider: "alipay".into(),
            transaction: "tx1".into(),
            reference: "refund-1".into(),
            amount: Money::new("USD", 200).unwrap(),
            payer: Some("verified".into()),
            environment: None,
        }
    }

    #[tokio::test]
    async fn archived_refund_is_reviewed_before_any_debit_and_replays_one_operation()
    -> io::Result<()> {
        let store = Store::memory();
        let shop = Shop::new(store.clone());
        start(store.clone()).await?;
        assert!(shop.open_reversal(actor(1), &notice(), 60).await.is_err());
        finish(store.clone()).await?;
        shop.archive(1, 7, 50).await?;
        let bank = Bank::new(store);
        for mismatch in [
            ReversalNotice {
                amount: Money::new("USD", 100).unwrap(),
                ..notice()
            },
            ReversalNotice {
                transaction: "wrong".into(),
                ..notice()
            },
            ReversalNotice {
                provider: "apple".into(),
                ..notice()
            },
            ReversalNotice {
                environment: Some("test".into()),
                ..notice()
            },
            ReversalNotice {
                payer: None,
                ..notice()
            },
        ] {
            assert!(shop.open_reversal(actor(1), &mismatch, 60).await.is_err());
        }
        assert!(shop.open_reversal(actor(1), &notice(), 60).await?);
        assert!(!shop.open_reversal(actor(1), &notice(), 61).await?);
        assert!(
            shop.open_reversal(
                actor(1),
                &ReversalNotice {
                    kind: ReversalKind::Chargeback,
                    ..notice()
                },
                61
            )
            .await
            .is_err()
        );
        assert!(shop.apply_reversal(1, &bank).await.is_err());
        assert!(shop.approve_reversal(actor(1), 1, 10, 65).await.is_err());
        assert!(
            shop.approve_reversal(
                OperatorIdentity {
                    id: 2,
                    permission: Permission::Support
                },
                1,
                10,
                65
            )
            .await
            .is_err()
        );
        assert!(shop.approve_reversal(actor(2), 1, 10, 65).await?);
        assert!(!shop.approve_reversal(actor(2), 1, 10, 65).await?);
        assert!(shop.approve_reversal(actor(3), 1, 11, 66).await.is_err());
        assert_eq!(bank.balance(P, 2).await?, 14);
        assert!(shop.apply_reversal(1, &Bank::memory()).await.is_err());
        let (a, b) =
            tokio::try_join!(shop.apply_reversal(1, &bank), shop.apply_reversal(1, &bank))?;
        assert_eq!(a, b);
        assert!(matches!(a, ReversalState::Recovered(_)));
        assert_eq!(bank.balance(P, 2).await?, 0);
        assert!(matches!(shop.status(1).await?, OrderStatus::Fulfilled(_)));
        assert_eq!(shop.stock(7).await?, 2);
        assert_eq!(shop.reversal(1).await?.review.unwrap().operator, 2);
        assert!(shop.unresolved_reversals(1, 0, 32).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn chargeback_with_insufficient_units_keeps_original_decision() -> io::Result<()> {
        let s = Store::memory();
        start(s.clone()).await?;
        finish(s.clone()).await?;
        let bank = Bank::new(s.clone());
        let shop = Shop::new(s);
        bank.debit(P, 2, 1, "spent", "item").await?;
        shop.open_reversal(
            actor(1),
            &ReversalNotice {
                kind: ReversalKind::Chargeback,
                ..notice()
            },
            60,
        )
        .await?;
        shop.approve_reversal(actor(2), 1, 10, 65).await?;
        let decision = shop.apply_reversal(1, &bank).await?;
        assert!(matches!(decision, ReversalState::Insufficient(_)));
        bank.credit(P, 2, 1, "later", "bonus").await?;
        assert_eq!(shop.apply_reversal(1, &bank).await?, decision);
        assert_eq!(bank.balance(P, 2).await?, 14);
        assert_eq!(shop.unresolved_reversals(1, 0, 32).await?[0].order, 1);
        assert!(shop.resolve_reversal(actor(3), 1, 11, 70).await?);
        assert!(!shop.resolve_reversal(actor(3), 1, 11, 70).await?);
        let case = shop.reversal(1).await?;
        assert_eq!(case.state, decision);
        assert_eq!(case.resolution.unwrap().ticket, 11);
        assert!(shop.unresolved_reversals(1, 0, 32).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn partial_refund_reconciles_a_lost_reply_and_excludes_another_case() -> io::Result<()> {
        let store = Store::memory();
        start(store.clone()).await?;
        finish(store.clone()).await?;
        let shop = Shop::new(store.clone());
        let bank = Bank::new(store);
        let partial = ReversalNotice {
            kind: ReversalKind::PartialRefund { quantity: 1 },
            amount: Money::new("USD", 100).unwrap(),
            ..notice()
        };
        shop.open_reversal(actor(1), &partial, 60).await?;
        let other = ReversalNotice {
            reference: "different".into(),
            ..partial
        };
        assert_eq!(
            shop.open_reversal(actor(1), &other, 61)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        shop.approve_reversal(actor(2), 1, 10, 65).await?;
        let receipt = bank
            .debit(P, 2, 7, "shop:reversal:1", "partial_refund")
            .await?;
        assert_eq!(
            shop.apply_reversal(1, &bank).await?,
            ReversalState::Recovered(receipt.operation_id)
        );
        assert_eq!(bank.balance(P, 2).await?, 7);
        // Existing Postcard discriminants are part of the durable journal format.
        assert_eq!(postcard::to_allocvec(&ReversalKind::Refund).unwrap(), [0]);
        assert_eq!(
            postcard::to_allocvec(&ReversalKind::Chargeback).unwrap(),
            [1]
        );
        Ok(())
    }

    #[cfg(feature = "fjall")]
    #[tokio::test]
    async fn partial_refund_requires_exact_items_and_replays_after_restart() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let open = async || {
            liltwire_app::storage::Database::fjall(tmp.path(), "partial", Default::default())
                .await
                .map(Store::database)
        };
        let refund = |quantity, amount| ReversalNotice {
            kind: ReversalKind::PartialRefund { quantity },
            amount: Money::new("USD", amount).unwrap(),
            ..notice()
        };
        {
            let store = open().await?;
            let shop = Shop::new(store.clone());
            start(store.clone()).await?;
            assert!(
                shop.open_reversal(actor(1), &refund(1, 100), 60)
                    .await
                    .is_err()
            );
            finish(store.clone()).await?;
            shop.archive(1, 7, 50).await?;
            for bad in [
                refund(0, 100),
                refund(2, 200),
                refund(3, 300),
                refund(1, 99),
                refund(1, 101),
                ReversalNotice {
                    amount: Money::new("EUR", 100).unwrap(),
                    ..refund(1, 100)
                },
            ] {
                assert!(shop.open_reversal(actor(1), &bad, 60).await.is_err());
            }
            assert!(shop.open_reversal(actor(1), &refund(1, 100), 60).await?);
            assert!(!shop.open_reversal(actor(1), &refund(1, 100), 61).await?);
            assert!(shop.open_reversal(actor(1), &notice(), 61).await.is_err());
            assert!(shop.approve_reversal(actor(1), 1, 10, 65).await.is_err());
            shop.approve_reversal(actor(2), 1, 10, 65).await?;
            let bank = Bank::new(store);
            let (a, b) =
                tokio::try_join!(shop.apply_reversal(1, &bank), shop.apply_reversal(1, &bank))?;
            assert_eq!(a, b);
            assert!(matches!(a, ReversalState::Recovered(_)));
        }
        let store = open().await?;
        let bank = Bank::new(store.clone());
        let shop = Shop::new(store);
        assert!(matches!(
            shop.apply_reversal(1, &bank).await?,
            ReversalState::Recovered(_)
        ));
        assert_eq!(bank.balance(P, 2).await?, 7);
        assert_eq!(shop.stock(7).await?, 2);
        assert_eq!(
            shop.reversal(1).await?.kind,
            ReversalKind::PartialRefund { quantity: 1 }
        );
        Ok(())
    }

    #[cfg(feature = "fjall")]
    #[tokio::test]
    async fn reconcile_after_a_lost_debit_reply_and_restart() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let open = async || {
            liltwire_app::storage::Database::fjall(tmp.path(), "reversal", Default::default())
                .await
                .map(Store::database)
        };
        {
            let store = open().await?;
            start(store.clone()).await?;
            finish(store.clone()).await?;
            let shop = Shop::new(store.clone());
            shop.open_reversal(actor(1), &notice(), 60).await?;
            shop.approve_reversal(actor(2), 1, 10, 65).await?;
            Bank::new(store)
                .debit(P, 2, 14, "shop:reversal:1", "refund")
                .await?;
        }
        let store = open().await?;
        let bank = Bank::new(store.clone());
        let shop = Shop::new(store);
        assert_eq!(
            shop.unresolved_reversals(1, 0, 8).await?[0].state,
            ReversalState::Approved
        );
        assert_eq!(
            shop.apply_reversal(1, &bank).await?,
            ReversalState::Recovered(2)
        );
        assert_eq!(bank.balance(P, 2).await?, 0);
        Ok(())
    }
}
