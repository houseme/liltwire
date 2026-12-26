#![cfg(feature = "commerce")]
use liltwire_app::{
    adapters::outbox::{MemoryOutbox, OutboxEvent, OutboxStore},
    commerce::{NotificationScope, OrderStatus, Product, Purchase, Shop},
    economy::{Bank, Economy},
    mailbox::Mailbox,
    profile::Store,
    providers::{
        ProviderError, ProviderResult,
        payment::{
            Money, NotificationRequest, PaymentCapabilities, PaymentEvent, PaymentProvider,
            PaymentRegistry, PaymentStatus,
        },
    },
};
use std::{io, time::Duration};

struct Channel;
#[async_trait::async_trait]
impl PaymentProvider for Channel {
    fn name(&self) -> &str {
        "local"
    }
    fn capabilities(&self) -> PaymentCapabilities {
        PaymentCapabilities {
            notification: true,
            ..Default::default()
        }
    }
    async fn verify_notification(
        &self,
        request: NotificationRequest,
    ) -> ProviderResult<PaymentEvent> {
        let body = request.body.as_ref();
        if body == b"unsigned" {
            return Err(ProviderError::InvalidSignature);
        }
        let id = if body == b"next" { "2" } else { "1" };
        Ok(PaymentEvent {
            event_id: format!("event-{id}"),
            merchant_order_id: id.to_owned(),
            provider_order_id: format!("charge-{id}"),
            original_provider_order_id: None,
            payer_id: Some("payer".into()),
            environment: Some(if body == b"sandbox" { "test" } else { "live" }.into()),
            product_id: (body != b"total").then(|| "7".into()),
            quantity: 1,
            status: if body == b"pending" {
                PaymentStatus::Pending
            } else if body == b"refunded" {
                PaymentStatus::Refunded
            } else {
                PaymentStatus::Succeeded
            },
            amount: Money::new("USD", if body == b"wrong" { 99 } else { 100 })?,
            occurred_at: None,
        })
    }
}

const PLAYER: (u32, u32, u64) = (1, 1, 5);

async fn reserve(shop: &Shop) -> io::Result<()> {
    shop.publish(
        Product {
            sku: 7,
            revision: 1,
            price: Money::new("USD", 100).unwrap(),
            currency: 7,
            units: 10,
        },
        2,
    )
    .await?;
    for order in 1..=2 {
        shop.reserve(Purchase {
            order,
            player: PLAYER,
            sku: 7,
            revision: 1,
            quantity: 1,
            provider: "local".into(),
            payer: Some("payer".into()),
            environment: Some("live".into()),
        })
        .await?;
    }
    Ok(())
}

fn notification(body: &'static str) -> NotificationRequest {
    NotificationRequest::new(
        "POST".parse().unwrap(),
        "/payment".parse().unwrap(),
        Default::default(),
        body,
    )
}

#[tokio::test]
async fn only_verified_success_can_advance_a_frozen_order() -> io::Result<()> {
    let shop = Shop::new(Store::memory());
    reserve(&shop).await?;
    let registry = PaymentRegistry::new();
    registry.register(Channel).unwrap();
    for body in ["unsigned", "wrong", "refunded", "sandbox", "total"] {
        assert!(
            shop.accept_notification(
                &registry,
                "local",
                NotificationScope::Product,
                notification(body),
                20
            )
            .await
            .is_err()
        );
        assert_eq!(shop.status(1).await?, OrderStatus::Reserved);
    }
    let callback = || {
        shop.accept_notification(
            &registry,
            "local",
            NotificationScope::OrderTotal,
            notification("total"),
            20,
        )
    };
    let (a, b) = tokio::join!(callback(), callback());
    assert_ne!(a.unwrap().1, b.unwrap().1);
    assert_eq!(shop.status(1).await?, OrderStatus::Paid);
    Ok(())
}

#[tokio::test]
async fn queue_outage_after_credit_recovers_mail_and_delivery_once() -> io::Result<()> {
    let store = Store::memory();
    let shop = Shop::new(store.clone());
    reserve(&shop).await?;
    let registry = PaymentRegistry::new();
    registry.register(Channel).unwrap();
    for body in ["first", "next"] {
        shop.accept_notification(
            &registry,
            "local",
            NotificationScope::Product,
            notification(body),
            20,
        )
        .await
        .unwrap();
    }
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store);
    let queue = MemoryOutbox::with_capacity(2)?;
    for n in 0..2 {
        queue.append(OutboxEvent::new("filler", vec![n])?).await?;
    }
    let blocked = shop.recover_pending(0, 4, &bank, &mail, &queue).await?;
    assert_eq!(blocked.len(), 2);
    assert!(
        blocked
            .iter()
            .all(|(_, v)| matches!(v, Err(e) if e.kind() == io::ErrorKind::WouldBlock))
    );
    assert_eq!(bank.balance(PLAYER, 7).await?, 20);
    for _ in 0..2 {
        let lease = queue
            .claim("worker", Duration::from_secs(10))
            .await?
            .unwrap();
        assert!(queue.ack(&lease).await?);
    }
    let (a, b) = tokio::try_join!(
        shop.recover_pending(0, 4, &bank, &mail, &queue),
        shop.recover_pending(0, 4, &bank, &mail, &queue)
    )?;
    for (order, result) in a.into_iter().chain(b) {
        assert_eq!(shop.status(order).await?, OrderStatus::Fulfilled(result?));
    }
    assert!(shop.pending(0, 4).await?.is_empty());
    assert_eq!(queue.stats().await?.pending, 2);
    assert_eq!(mail.list(PLAYER, 0, 4, 30).await?.len(), 2);
    assert_eq!(bank.balance(PLAYER, 7).await?, 20);
    Ok(())
}

macro_rules! sql {
    ($feature:literal, $backend:ident, $pool:ty, $var:literal) => {
        #[cfg(feature=$feature)]
        #[tokio::test]
        #[ignore = "requires a fresh isolated SQL database for merchant, ledger and outbox"]
        async fn $backend() -> Result<(), Box<dyn std::error::Error>> {
            use liltwire_app::{
                adapters::outbox::SqlOutbox,
                economy::{PurchaseCredit, SqlBank},
                storage::Database,
            };
            let url = std::env::var($var)?;
            let store =
                Store::database(Database::$backend(&url, "checkout", Default::default()).await?);
            let shop = Shop::new(store.clone());
            reserve(&shop).await?;
            let registry = PaymentRegistry::new();
            registry.register(Channel)?;
            let accept = || {
                shop.accept_notification(
                    &registry,
                    "local",
                    NotificationScope::Product,
                    notification("first"),
                    20,
                )
            };
            assert_eq!(accept().await?, (1, true));
            // Lose the result after the native transaction, before advancing the shop journal.
            let pool = <$pool>::connect(&url).await?;
            let bank = SqlBank::$backend(pool.clone());
            bank.ensure_schema().await?;
            let receipt = bank
                .credit_purchase(&PurchaseCredit {
                    order: 1,
                    player: PLAYER,
                    currency: 7,
                    units: 10,
                    provider: "local".into(),
                    transaction: "charge-1".into(),
                    notification: "event-1".into(),
                })
                .await?;
            pool.close().await;
            assert_eq!(accept().await?, (1, false));
            let reopened =
                Store::database(Database::$backend(&url, "checkout", Default::default()).await?);
            let shop = Shop::new(reopened.clone());
            let mail = Mailbox::new(reopened);
            let pool = <$pool>::connect(&url).await?;
            let bank = SqlBank::$backend(pool.clone());
            let queue = SqlOutbox::$backend(pool);
            assert_eq!(bank.purchase_receipt(1).await?, Some(receipt));
            let (a, b) = tokio::try_join!(
                shop.fulfill(1, &bank, &mail, &queue),
                shop.fulfill(1, &bank, &mail, &queue)
            )?;
            assert_eq!((a, b), (receipt.operation_id, receipt.operation_id));
            assert_eq!(bank.balance(PLAYER, 7).await?, 10);
            assert_eq!(mail.list(PLAYER, 0, 4, 30).await?.len(), 1);
            assert_eq!(shop.status(1).await?, OrderStatus::Fulfilled(a));
            use liltwire_app::commerce::Settlement;
            assert_eq!(shop.settlement(1, &bank).await?, Settlement::Confirmed(a));
            assert!(shop.archive(1, 88, 50).await?);
            assert_eq!(accept().await?, (1, false));
            assert_eq!(shop.settlement(1, &bank).await?, Settlement::Confirmed(a));
            #[cfg(feature = "ops")]
            {
                use liltwire_app::{
                    commerce::{ReversalKind, ReversalNotice, ReversalState},
                    ops::{OperatorIdentity, Permission},
                };
                let actor = |id| OperatorIdentity {
                    id,
                    permission: Permission::Admin,
                };
                let notice = ReversalNotice {
                    order: 1,
                    kind: ReversalKind::Refund,
                    transaction: "charge-1".into(),
                    reference: "refund-1".into(),
                    provider: "local".into(),
                    amount: Money::new("USD", 100)?,
                    payer: Some("payer".into()),
                    environment: Some("live".into()),
                };
                assert!(shop.open_reversal(actor(1), &notice, 51).await?);
                shop.approve_reversal(actor(2), 1, 9, 52).await?;
                let (x, y) =
                    tokio::try_join!(shop.apply_reversal(1, &bank), shop.apply_reversal(1, &bank))?;
                assert_eq!(x, y);
                assert!(matches!(x, ReversalState::Recovered(_)));
                assert_eq!(bank.balance(PLAYER, 7).await?, 0);
                assert_eq!(bank.purchase_receipt(1).await?, Some(receipt));
                // A second paid order is withheld before the native SQL credit.
                shop.accept_notification(
                    &registry,
                    "local",
                    NotificationScope::Product,
                    notification("next"),
                    53,
                )
                .await?;
                shop.hold_dispute(actor(1), 2, 10, 54, &bank).await?;
                assert!(shop.fulfill(2, &bank, &mail, &queue).await.is_err());
                shop.decide_dispute(
                    actor(2),
                    2,
                    10,
                    liltwire_app::commerce::DisputeOutcome::Withhold,
                    55,
                )
                .await?;
                assert!(shop.archive(2, 88, 56).await?);
                assert_eq!(shop.settlement(2, &bank).await?, Settlement::Withheld);
                assert!(bank.purchase_receipt(2).await?.is_none());
                assert_eq!(bank.balance(PLAYER, 7).await?, 0);
                assert_eq!(mail.list(PLAYER, 0, 4, 60).await?.len(), 1);
            }
            assert_eq!(queue.stats().await?.pending, 2);
            let mut topics = vec![];
            for _ in 0..2 {
                let lease = queue
                    .claim("verify", Duration::from_secs(5))
                    .await?
                    .unwrap();
                topics.push(lease.event.topic.clone());
                assert!(queue.ack(&lease).await?);
            }
            topics.sort();
            assert_eq!(topics, ["economy.fulfilled", "shop.delivered"]);
            Ok(())
        }
    };
}
sql!("postgres", postgres, sqlx::PgPool, "LILTWIRE_TEST_POSTGRES");
sql!("mysql", mysql, sqlx::MySqlPool, "LILTWIRE_TEST_MYSQL");

#[tokio::test]
async fn callback_storm_and_late_pending_preserve_one_delivery() -> io::Result<()> {
    let store = Store::memory();
    let shop = Shop::new(store.clone());
    reserve(&shop).await?;
    let registry = PaymentRegistry::new();
    registry.register(Channel).unwrap();
    let accept = |body| {
        shop.accept_notification(
            &registry,
            "local",
            NotificationScope::Product,
            notification(body),
            20,
        )
    };
    let accepted = futures_util::future::join_all((0..100).map(|_| accept("first"))).await;
    let mut fresh = 0;
    for result in accepted {
        let (id, first) = result.unwrap();
        assert_eq!(id, 1);
        fresh += usize::from(first);
    }
    assert_eq!(fresh, 1);
    let bank = Bank::new(store.clone());
    let mail = Mailbox::new(store);
    let queue = MemoryOutbox::new();
    let op = shop.fulfill(1, &bank, &mail, &queue).await?;
    for body in ["pending", "wrong", "sandbox", "unsigned"] {
        assert!(accept(body).await.is_err());
    }
    assert_eq!(accept("first").await.unwrap(), (1, false));
    assert_eq!(shop.fulfill(1, &bank, &mail, &queue).await?, op);
    assert_eq!(shop.status(1).await?, OrderStatus::Fulfilled(op));
    assert_eq!(bank.balance(PLAYER, 7).await?, 10);
    assert_eq!(mail.list(PLAYER, 0, 4, 30).await?.len(), 1);
    assert_eq!(queue.stats().await?.pending, 1);
    Ok(())
}
