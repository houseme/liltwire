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
