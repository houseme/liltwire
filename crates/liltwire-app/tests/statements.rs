#![cfg(feature = "statements")]
use liltwire_app::{
    adapters::outbox::MemoryOutbox,
    commerce::{
        OrderStatus, Product, Purchase, Shop,
        statement::{Difference, Source, Statement, Totals},
    },
    economy::{Bank, Economy},
    mailbox::Mailbox,
    profile::Store,
    providers::payment::{Money, PaymentEvent, PaymentStatus},
};
use std::io;
const WX: &str = include_str!("fixtures/wechat-all.csv");
const ALI: &str = include_str!("fixtures/alipay-trade.csv");
const DATE: &str = "2026-12-01";
const PLAYER: (u32, u32, u64) = (1, 2, 3);
const WECHAT: Source<'static> = Source::WechatPay {
    merchant: "1234567890",
    app: "wx_fixture",
};
const ALIPAY: Source<'static> = Source::Alipay {
    account: "2088000000000001",
};
const WX_TOTAL: Totals = Totals {
    rows: 2,
    charges: 1000,
    refunds: 400,
};
const ALI_TOTAL: Totals = Totals {
    rows: 4,
    charges: 3000,
    refunds: 300,
};

async fn seed(channel: &str) -> io::Result<(Shop, Bank)> {
    let store = Store::memory();
    let bank = Bank::new(store.clone());
    let shop = seed_in(channel, store, &bank).await?;
    Ok((shop, bank))
}
async fn seed_in(channel: &str, store: Store, bank: &dyn Economy) -> io::Result<Shop> {
    let shop = Shop::new(store.clone());
    shop.publish(
        Product {
            sku: 1,
            currency: 1,
            units: 100,
            revision: 1,
            price: Money::new("CNY", 1000).unwrap(),
        },
        4,
    )
    .await?;
    let mail = Mailbox::new(store);
    for id in 1..=3 {
        shop.reserve(Purchase {
            order: id,
            sku: 1,
            quantity: 1,
            player: PLAYER,
            revision: 1,
            environment: None,
            payer: None,
            provider: channel.into(),
        })
        .await?;
        if id == 2 {
            continue;
        }
        let event = PaymentEvent {
            merchant_order_id: id.to_string(),
            event_id: format!("e-{id}"),
            provider_order_id: format!("tx-{id}"),
            status: PaymentStatus::Succeeded,
            amount: Money::new("CNY", 1000).unwrap(),
            original_provider_order_id: None,
            payer_id: None,
            product_id: Some("1".into()),
            quantity: 1,
            environment: None,
            occurred_at: None,
        };
        shop.accept_verified(channel, &event, 1).await?;
        shop.fulfill(id, bank, &mail, &MemoryOutbox::new()).await?;
    }
    shop.archive(1, 777, 3).await?;
    Ok(shop)
}
#[tokio::test]
async fn discounted_payment_uses_order_total_and_refund_is_read_only() -> io::Result<()> {
    let (shop, bank) = seed("wechatpay").await?;
    let statement = Statement::parse(WECHAT, DATE, WX.as_bytes(), WX_TOTAL)?;
    let report = shop.compare_statement(&statement, &[1], &bank).await?;
    assert_eq!(report.matched, 1);
    assert_eq!(report.issues[0].reason, Difference::RefundReview);
    assert_eq!(report.issues.len(), 1);
    assert_eq!(
        shop.compare_statement(&statement, &[1], &bank).await?,
        report
    );
    assert_eq!(bank.balance(PLAYER, 1).await?, 200);
    let lost = shop
        .compare_statement(&statement, &[1], &Bank::new(Store::memory()))
        .await?;
    assert!(
        lost.issues
            .iter()
            .any(|i| i.reason == Difference::LedgerMismatch)
    );
    Ok(())
}
#[tokio::test]
async fn gbk_and_utf8_find_both_directions_without_granting() -> io::Result<()> {
    let (shop, bank) = seed("alipay").await?;
    let (gbk, _, bad) = encoding_rs::GBK.encode(ALI);
    assert!(!bad);
    for bytes in [ALI.as_bytes(), &*gbk] {
        let stmt = Statement::parse(ALIPAY, DATE, bytes, ALI_TOTAL)?;
        let r = shop.compare_statement(&stmt, &[1, 3], &bank).await?;
        assert_eq!(r.matched, 1);
        let reasons: Vec<_> = r.issues.iter().map(|i| i.reason).collect();
        assert_eq!(
            reasons,
            [
                Difference::UnboundCharge,
                Difference::UnknownOrder,
                Difference::RefundReview,
                Difference::MissingFromStatement
            ]
        );
        assert_eq!(shop.status(2).await?, OrderStatus::Reserved);
        assert_eq!(bank.balance(PLAYER, 1).await?, 200);
    }
    Ok(())
}

#[test]
fn reject_malformed_scope_totals_decimals_duplicates_and_truncation() {
    for input in [
        WX.replace("wx_fixture", "other"),
        WX.replace("1234567890", "0000000000"),
        WX.replace(DATE, "2026-12-02"),
        WX.replace("10.00", "10.001"),
        WX.replace("CNY", "USD"),
        WX.replace("0.03", "0.05"),
        WX.replace("SUCCESS", "UNKNOWN"),
        WX.lines().take(3).collect::<Vec<_>>().join("\n"),
    ] {
        assert!(Statement::parse(WECHAT, DATE, input.as_bytes(), WX_TOTAL).is_err());
    }
    for input in [
        ALI.replace("2088000000000001", "other"),
        ALI.replace("tx-2", "tx-1"),
        ALI.replace(",2,交易", ",1,交易"),
        ALI.replace("10.00,", "1e1,"),
        ALI.replace("商家实收", "订单金额"),
        ALI.replace("退款批次号", "未知"),
        ALI.replace("2026-12-01 10:01:01", "2026-12-02 10:01:01"),
    ] {
        assert!(Statement::parse(ALIPAY, DATE, input.as_bytes(), ALI_TOTAL).is_err());
    }
    assert!(Statement::parse(ALIPAY, DATE, ALI.as_bytes(), WX_TOTAL).is_err());
}

#[cfg(feature = "ops")]
#[tokio::test]
async fn partial_refund_must_match_independent_reversal_and_ledger() -> io::Result<()> {
    use liltwire_app::{
        commerce::{ReversalKind, ReversalNotice},
        ops::{OperatorIdentity, Permission},
    };
    let actor = |id| OperatorIdentity {
        id,
        permission: Permission::Admin,
    };
    let (shop, bank) = seed("wechatpay").await?;
    let stmt = Statement::parse(WECHAT, DATE, WX.as_bytes(), WX_TOTAL)?;
    let evidence = ReversalNotice {
        order: 1,
        provider: "wechatpay".into(),
        transaction: "tx-1".into(),
        reference: "wx-ref-1".into(),
        kind: ReversalKind::AmountRefund { minor_units: 400 },
        amount: Money::new("CNY", 400).unwrap(),
        payer: None,
        environment: None,
    };
    let (case, _) = shop.open_reversal_case(actor(1), &evidence, 10).await?;
    shop.approve_reversal(actor(2), case, 99, 20).await?;
    assert_eq!(shop.compare_statement(&stmt, &[1], &bank).await?.matched, 1);
    shop.apply_reversal(case, &bank).await?;
    let result = shop.compare_statement(&stmt, &[1], &bank).await?;
    assert!(result.issues.is_empty());
    assert_eq!(result.matched, 2);
    assert_eq!(bank.balance(PLAYER, 1).await?, 160);
    Ok(())
}

#[tokio::test]
async fn conflicting_evidence_never_mutates_orders_or_ledger() -> io::Result<()> {
    let (shop, bank) = seed("wechatpay").await?;
    let inspect = async |input: String, totals| {
        let bill = Statement::parse(WECHAT, DATE, input.as_bytes(), totals)?;
        shop.compare_statement(&bill, &[1], &bank).await
    };
    let bad_tx = inspect(WX.replace("tx-1", "other"), WX_TOTAL).await?;
    assert_eq!(bad_tx.issues[0].reason, Difference::BindingMismatch);
    let price = inspect(
        WX.replace("10.00", "10.01"),
        Totals {
            charges: 1001,
            ..WX_TOTAL
        },
    )
    .await?;
    assert_eq!(price.issues[0].reason, Difference::AmountMismatch);
    let waiting = inspect(
        WX.replace("ORIGINAL,`SUCCESS", "ORIGINAL,`PROCESSING"),
        WX_TOTAL,
    )
    .await?;
    assert_eq!(waiting.issues[0].reason, Difference::RefundUnconfirmed);
    let original = Statement::parse(WECHAT, DATE, WX.as_bytes(), WX_TOTAL)?;
    assert!(
        shop.compare_statement(&original, &[1, 1], &bank)
            .await
            .is_err()
    );
    shop.cancel_unpaid(2).await?;
    let cancelled = inspect(WX.replace("tx-1,`1", "tx-2,`2"), WX_TOTAL).await?;
    assert_eq!(cancelled.issues[0].reason, Difference::CancelledCharge);
    assert_eq!(shop.status(2).await?, OrderStatus::Cancelled);
    assert_eq!(bank.balance(PLAYER, 1).await?, 200);
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an empty, dedicated PostgreSQL test database"]
async fn postgres_trade_statement_checks_archived_orders_without_posting()
-> Result<(), Box<dyn std::error::Error>> {
    use liltwire_app::{economy::SqlBank, storage::Database};
    let url = std::env::var("LILTWIRE_TEST_POSTGRES")?;
    let pool = sqlx::PgPool::connect(&url).await?;
    let bank = SqlBank::postgres(pool);
    bank.ensure_schema().await?;
    let store = Store::database(Database::postgres(&url, "bill_test", Default::default()).await?);
    let shop = seed_in("alipay", store, &bank).await?;
    let bill = Statement::parse(ALIPAY, DATE, ALI.as_bytes(), ALI_TOTAL)?;
    let result = shop.compare_statement(&bill, &[1, 3], &bank).await?;
    assert_eq!(result.matched, 1);
    assert_eq!(result.issues.len(), 4);
    assert_eq!(bank.balance(PLAYER, 1).await?, 200);
    assert_eq!(shop.status(2).await?, OrderStatus::Reserved);
    Ok(())
}
