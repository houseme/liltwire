#![cfg(any(feature = "postgres", feature = "mysql"))]

use liltwire_adapters::outbox::{OutboxStore, SqlOutbox};
use liltwire_economy::{Economy, PurchaseCredit, SqlBank};
use std::io;

fn credit() -> PurchaseCredit {
    PurchaseCredit {
        order: 55,
        player: (1, 2, 3),
        currency: 4,
        units: 7,
        provider: "channel".into(),
        transaction: "trade-1".into(),
        notification: "event-1".into(),
    }
}

async fn exercise(bank: SqlBank, queue: SqlOutbox) -> io::Result<()> {
    bank.ensure_schema().await?;
    let original = credit();
    let (a, b) = tokio::try_join!(
        bank.credit_purchase(&original),
        bank.credit_purchase(&original)
    )?;
    assert_eq!(a, b);
    assert_eq!(bank.purchase_receipt(55).await?, Some(a));
    assert_eq!(
        bank.lookup_purchase(&original).await?,
        Some((a.operation_id, liltwire_economy::TransferState::Committed))
    );
    for mismatched in [
        PurchaseCredit {
            provider: "other".into(),
            ..credit()
        },
        PurchaseCredit {
            notification: "mismatched".into(),
            ..credit()
        },
        PurchaseCredit {
            transaction: "different".into(),
            ..credit()
        },
        PurchaseCredit {
            units: 8,
            ..credit()
        },
    ] {
        assert_eq!(
            bank.lookup_purchase(&mismatched).await.unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
    }
    for bad in [
        PurchaseCredit {
            order: 56,
            notification: "event-2".into(),
            ..credit()
        },
        PurchaseCredit {
            order: 57,
            transaction: "trade-3".into(),
            ..credit()
        },
        PurchaseCredit {
            transaction: "trade-2".into(),
            ..credit()
        },
        PurchaseCredit {
            units: 9,
            ..credit()
        },
        PurchaseCredit {
            player: (1, 2, 4),
            ..credit()
        },
    ] {
        assert_eq!(
            bank.credit_purchase(&bad).await.unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
    }
    assert!(bank.purchase_receipt(56).await?.is_none());
    assert_eq!(bank.balance((1, 2, 3), 4).await?, 7);
    assert_eq!(bank.balance((1, 2, 4), 4).await?, 0);
    assert_eq!(queue.stats().await?.pending, 1);
    let left = PurchaseCredit {
        order: 60,
        transaction: "same-charge".into(),
        notification: "left".into(),
        ..credit()
    };
    let right = PurchaseCredit {
        order: 61,
        notification: "right".into(),
        ..left.clone()
    };
    let (a, b) = tokio::join!(bank.credit_purchase(&left), bank.credit_purchase(&right));
    assert_ne!(a.is_ok(), b.is_ok());
    assert_eq!(bank.purchase_receipt(60).await?, a.as_ref().ok().copied());
    assert_eq!(bank.purchase_receipt(61).await?, b.as_ref().ok().copied());
    assert_eq!(
        a.err().or(b.err()).unwrap().kind(),
        io::ErrorKind::AlreadyExists
    );
    let overflow = PurchaseCredit {
        order: 62,
        transaction: "overflow".into(),
        notification: "notice-overflow".into(),
        units: u64::MAX,
        ..credit()
    };
    assert!(bank.credit_purchase(&overflow).await.is_err());
    assert_eq!(bank.purchase_receipt(62).await?, None);
    assert_eq!(bank.lookup_purchase(&overflow).await?, None);
    assert_eq!(bank.balance((1, 2, 3), 4).await?, 14);
    assert_eq!(queue.stats().await?.pending, 2);
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an empty, disposable LILTWIRE_TEST_POSTGRES"]
async fn postgres() -> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::PgPool::connect(&std::env::var("LILTWIRE_TEST_POSTGRES")?).await?;
    exercise(SqlBank::postgres(pool.clone()), SqlOutbox::postgres(pool)).await?;
    Ok(())
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires an empty, disposable LILTWIRE_TEST_MYSQL"]
async fn mysql() -> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::MySqlPool::connect(&std::env::var("LILTWIRE_TEST_MYSQL")?).await?;
    exercise(SqlBank::mysql(pool.clone()), SqlOutbox::mysql(pool)).await?;
    Ok(())
}
