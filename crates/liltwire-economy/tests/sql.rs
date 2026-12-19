#![cfg(any(feature = "postgres", feature = "mysql"))]
use liltwire_adapters::outbox::{OutboxStore, SqlOutbox};
use liltwire_economy::{Economy, Fulfillment, SqlBank};
use std::{io, time::Duration};

async fn lifecycle(bank: SqlBank, queue: SqlOutbox) -> io::Result<()> {
    bank.ensure_schema().await?;
    bank.ensure_schema().await?;
    assert_eq!(queue.stats().await?.pending, 0, "requires an empty outbox");
    let (p, q) = ((1, 1, 1), (1, 2, 1));
    assert_eq!(bank.balance(p, 1).await?, 0, "requires a fresh database");
    let (a, b) = tokio::try_join!(
        bank.credit(p, 1, 10, "first", "seed"),
        bank.credit(p, 1, 10, "first", "seed")
    )?;
    assert_eq!(a, b);
    assert_eq!(bank.reconcile(a.operation_id).await?, Some(a));
    let transfer = bank.transfer(p, q, 1, 7, "second", "trade").await?;
    assert_eq!(transfer.balance, 3);
    assert_eq!(bank.balance(q, 1).await?, 7);
    assert_eq!(
        bank.transfer(p, q, 1, 7, "second", "trade").await?,
        transfer
    );
    assert!(bank.transfer(p, q, 1, 4, "third", "trade").await.is_err());
    assert_eq!(bank.balance(p, 1).await?, 3);
    assert_eq!(queue.stats().await?.pending, 2);
    for _ in 0..2 {
        let lease = queue
            .claim("worker", Duration::from_secs(30))
            .await?
            .unwrap();
        let msg: Fulfillment = postcard::from_bytes(&lease.event.payload).unwrap();
        let order = bank.order(msg.operation_id).await?.unwrap();
        assert_eq!(lease.event.id, order.fulfillment_id);
        assert!(queue.ack(&lease).await?);
    }
    Ok(())
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires exclusive empty LILTWIRE_TEST_MYSQL"]
async fn mysql() -> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::MySqlPool::connect(&std::env::var("LILTWIRE_TEST_MYSQL")?).await?;
    lifecycle(SqlBank::mysql(pool.clone()), SqlOutbox::mysql(pool)).await?;
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires exclusive empty LILTWIRE_TEST_POSTGRES"]
async fn postgres() -> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::PgPool::connect(&std::env::var("LILTWIRE_TEST_POSTGRES")?).await?;
    lifecycle(SqlBank::postgres(pool.clone()), SqlOutbox::postgres(pool)).await?;
    Ok(())
}
