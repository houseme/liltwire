//! These tests require exclusive, disposable databases with empty outboxes.
#![cfg(any(feature = "postgres", feature = "mysql"))]

use liltwire_adapters::outbox::{IdempotencyStore, OutboxEvent, OutboxStore, SqlOutbox};
use std::{io, time::Duration};

type Result = std::result::Result<(), Box<dyn std::error::Error>>;
const TTL: Duration = Duration::from_secs(10);

macro_rules! lifecycle {
    ($driver:ident, $pool:ty, $env:literal, $append:ident, $expire:literal, $expire_receipt:literal) => {
        #[tokio::test]
        #[ignore = "requires an empty, exclusive test database"]
        async fn $driver() -> Result {
            let pool = <$pool>::connect(&std::env::var($env)?).await?;
            let queue = SqlOutbox::$driver(pool.clone());
            queue.ensure_schema().await?;
            queue.ensure_schema().await?;
            assert_eq!(
                queue.stats().await?,
                Default::default(),
                "use a fresh database"
            );
            let event = OutboxEvent::new("player.created", vec![0, 255, 42])?;

            let mut tx = pool.begin().await?;
            SqlOutbox::$append(&mut tx, &event).await?;
            assert_eq!(queue.stats().await?.pending, 0);
            tx.rollback().await?;
            assert_eq!(queue.stats().await?.pending, 0);

            let mut tx = pool.begin().await?;
            SqlOutbox::$append(&mut tx, &event).await?;
            tx.commit().await?;
            assert_eq!(queue.stats().await?.pending, 1);
            assert_eq!(
                queue.append(event.clone()).await.unwrap_err().kind(),
                io::ErrorKind::AlreadyExists
            );
            let (a, b) = tokio::try_join!(queue.claim("A", TTL), queue.claim("B", TTL))?;
            assert_ne!(a.is_some(), b.is_some());
            let first = a.or(b).unwrap();
            assert_eq!(first.event, event);
            let mut stale = first.clone();
            stale.worker.make_ascii_lowercase();
            assert!(!queue.ack(&stale).await?);
            assert!(queue.renew(&first, TTL).await?);

            // Move the expiry in the database, which owns the lease clock.
            sqlx::query($expire)
                .bind(event.id.as_bytes().as_slice())
                .execute(&pool)
                .await?;
            assert!(!queue.ack(&first).await?);
            assert!(!queue.renew(&first, TTL).await?);
            let next = queue.claim(&first.worker, TTL).await?.unwrap();
            assert_eq!(next.attempt, 2);
            assert!(!queue.dead_letter(&first).await?);
            assert!(queue.retry(&next, Duration::ZERO).await?);
            let last = queue.claim("C", TTL).await?.unwrap();
            assert!(queue.dead_letter(&last).await?);
            assert_eq!(queue.stats().await?.dead, 1);
            assert_eq!(queue.dead_letters(1).await?, std::slice::from_ref(&event));
            assert!(queue.replay(event.id).await?);
            assert!(!queue.replay(event.id).await?);
            let replayed = queue.claim("D", TTL).await?.unwrap();
            assert_eq!(replayed.attempt, 1);
            assert!(!queue.contains(event.id).await?);
            let (x, y) =
                tokio::try_join!(queue.record(event.id, TTL), queue.record(event.id, TTL))?;
            assert_ne!(x, y);
            assert!(queue.contains(event.id).await?);
            sqlx::query($expire_receipt)
                .bind(event.id.as_bytes().as_slice())
                .execute(&pool)
                .await?;
            assert!(!queue.contains(event.id).await?);
            assert!(queue.record(event.id, TTL).await?);
            sqlx::query($expire_receipt)
                .bind(event.id.as_bytes().as_slice())
                .execute(&pool)
                .await?;
            assert!(queue.prune_receipts().await? > 0);
            assert!(queue.ack(&replayed).await?);
            assert!(!queue.ack(&replayed).await?);
            assert_eq!(queue.stats().await?, Default::default());
            Ok(())
        }
    };
}

#[cfg(feature = "postgres")]
lifecycle!(
    postgres,
    sqlx::PgPool,
    "LILTWIRE_TEST_POSTGRES",
    append_postgres_tx,
    "UPDATE liltwire_outbox SET available_ms=0 WHERE event_id=$1",
    "UPDATE liltwire_receipts SET expires_ms=0 WHERE event_id=$1"
);

#[cfg(feature = "mysql")]
lifecycle!(
    mysql,
    sqlx::MySqlPool,
    "LILTWIRE_TEST_MYSQL",
    append_mysql_tx,
    "UPDATE liltwire_outbox SET available_ms=0 WHERE event_id=?",
    "UPDATE liltwire_receipts SET expires_ms=0 WHERE event_id=?"
);
