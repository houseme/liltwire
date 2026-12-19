//! The database clock determines eligibility and expiry. Queue deadlines and
//! attempt counters are persisted even if the worker disappears after commit.

use super::{
    IdempotencyStore, OutboxEvent, OutboxLease, OutboxStats, OutboxStore, delay_ms, millis,
    validate_id, validate_limit, validate_worker,
};
use async_trait::async_trait;
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
use uuid::Uuid;

/// One queue and one receipt namespace per database schema. Requires PostgreSQL
/// or MySQL 8+ with InnoDB and `SKIP LOCKED`. Always use the writable primary.
/// Configure connection and statement timeouts on the supplied pool.
///
/// Use [Self::ensure_schema] once during migration. Schedule [Self::prune_receipts]
/// to reclaim expired receipt rows. Expiry itself is enforced by the read/write path.
#[derive(Clone, Debug)]
pub enum SqlOutbox {
    /// Share a PostgreSQL pool across workers.
    #[cfg(feature = "postgres")]
    Postgres(sqlx::PgPool),
    /// Share a MySQL pool across workers.
    #[cfg(feature = "mysql")]
    MySql(sqlx::MySqlPool),
}

// Keep one implementation of each transaction while letting SQLx type-check
// bind and result types separately for each enabled driver.
macro_rules! with_pool {
    ($queue:expr, $pool:ident, $pg:ident, $body:block) => {
        match $queue {
            #[cfg(feature = "postgres")]
            SqlOutbox::Postgres($pool) => {
                let $pg = true;
                $body
            }
            #[cfg(feature = "mysql")]
            SqlOutbox::MySql($pool) => {
                let $pg = false;
                $body
            }
        }
    };
}

fn sql_error(error: sqlx::Error) -> io::Error {
    match error {
        sqlx::Error::Database(e) if e.is_unique_violation() => ErrorKind::AlreadyExists.into(),
        sqlx::Error::PoolTimedOut => ErrorKind::TimedOut.into(),
        sqlx::Error::PoolClosed => ErrorKind::NotConnected.into(),
        _ => io::Error::other("SQL outbox operation failed"),
    }
}

fn event_from_row(id: Vec<u8>, topic: String, payload: Vec<u8>) -> io::Result<OutboxEvent> {
    let event = OutboxEvent {
        id: Uuid::from_slice(&id).map_err(|_| ErrorKind::InvalidData)?,
        topic,
        payload,
    };
    event.validate().map_err(|_| ErrorKind::InvalidData)?;
    Ok(event)
}

enum Change {
    Ack,
    Renew(u64),
    Retry(u64),
    DeadLetter,
}

impl SqlOutbox {
    /// Reuse the pool used by the application's PostgreSQL transactions.
    #[cfg(feature = "postgres")]
    pub fn postgres(pool: sqlx::PgPool) -> Self {
        Self::Postgres(pool)
    }

    /// Reuse the pool used by the application's MySQL transactions.
    #[cfg(feature = "mysql")]
    pub fn mysql(pool: sqlx::MySqlPool) -> Self {
        Self::MySql(pool)
    }

    /// Create queue and receipt tables and their indexes. Run under a single
    /// migration owner. DDL errors are returned to the caller.
    pub async fn ensure_schema(&self) -> io::Result<()> {
        #[cfg(feature = "postgres")]
        const PG: &[&str] = &[
            "CREATE TABLE IF NOT EXISTS liltwire_outbox (
                event_id BYTEA PRIMARY KEY, topic VARCHAR(128) NOT NULL, payload BYTEA NOT NULL,
                available_ms BIGINT NOT NULL, attempt BIGINT NOT NULL DEFAULT 0,
                worker BYTEA, lease_token BYTEA, dead SMALLINT NOT NULL DEFAULT 0)",
            "CREATE INDEX IF NOT EXISTS liltwire_outbox_ready ON liltwire_outbox(dead,available_ms,event_id)",
            "CREATE TABLE IF NOT EXISTS liltwire_receipts (event_id BYTEA PRIMARY KEY, expires_ms BIGINT NOT NULL)",
            "CREATE INDEX IF NOT EXISTS liltwire_receipts_expiry ON liltwire_receipts(expires_ms)",
        ];
        #[cfg(feature = "mysql")]
        const MYSQL: &[&str] = &[
            "CREATE TABLE IF NOT EXISTS liltwire_outbox (
                event_id BINARY(16) PRIMARY KEY, topic VARCHAR(128) NOT NULL, payload MEDIUMBLOB NOT NULL,
                available_ms BIGINT NOT NULL, attempt BIGINT NOT NULL DEFAULT 0,
                worker VARBINARY(128), lease_token BINARY(16), dead SMALLINT NOT NULL DEFAULT 0,
                INDEX liltwire_outbox_ready(dead,available_ms,event_id)) ENGINE=InnoDB",
            "CREATE TABLE IF NOT EXISTS liltwire_receipts (
                event_id BINARY(16) PRIMARY KEY, expires_ms BIGINT NOT NULL,
                INDEX liltwire_receipts_expiry(expires_ms)) ENGINE=InnoDB"
        ];
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => {
                for &ddl in PG {
                    sqlx::query(ddl).execute(pool).await.map_err(sql_error)?;
                }
            }
            #[cfg(feature = "mysql")]
            Self::MySql(pool) => {
                for &ddl in MYSQL {
                    sqlx::query(ddl).execute(pool).await.map_err(sql_error)?;
                }
            }
        }
        Ok(())
    }

    /// Append in a caller-owned PostgreSQL transaction. Commit only after
    /// both the business operation and this insert succeed. Roll back on error.
    #[cfg(feature = "postgres")]
    pub async fn append_postgres_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        event: &OutboxEvent,
    ) -> io::Result<()> {
        event.validate()?;
        sqlx::query(
            "INSERT INTO liltwire_outbox(event_id,topic,payload,available_ms)
            VALUES($1,$2,$3,FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint)",
        )
        .bind(event.id.as_bytes().as_slice())
        .bind(&event.topic)
        .bind(&event.payload)
        .execute(&mut **tx)
        .await
        .map_err(sql_error)?;
        Ok(())
    }

    /// Append in a caller-owned MySQL transaction. Commit only after
    /// both the business operation and this insert succeed. Roll back on error.
    #[cfg(feature = "mysql")]
    pub async fn append_mysql_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        event: &OutboxEvent,
    ) -> io::Result<()> {
        event.validate()?;
        sqlx::query(
            "INSERT INTO liltwire_outbox(event_id,topic,payload,available_ms)
            VALUES(?,?,?,UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000)",
        )
        .bind(event.id.as_bytes().as_slice())
        .bind(&event.topic)
        .bind(&event.payload)
        .execute(&mut **tx)
        .await
        .map_err(sql_error)?;
        Ok(())
    }

    /// Reclaim at most 1,024 expired receipt rows. Repeat while batches are full.
    pub async fn prune_receipts(&self) -> io::Result<u64> {
        with_pool!(self, pool, pg, {
            let sql = if pg {
                "DELETE FROM liltwire_receipts WHERE event_id IN
                (SELECT event_id FROM liltwire_receipts WHERE expires_ms <= FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint
                 ORDER BY expires_ms LIMIT 1024 FOR UPDATE SKIP LOCKED)"
            } else {
                "DELETE FROM liltwire_receipts WHERE expires_ms <= UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000
                 ORDER BY expires_ms LIMIT 1024"
            };
            Ok(sqlx::query(sql)
                .execute(pool)
                .await
                .map_err(sql_error)?
                .rows_affected())
        })
    }

    async fn change(&self, lease: &OutboxLease, change: Change) -> io::Result<bool> {
        lease.validate_owner()?;
        let id = lease.event.id.as_bytes().as_slice();
        let worker = lease.worker.as_bytes();
        let token = lease.token.as_bytes().as_slice();
        with_pool!(self, pool, pg, {
            let mut tx = pool.begin().await.map_err(sql_error)?;
            let until: Option<i64> = sqlx::query_scalar(if pg {
                "SELECT available_ms FROM liltwire_outbox WHERE event_id=$1 AND worker=$2 AND lease_token=$3 FOR UPDATE"
            } else {
                "SELECT available_ms FROM liltwire_outbox WHERE event_id=? AND worker=? AND lease_token=? FOR UPDATE"
            })
            .bind(id)
            .bind(worker)
            .bind(token)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?;
            // The database clock must be sampled *after* any lock wait.
            let now: i64 = sqlx::query_scalar(if pg {
                "SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint"
            } else {
                "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)"
            })
            .fetch_one(&mut *tx)
            .await
            .map_err(sql_error)?;
            if until.is_none_or(|end| end <= now) {
                tx.rollback().await.map_err(sql_error)?;
                return Ok(false);
            }
            if matches!(change, Change::Ack) {
                sqlx::query(if pg {
                    "DELETE FROM liltwire_outbox WHERE event_id=$1"
                } else {
                    "DELETE FROM liltwire_outbox WHERE event_id=?"
                })
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(sql_error)?;
            } else {
                let renew = matches!(change, Change::Renew(_));
                let dead = i16::from(matches!(change, Change::DeadLetter));
                let delay = match change {
                    Change::Retry(ms) | Change::Renew(ms) => ms,
                    _ => 0,
                };
                sqlx::query(if pg {
                    "UPDATE liltwire_outbox SET worker=$1,lease_token=$2,dead=$3,available_ms=$4 WHERE event_id=$5"
                } else {
                    "UPDATE liltwire_outbox SET worker=?,lease_token=?,dead=?,available_ms=? WHERE event_id=?"
                })
                .bind(renew.then_some(worker))
                .bind(renew.then_some(token))
                .bind(dead)
                .bind(now + delay as i64)
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(sql_error)?;
            }
            tx.commit().await.map_err(sql_error)?;
            Ok(true)
        })
    }
}

#[async_trait]
impl OutboxStore for SqlOutbox {
    async fn append(&self, event: OutboxEvent) -> io::Result<()> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => {
                let mut tx = pool.begin().await.map_err(sql_error)?;
                Self::append_postgres_tx(&mut tx, &event).await?;
                tx.commit().await.map_err(sql_error)
            }
            #[cfg(feature = "mysql")]
            Self::MySql(pool) => {
                let mut tx = pool.begin().await.map_err(sql_error)?;
                Self::append_mysql_tx(&mut tx, &event).await?;
                tx.commit().await.map_err(sql_error)
            }
        }
    }

    async fn claim(&self, worker: &str, ttl: Duration) -> io::Result<Option<OutboxLease>> {
        validate_worker(worker)?;
        let ttl = millis(ttl)? as i64;
        with_pool!(self, pool, pg, {
            let mut tx = pool.begin().await.map_err(sql_error)?;
            let row = sqlx::query_as::<_, (Vec<u8>, String, Vec<u8>, i64)>(if pg {
                "SELECT event_id,topic,payload,attempt FROM liltwire_outbox
                 WHERE dead=0 AND available_ms<=FLOOR(EXTRACT(EPOCH FROM statement_timestamp())*1000)::bigint
                 ORDER BY available_ms,event_id LIMIT 1 FOR UPDATE SKIP LOCKED"
            } else {
                "SELECT event_id,topic,payload,attempt FROM liltwire_outbox
                 WHERE dead=0 AND available_ms<=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000
                 ORDER BY available_ms,event_id LIMIT 1 FOR UPDATE SKIP LOCKED"
            })
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?;
            let Some((id, topic, payload, previous)) = row else {
                tx.rollback().await.map_err(sql_error)?;
                return Ok(None);
            };
            let event = event_from_row(id, topic, payload)?;
            let attempt = u32::try_from(previous)
                .ok()
                .and_then(|n| n.checked_add(1))
                .ok_or(ErrorKind::InvalidData)?;
            let token = Uuid::new_v4();
            sqlx::query(if pg {
                "UPDATE liltwire_outbox SET worker=$1,lease_token=$2,attempt=attempt+1,
                 available_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint+$3 WHERE event_id=$4"
            } else {
                "UPDATE liltwire_outbox SET worker=?,lease_token=?,attempt=attempt+1,
                 available_ms=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000+? WHERE event_id=?"
            })
            .bind(worker.as_bytes())
            .bind(token.as_bytes().as_slice())
            .bind(ttl)
            .bind(event.id.as_bytes().as_slice())
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
            tx.commit().await.map_err(sql_error)?;
            Ok(Some(OutboxLease {
                event,
                attempt,
                token,
                worker: worker.to_owned(),
            }))
        })
    }

    async fn renew(&self, lease: &OutboxLease, ttl: Duration) -> io::Result<bool> {
        self.change(lease, Change::Renew(millis(ttl)?)).await
    }
    async fn ack(&self, lease: &OutboxLease) -> io::Result<bool> {
        self.change(lease, Change::Ack).await
    }
    async fn retry(&self, lease: &OutboxLease, delay: Duration) -> io::Result<bool> {
        self.change(lease, Change::Retry(delay_ms(delay)?)).await
    }
    async fn dead_letter(&self, lease: &OutboxLease) -> io::Result<bool> {
        self.change(lease, Change::DeadLetter).await
    }

    async fn dead_letters(&self, limit: usize) -> io::Result<Vec<OutboxEvent>> {
        validate_limit(limit)?;
        with_pool!(self, pool, pg, {
            let rows = sqlx::query_as(if pg {
                "SELECT event_id,topic,payload FROM liltwire_outbox WHERE dead=1 ORDER BY available_ms,event_id LIMIT $1"
            } else {
                "SELECT event_id,topic,payload FROM liltwire_outbox WHERE dead=1 ORDER BY available_ms,event_id LIMIT ?"
            })
            .bind(limit as i64)
            .fetch_all(pool)
            .await
            .map_err(sql_error)?;
            rows.into_iter()
                .map(|(id, topic, payload)| event_from_row(id, topic, payload))
                .collect()
        })
    }

    async fn replay(&self, id: Uuid) -> io::Result<bool> {
        validate_id(id)?;
        with_pool!(self, pool, pg, {
            let result = sqlx::query(if pg {
                "UPDATE liltwire_outbox SET dead=0,attempt=0,available_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint WHERE event_id=$1 AND dead=1"
            } else {
                "UPDATE liltwire_outbox SET dead=0,attempt=0,available_ms=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 WHERE event_id=? AND dead=1"
            })
            .bind(id.as_bytes().as_slice())
            .execute(pool)
            .await
            .map_err(sql_error)?;
            Ok(result.rows_affected() == 1)
        })
    }

    async fn stats(&self) -> io::Result<OutboxStats> {
        with_pool!(self, pool, pg, {
            let (pending, dead, lag): (i64, i64, Option<i64>) = sqlx::query_as(if pg {
                "SELECT COUNT(*) FILTER (WHERE dead=0), COUNT(*) FILTER (WHERE dead=1),
                 FLOOR(EXTRACT(EPOCH FROM statement_timestamp())*1000)::bigint - MIN(available_ms) FILTER (WHERE dead=0)
                 FROM liltwire_outbox"
            } else {
                "SELECT CAST(COUNT(IF(dead=0,1,NULL)) AS SIGNED), CAST(COUNT(IF(dead=1,1,NULL)) AS SIGNED),
                 CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 - MIN(IF(dead=0,available_ms,NULL)) AS SIGNED)
                 FROM liltwire_outbox"
            })
            .fetch_one(pool)
            .await
            .map_err(sql_error)?;
            Ok(OutboxStats {
                pending: pending as u64,
                dead: dead as u64,
                oldest_lag: Duration::from_millis(lag.unwrap_or_default().max(0) as u64),
            })
        })
    }
}

#[async_trait]
impl IdempotencyStore for SqlOutbox {
    async fn contains(&self, id: Uuid) -> io::Result<bool> {
        validate_id(id)?;
        with_pool!(self, pool, pg, {
            let row = sqlx::query(if pg {
                "SELECT 1 FROM liltwire_receipts WHERE event_id=$1 AND expires_ms>FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint"
            } else {
                "SELECT 1 FROM liltwire_receipts WHERE event_id=? AND expires_ms>UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000"
            })
            .bind(id.as_bytes().as_slice())
            .fetch_optional(pool)
            .await
            .map_err(sql_error)?;
            Ok(row.is_some())
        })
    }

    async fn record(&self, id: Uuid, ttl: Duration) -> io::Result<bool> {
        validate_id(id)?;
        let ttl = millis(ttl)? as i64;
        let id = id.as_bytes().as_slice();
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => {
                let result = sqlx::query(
                    "INSERT INTO liltwire_receipts(event_id,expires_ms)
                     VALUES($1,FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint+$2)
                     ON CONFLICT(event_id) DO UPDATE
                     SET expires_ms=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint+$2
                     WHERE liltwire_receipts.expires_ms<=FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint",
                )
                .bind(id)
                .bind(ttl)
                .execute(pool)
                .await
                .map_err(sql_error)?;
                Ok(result.rows_affected() == 1)
            }
            #[cfg(feature = "mysql")]
            Self::MySql(pool) => {
                // Serialize creators on the unique ID. Only the conditional update
                // determines the winner, independent of the driver's FOUND_ROWS flag.
                let mut tx = pool.begin().await.map_err(sql_error)?;
                sqlx::query(
                    "INSERT INTO liltwire_receipts(event_id,expires_ms) VALUES(?,0)
                     ON DUPLICATE KEY UPDATE event_id=event_id",
                )
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(sql_error)?;
                let result = sqlx::query(
                    "UPDATE liltwire_receipts SET expires_ms=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000+?
                     WHERE event_id=? AND expires_ms<=UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000",
                )
                .bind(ttl)
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(sql_error)?;
                tx.commit().await.map_err(sql_error)?;
                Ok(result.rows_affected() == 1)
            }
        }
    }
}
