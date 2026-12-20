//! One native transaction covers both accounts, immutable journal, request
//! index, sequence and outbox. A single locked sequence row orders writers.
use super::*;
use liltwire_adapters::outbox::SqlOutbox;
use storage::{account_key, decode, encode};

/// Native transactional ledger sharing a schema with the SQL outbox.
#[derive(Clone)]
pub struct SqlBank(SqlOutbox);

fn fail(_: sqlx::Error) -> io::Error {
    io::Error::other("economy SQL operation failed, reconcile by request ID")
}

macro_rules! with_driver {
    ($this:expr,$pool:ident,$pg:ident,$append:ident,$body:block) => {
        match &$this.0 {
            #[cfg(feature = "postgres")]
            SqlOutbox::Postgres($pool) => {
                let $pg = true;
                let $append = SqlOutbox::append_postgres_tx;
                $body
            }
            #[cfg(feature = "mysql")]
            SqlOutbox::MySql($pool) => {
                let $pg = false;
                let $append = SqlOutbox::append_mysql_tx;
                $body
            }
        }
    };
}

fn select(pg: bool) -> &'static str {
    if pg {
        "SELECT v FROM liltwire_economy WHERE k=$1"
    } else {
        "SELECT v FROM liltwire_economy WHERE k=?"
    }
}

impl SqlBank {
    /// Reuse a PostgreSQL primary connection pool.
    #[cfg(feature = "postgres")]
    pub fn postgres(pool: sqlx::PgPool) -> Self {
        Self(SqlOutbox::postgres(pool))
    }
    /// Reuse a MySQL primary connection pool.
    #[cfg(feature = "mysql")]
    pub fn mysql(pool: sqlx::MySqlPool) -> Self {
        Self(SqlOutbox::mysql(pool))
    }

    /// Migrate once with a trusted schema owner before serving requests.
    pub async fn ensure_schema(&self) -> io::Result<()> {
        self.0.ensure_schema().await?;
        with_driver!(self, pool, pg, _append, {
            let ddl = if pg {
                "CREATE TABLE IF NOT EXISTS liltwire_economy(k VARCHAR(128) PRIMARY KEY, v BYTEA NOT NULL)"
            } else {
                "CREATE TABLE IF NOT EXISTS liltwire_economy(k VARBINARY(128) PRIMARY KEY, v BLOB NOT NULL) ENGINE=InnoDB"
            };
            sqlx::query(ddl).execute(pool).await.map_err(fail)?;
            let create = if pg {
                "INSERT INTO liltwire_economy(k,v) VALUES('head',$1) ON CONFLICT(k) DO NOTHING"
            } else {
                "INSERT INTO liltwire_economy(k,v) VALUES('head',?) ON DUPLICATE KEY UPDATE k=k"
            };
            sqlx::query(create)
                .bind(encode(&0u64)?)
                .execute(pool)
                .await
                .map_err(fail)?;
            Ok(())
        })
    }
    async fn read(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        with_driver!(self, pool, pg, _append, {
            sqlx::query_scalar(select(pg))
                .bind(key)
                .fetch_optional(pool)
                .await
                .map_err(fail)
        })
    }
    /// Read the committed units for an asset.
    pub async fn asset_balance(&self, player: Player, asset: AssetKind) -> io::Result<u64> {
        if !valid_player(player) {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(self
            .read(&account_key(player, asset))
            .await?
            .as_deref()
            .map(decode)
            .transpose()?
            .unwrap_or_default())
    }
    /// Fetch the journal entry for a ledger sequence.
    pub async fn order(&self, id: u64) -> io::Result<Option<TransferOrder>> {
        self.read(&format!("econ:log:{id}"))
            .await?
            .as_deref()
            .map(decode)
            .transpose()
    }

    /// Atomically publish balances, journal, request index and any fulfillment.
    pub async fn apply(&self, request: Request) -> io::Result<Receipt> {
        request.validate()?;
        with_driver!(self, pool, pg, append, {
            let mut tx = pool.begin().await.map_err(fail)?;
            let head: Vec<u8> =
                sqlx::query_scalar("SELECT v FROM liltwire_economy WHERE k='head' FOR UPDATE")
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(fail)?;
            let key = request.key();
            let get = select(pg);
            let previous: Option<Vec<u8>> = sqlx::query_scalar(get)
                .bind(&key)
                .fetch_optional(&mut *tx)
                .await
                .map_err(fail)?;
            if let Some(bytes) = previous {
                let id: u64 = decode(&bytes)?;
                let log: Vec<u8> = sqlx::query_scalar(get)
                    .bind(format!("econ:log:{id}"))
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(fail)?;
                let order: TransferOrder = decode(&log)?;
                tx.commit().await.map_err(fail)?;
                if order.request != request {
                    return Err(ErrorKind::AlreadyExists.into());
                }
                return order.receipt();
            }
            let id = decode::<u64>(&head)?
                .checked_add(1)
                .ok_or(ErrorKind::InvalidData)?;
            let mut balances = [0; 2];
            let to = if let Action::Transfer(p) = request.action {
                Some(p)
            } else {
                None
            };
            for (index, p) in std::iter::once(request.player).chain(to).enumerate() {
                let bytes: Option<Vec<u8>> = sqlx::query_scalar(get)
                    .bind(account_key(p, request.asset))
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(fail)?;
                balances[index] = bytes
                    .as_deref()
                    .map(decode)
                    .transpose()?
                    .unwrap_or_default();
            }
            let mut order = TransferOrder::new(id, request, balances[0], balances[1])?;
            order.finalize()?;
            let put = if pg {
                "INSERT INTO liltwire_economy(k,v) VALUES($1,$2) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
            } else {
                "INSERT INTO liltwire_economy(k,v) VALUES(?,?) ON DUPLICATE KEY UPDATE v=VALUES(v)"
            };
            for leg in &order.entries {
                sqlx::query(put)
                    .bind(account_key(leg.player, order.request.asset))
                    .bind(encode(&leg.after)?)
                    .execute(&mut *tx)
                    .await
                    .map_err(fail)?;
            }
            let insert = if pg {
                "INSERT INTO liltwire_economy(k,v) VALUES($1,$2)"
            } else {
                "INSERT INTO liltwire_economy(k,v) VALUES(?,?)"
            };
            for (k, v) in [
                (key, encode(&id)?),
                (format!("econ:log:{id}"), encode(&order)?),
            ] {
                sqlx::query(insert)
                    .bind(k)
                    .bind(v)
                    .execute(&mut *tx)
                    .await
                    .map_err(fail)?;
            }
            sqlx::query(put)
                .bind("head")
                .bind(encode(&id)?)
                .execute(&mut *tx)
                .await
                .map_err(fail)?;
            if let Some(event) = order.event()? {
                append(&mut tx, &event).await?
            }
            tx.commit().await.map_err(fail)?;
            order.receipt()
        })
    }
}
