//! Backend-specific transport and atomic replacement. The caller owns the
//! operation deadline and rechecks checkpoint progress after a lost race.
use super::{Database, PoolConfig};
#[cfg(feature = "fjall")]
use fjall::{PersistMode, Readable, SingleWriterTxDatabase, SingleWriterTxKeyspace};
// redis-rs uses rustls's default builder. Enable the workspace crypto provider
// even when the application selects Redis without any SQL or network features.
#[cfg(feature = "redis")]
use rustls as _;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "redis"))]
use std::io::ErrorKind;
#[cfg(feature = "redis")]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{io, sync::Arc};
use tokio::{sync::OwnedSemaphorePermit, time::timeout};

pub(super) enum Backend {
    #[cfg(feature = "postgres")]
    Postgres(sqlx::PgPool),
    #[cfg(feature = "mysql")]
    Mysql(sqlx::MySqlPool),
    #[cfg(feature = "redis")]
    Redis {
        links: Vec<redis::aio::ConnectionManager>,
        cursor: AtomicUsize,
    },
    #[cfg(feature = "fjall")]
    Fjall(Embedded),
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
fn sql_error(e: sqlx::Error) -> io::Error {
    match e {
        sqlx::Error::PoolTimedOut => ErrorKind::TimedOut.into(),
        sqlx::Error::PoolClosed => ErrorKind::NotConnected.into(),
        sqlx::Error::Configuration(_) => ErrorKind::InvalidInput.into(),
        _ => io::Error::other(e),
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
fn sql_options<DB: sqlx::Database>(config: PoolConfig) -> sqlx::pool::PoolOptions<DB> {
    sqlx::pool::PoolOptions::new()
        .max_connections(config.max_connections)
        .acquire_timeout(config.acquire_timeout)
        .idle_timeout(std::time::Duration::from_secs(300))
        .max_lifetime(std::time::Duration::from_secs(1800))
}

impl Database {
    /// Connect to PostgreSQL. Set `create_table` to false for pre-provisioned schemas.
    /// The initial connection and any schema creation share the operation deadline.
    #[cfg(feature = "postgres")]
    pub async fn postgres(url: &str, namespace: &str, config: PoolConfig) -> io::Result<Self> {
        config.validate(namespace)?;
        const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS liltwire_kv (
            k BYTEA PRIMARY KEY, val BYTEA NOT NULL, prev BYTEA)";
        let pool = timeout(config.operation_timeout, async {
            let pool = sql_options::<sqlx::Postgres>(config).connect(url).await?;
            if config.create_table {
                sqlx::query(SCHEMA).execute(&pool).await?;
            }
            Ok::<_, sqlx::Error>(pool)
        })
        .await?
        .map_err(sql_error)?;
        Ok(Self::new(Backend::Postgres(pool), namespace, config))
    }

    /// Connect to MySQL. The optional InnoDB schema uses a binary primary key
    /// so collation cannot merge distinct application keys.
    #[cfg(feature = "mysql")]
    pub async fn mysql(url: &str, namespace: &str, config: PoolConfig) -> io::Result<Self> {
        config.validate(namespace)?;
        const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS liltwire_kv (
            k VARBINARY(255) PRIMARY KEY, val LONGBLOB NOT NULL, prev LONGBLOB) ENGINE=InnoDB";
        let pool = timeout(config.operation_timeout, async {
            let pool = sql_options::<sqlx::MySql>(config).connect(url).await?;
            if config.create_table {
                sqlx::query(SCHEMA).execute(&pool).await?;
            }
            Ok::<_, sqlx::Error>(pool)
        })
        .await?
        .map_err(sql_error)?;
        Ok(Self::new(Backend::Mysql(pool), namespace, config))
    }

    /// Open a fixed set of multiplexed, reconnecting Redis connections.
    /// All managers must initialize before the operation deadline. A successful
    /// response follows the Redis server's configured durability policy.
    #[cfg(feature = "redis")]
    pub async fn redis(url: &str, namespace: &str, config: PoolConfig) -> io::Result<Self> {
        config.validate(namespace)?;
        let client = redis::Client::open(url).map_err(|_| ErrorKind::InvalidInput)?;
        let options = redis::aio::ConnectionManagerConfig::new()
            .set_connection_timeout(Some(config.acquire_timeout))
            .set_response_timeout(Some(config.operation_timeout))
            .set_concurrency_limit(config.max_in_flight)
            .set_number_of_retries(2);
        let mut links = Vec::new();
        timeout(config.operation_timeout, async {
            for _ in 0..config.max_connections {
                links.push(
                    client
                        .get_connection_manager_with_config(options.clone())
                        .await
                        .map_err(redis_error)?,
                );
            }
            io::Result::Ok(())
        })
        .await??;
        Ok(Self::new(
            Backend::Redis {
                links,
                cursor: AtomicUsize::new(0),
            },
            namespace,
            config,
        ))
    }

    /// Open a local transactional Fjall database on a blocking worker.
    /// Share clones of this handle and release them before reopening the directory.
    #[cfg(feature = "fjall")]
    pub async fn fjall(
        path: impl AsRef<std::path::Path>,
        namespace: &str,
        config: PoolConfig,
    ) -> io::Result<Self> {
        config.validate(namespace)?;
        let path = path.as_ref().to_owned();
        let embedded = timeout(
            config.operation_timeout,
            tokio::task::spawn_blocking(move || {
                let db = SingleWriterTxDatabase::builder(path).open()?;
                let keys = db.keyspace("liltwire", Default::default)?;
                fjall::Result::Ok(Embedded {
                    db,
                    keys,
                    workers: Arc::new(tokio::sync::Semaphore::new(config.max_connections as usize)),
                    wait: config.acquire_timeout,
                })
            }),
        )
        .await?
        .map_err(io::Error::other)?
        .map_err(io::Error::other)?;
        Ok(Self::new(Backend::Fjall(embedded), namespace, config))
    }
}

#[cfg(feature = "redis")]
fn redis_error(e: redis::RedisError) -> io::Error {
    if e.is_timeout() {
        ErrorKind::TimedOut.into()
    } else {
        io::Error::other(e)
    }
}

#[cfg(feature = "fjall")]
pub(super) struct Embedded {
    db: SingleWriterTxDatabase,
    keys: SingleWriterTxKeyspace,
    workers: Arc<tokio::sync::Semaphore>,
    wait: std::time::Duration,
}

#[cfg(feature = "fjall")]
impl Embedded {
    async fn run<T: Send + 'static>(
        &self,
        slot: Arc<OwnedSemaphorePermit>,
        work: impl FnOnce(SingleWriterTxDatabase, SingleWriterTxKeyspace) -> fjall::Result<T>
        + Send
        + 'static,
    ) -> io::Result<T> {
        let worker = timeout(self.wait, self.workers.clone().acquire_owned())
            .await?
            .map_err(io::Error::other)?;
        let db = self.db.clone();
        let keys = self.keys.clone();
        tokio::task::spawn_blocking(move || {
            let _budget = (worker, slot);
            work(db, keys)
        })
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)
    }
}

impl Backend {
    pub(super) fn connections(&self) -> usize {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(p) => p.size() as usize,
            #[cfg(feature = "mysql")]
            Self::Mysql(p) => p.size() as usize,
            #[cfg(feature = "redis")]
            Self::Redis { links, .. } => links.len(),
            #[cfg(feature = "fjall")]
            Self::Fjall(_) => 0,
        }
    }

    pub(super) async fn read(
        &self,
        key: &str,
        previous: bool,
        _slot: &Arc<OwnedSemaphorePermit>,
    ) -> io::Result<Option<Vec<u8>>> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => sqlx::query_scalar(if previous {
                "SELECT prev FROM liltwire_kv WHERE k=$1 AND prev IS NOT NULL"
            } else {
                "SELECT val FROM liltwire_kv WHERE k=$1"
            })
            .bind(key.as_bytes())
            .fetch_optional(pool)
            .await
            .map_err(sql_error),
            #[cfg(feature = "mysql")]
            Self::Mysql(pool) => sqlx::query_scalar(if previous {
                "SELECT prev FROM liltwire_kv WHERE k=? AND prev IS NOT NULL"
            } else {
                "SELECT val FROM liltwire_kv WHERE k=?"
            })
            .bind(key.as_bytes())
            .fetch_optional(pool)
            .await
            .map_err(sql_error),
            #[cfg(feature = "redis")]
            Self::Redis { links, cursor } => {
                let mut link = links[cursor.fetch_add(1, Ordering::Relaxed) % links.len()].clone();
                redis::cmd("HGET")
                    .arg(key)
                    .arg(if previous { "prev" } else { "val" })
                    .query_async(&mut link)
                    .await
                    .map_err(redis_error)
            }
            #[cfg(feature = "fjall")]
            Self::Fjall(store) => {
                let key = if previous {
                    format!("prev:{key}")
                } else {
                    key.to_owned()
                };
                store
                    .run(_slot.clone(), move |_, keys| {
                        Ok(keys.get(key)?.map(|v| v.to_vec()))
                    })
                    .await
            }
        }
    }

    // The comparison, publication and retention of the previous bytes must
    // be one atomic operation even when multiple processes use the same key.
    pub(super) async fn swap(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        next: &[u8],
        _slot: &Arc<OwnedSemaphorePermit>,
    ) -> io::Result<bool> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => {
                let result = match expected {
                    None => sqlx::query(
                        "INSERT INTO liltwire_kv (k,val) VALUES ($1,$2) ON CONFLICT (k) DO NOTHING",
                    )
                    .bind(key.as_bytes())
                    .bind(next)
                    .execute(pool)
                    .await,
                    Some(old) => {
                        sqlx::query("UPDATE liltwire_kv SET prev=val, val=$1 WHERE k=$2 AND val=$3")
                            .bind(next)
                            .bind(key.as_bytes())
                            .bind(old)
                            .execute(pool)
                            .await
                    }
                };
                Ok(result.map_err(sql_error)?.rows_affected() == 1)
            }
            #[cfg(feature = "mysql")]
            Self::Mysql(pool) => {
                // MySQL evaluates assignments left to right, so copy val first.
                let result = match expected {
                    None => {
                        sqlx::query("INSERT INTO liltwire_kv (k,val) VALUES (?,?)")
                            .bind(key.as_bytes())
                            .bind(next)
                            .execute(pool)
                            .await
                    }
                    Some(old) => {
                        sqlx::query("UPDATE liltwire_kv SET prev=val, val=? WHERE k=? AND val=?")
                            .bind(next)
                            .bind(key.as_bytes())
                            .bind(old)
                            .execute(pool)
                            .await
                    }
                };
                match result {
                    Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Ok(false),
                    other => Ok(other.map_err(sql_error)?.rows_affected() == 1),
                }
            }
            #[cfg(feature = "redis")]
            Self::Redis { links, cursor } => {
                let mut link = links[cursor.fetch_add(1, Ordering::Relaxed) % links.len()].clone();
                static CAS: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
                    redis::Script::new(
                        r#"
                    local old = redis.call('HGET', KEYS[1], 'val')
                    if #ARGV == 1 then
                        if old then return 0 end
                        redis.call('HSET', KEYS[1], 'val', ARGV[1])
                    else
                        if old ~= ARGV[2] then return 0 end
                        redis.call('HSET', KEYS[1], 'prev', old, 'val', ARGV[1])
                    end
                    return 1
                "#,
                    )
                });
                let mut script = CAS.key(key);
                script.arg(next);
                if let Some(old) = expected {
                    script.arg(old);
                }
                script.invoke_async(&mut link).await.map_err(redis_error)
            }
            #[cfg(feature = "fjall")]
            Self::Fjall(store) => {
                let key = key.to_owned();
                let expected = expected.map(<[u8]>::to_vec);
                let next = next.to_vec();
                store
                    .run(_slot.clone(), move |db, keys| {
                        let mut tx = db.write_tx().durability(Some(PersistMode::SyncAll));
                        let current = tx.get(&keys, &key)?;
                        if current.as_deref() != expected.as_deref() {
                            return Ok(false);
                        }
                        if let Some(old) = current {
                            tx.insert(&keys, format!("prev:{key}"), old);
                        }
                        tx.insert(&keys, key, next);
                        tx.commit()?;
                        Ok(true)
                    })
                    .await
            }
        }
    }
}

#[cfg(all(test, feature = "postgres", feature = "mysql"))]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_POSTGRES and LILTWIRE_TEST_MYSQL"]
async fn saturated_sql_pools_time_out_and_reuse_released_slots() -> io::Result<()> {
    use std::time::Duration;
    let config = PoolConfig {
        max_connections: 1,
        max_in_flight: 2,
        acquire_timeout: Duration::from_millis(750),
        ..Default::default()
    };
    let pg = Database::postgres(
        &std::env::var("LILTWIRE_TEST_POSTGRES").unwrap(),
        "limit",
        config,
    )
    .await?;
    let mysql = Database::mysql(
        &std::env::var("LILTWIRE_TEST_MYSQL").unwrap(),
        "limit",
        config,
    )
    .await?;
    let (Backend::Postgres(pg_pool), Backend::Mysql(mysql_pool)) =
        (&pg.0.backend, &mysql.0.backend)
    else {
        unreachable!()
    };
    let pg_hold = pg_pool.acquire().await.map_err(sql_error)?;
    let mysql_hold = mysql_pool.acquire().await.map_err(sql_error)?;
    let (a, b) = tokio::join!(pg.get("probe"), mysql.get("probe"));
    for result in [a, b] {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
    }
    drop((pg_hold, mysql_hold));
    for db in [pg, mysql] {
        assert_eq!(db.get("probe").await?, None);
        let stats = db.stats();
        assert_eq!(
            (stats.connections, stats.in_flight, stats.timed_out),
            (1, 0, 1)
        );
    }
    Ok(())
}
