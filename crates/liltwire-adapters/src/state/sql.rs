//! Maintain monotonic account generation floors in the host's writer database. Every instance
//! must read the same authoritative schema.

use super::{AccountVersionStore, MutableAccountVersionStore, check_account};
use async_trait::async_trait;
use std::io::{self, ErrorKind};

/// Shared account floors in an application-provided SQL pool. The table is
/// scoped by the selected schema. Use the writer for all reads and writes.
#[derive(Clone, Debug)]
pub enum SqlAccountVersionStore {
    /// PostgreSQL connection pool.
    #[cfg(feature = "postgres")]
    Postgres(sqlx::PgPool),
    /// MySQL connection pool.
    #[cfg(feature = "mysql")]
    Mysql(sqlx::MySqlPool),
}

impl SqlAccountVersionStore {
    /// Reuse the application's PostgreSQL connection limits.
    #[cfg(feature = "postgres")]
    pub fn postgres(pool: sqlx::PgPool) -> Self {
        Self::Postgres(pool)
    }

    /// Reuse the application's MySQL connection limits.
    #[cfg(feature = "mysql")]
    pub fn mysql(pool: sqlx::MySqlPool) -> Self {
        Self::Mysql(pool)
    }

    /// Run once from a controlled migration. Both engines order fixed-width
    /// big-endian bytes like unsigned integers, including values above i64::MAX.
    pub async fn ensure_schema(&self) -> io::Result<()> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => {
                sqlx::query(
                    "CREATE TABLE IF NOT EXISTS liltwire_account_versions (
                    account_id BYTEA PRIMARY KEY CHECK(octet_length(account_id) = 8),
                    generation BYTEA NOT NULL CHECK(octet_length(generation) = 8))",
                )
                .execute(pool)
                .await
                .map_err(io::Error::other)?;
            }
            #[cfg(feature = "mysql")]
            Self::Mysql(pool) => {
                sqlx::query(
                    "CREATE TABLE IF NOT EXISTS liltwire_account_versions (
                    account_id BINARY(8) PRIMARY KEY, generation BINARY(8) NOT NULL) ENGINE=InnoDB",
                )
                .execute(pool)
                .await
                .map_err(io::Error::other)?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl AccountVersionStore for SqlAccountVersionStore {
    async fn minimum_generation(&self, account_id: u64) -> io::Result<u64> {
        check_account(account_id)?;
        let key = account_id.to_be_bytes();
        let bytes: Option<Vec<u8>> = match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => {
                sqlx::query_scalar(
                    "SELECT generation FROM liltwire_account_versions WHERE account_id = $1",
                )
                .bind(key.as_slice())
                .fetch_optional(pool)
                .await
            }
            #[cfg(feature = "mysql")]
            Self::Mysql(pool) => {
                sqlx::query_scalar(
                    "SELECT generation FROM liltwire_account_versions WHERE account_id = ?",
                )
                .bind(key.as_slice())
                .fetch_optional(pool)
                .await
            }
        }
        .map_err(io::Error::other)?;
        let Some(bytes) = bytes else {
            return Ok(0);
        };
        Ok(u64::from_be_bytes(
            bytes.try_into().map_err(|_| ErrorKind::InvalidData)?,
        ))
    }
}

#[async_trait]
impl MutableAccountVersionStore for SqlAccountVersionStore {
    async fn raise(&self, account_id: u64, generation: u64) -> io::Result<u64> {
        check_account(account_id)?;
        let key = account_id.to_be_bytes();
        let value = generation.to_be_bytes();
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO liltwire_account_versions (account_id, generation) VALUES ($1,$2)
                     ON CONFLICT (account_id) DO UPDATE SET generation =
                        GREATEST(liltwire_account_versions.generation, EXCLUDED.generation)",
                )
                .bind(key.as_slice())
                .bind(value.as_slice())
                .execute(pool)
                .await
                .map_err(io::Error::other)?;
            }
            #[cfg(feature = "mysql")]
            Self::Mysql(pool) => {
                sqlx::query(
                    "INSERT INTO liltwire_account_versions (account_id, generation) VALUES (?,?)
                     ON DUPLICATE KEY UPDATE generation = GREATEST(generation, ?)",
                )
                .bind(key.as_slice())
                .bind(value.as_slice())
                .bind(value.as_slice())
                .execute(pool)
                .await
                .map_err(io::Error::other)?;
            }
        }
        // A concurrent revocation can already have raised the effective floor.
        self.minimum_generation(account_id).await
    }
}
