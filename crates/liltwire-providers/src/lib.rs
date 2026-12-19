//! Gateway discovery and optional application providers.
//!
//! Use `identity`, `otp`, `notification-alisms` and the individual `payment-*`
//! features in a trusted HTTPS service or worker. The application owns accounts,
//! authorization, order persistence and fulfillment. Never log credentials,
//! notification bodies, payment options or upstream error details.
//!
//! # Gateway discovery
//!
//! [Source::dns] builds snapshots from a trusted host and port. For other
//! sources the publisher writes one UTF-8 TOML document containing only `[routes]`
//! and `[discovery]`. New addresses require new names. An empty healthy list
//! intentionally closes new admissions. Missing and invalid documents never do.
//!
//! File publishers should replace atomically. Database publishers should use
//! a dedicated namespace and compare-and-swap the entire document. Grant the
//! gateway read-only access to a trusted source, since it controls destinations.
//!
//! The file provider can construct a gateway from the included example policy
//! without binding a network listener or opening an upstream connection.
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> std::io::Result<()> {
//! use liltwire_gateway::GatewayLimits;
//! use liltwire_providers::{Source, Update};
//! use std::time::Duration;
//! let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/discovery.toml");
//! let source = Source::file(file);
//! let deadline = Duration::from_secs(2);
//! let gateway = source.load(deadline).await?.gateway(GatewayLimits::default())?;
//! let revision = gateway.config().revision;
//! assert_eq!(source.refresh(&gateway, deadline).await?, Update::Unchanged(revision));
//! # Ok(())
//! # }
//! ```

mod dns;
#[cfg(feature = "providers")]
pub use async_trait::async_trait;
pub use dns::DnsSource;
#[cfg(feature = "providers")]
pub use elura_core::{Error as StoreError, Result as StoreResult};
#[cfg(feature = "identity")]
pub use elura_providers::identity;
#[cfg(feature = "notification-alisms")]
pub mod notification;
#[cfg(feature = "providers")]
pub use elura_providers::{ProviderError, ProviderName, ProviderResult};
#[cfg(feature = "otp")]
pub mod otp;
#[cfg(feature = "providers")]
pub mod payment;
use liltwire_gateway::{Config, Gateway, GatewayLimits, discovery::Discovery};
use serde::Deserialize;
use std::{
    io::{self, ErrorKind},
    path::PathBuf,
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    time::{Instant, MissedTickBehavior, interval, timeout},
};
pub use tokio_util::sync::CancellationToken;

#[cfg(any(
    feature = "redis",
    feature = "postgres",
    feature = "mysql",
    feature = "fjall"
))]
pub use liltwire_storage::{Database, PoolConfig};

/// Maximum UTF-8 document size. For shared stores also set PoolConfig::max_payload.
pub const MAX_DOCUMENT: usize = 512 * 1024;

/// The revision covers both addresses and availability. Changing any field
/// requires a higher revision, even when only the healthy set changes.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoverySnapshot {
    /// Service identity, revision and the complete set of backend definitions.
    pub routes: Config,
    /// Health membership and circuit policy installed with the same revision as the routes.
    pub discovery: Discovery,
}

impl DiscoverySnapshot {
    /// Parse and validate before constructing or touching a gateway.
    pub fn parse(text: &str) -> io::Result<Self> {
        if text.len() > MAX_DOCUMENT {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let snapshot: Self = toml::from_str(text)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid discovery document"))?;
        snapshot.routes.validate()?;
        snapshot.discovery.validate(&snapshot.routes)?;
        Ok(snapshot)
    }

    /// Create the initial gateway. Pass its clones to listeners and subsequent refreshes.
    pub fn gateway(self, limits: GatewayLimits) -> io::Result<Gateway> {
        Gateway::with_discovery(self.routes, limits, self.discovery)
    }

    fn apply(self, gateway: &Gateway) -> io::Result<Update> {
        let current = gateway.config();
        let revision = self.routes.revision;
        if self.routes.service != current.service || revision < current.revision {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "wrong discovery service or stale revision",
            ));
        }
        if revision == current.revision {
            // The revision is the publication identity. Do not compare health
            // lists or silently apply a conflicting update under the same ID.
            return Ok(Update::Unchanged(revision));
        }
        // The gateway rechecks the revision under its registration lock.
        gateway.reload_discovery(self.routes, self.discovery)?;
        Ok(Update::Applied(revision))
    }
}

/// Successful outcomes only. Never infer an empty healthy set from a read error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Update {
    /// The gateway accepted this revision and uses it for new admissions.
    Applied(u64),
    /// This revision was already installed. Reusing a revision never replaces its contents.
    Unchanged(u64),
}

/// A provider handle owns no background task. Clone handles to reuse pools.
#[derive(Clone)]
pub enum Source {
    /// Resolve a trusted host and port. Construct with [Source::dns].
    Dns(DnsSource),
    /// Read a bounded UTF-8 document from a regular file on each refresh.
    File(PathBuf),
    #[cfg(feature = "sqlite")]
    /// Fetch one document by service name from a host-managed SQLite table.
    Sqlite {
        /// Connection pool shared with other readers of the discovery table.
        pool: sqlx::SqlitePool,
        /// Row key that must also match the service name inside the document.
        service: String,
    },
    #[cfg(any(
        feature = "redis",
        feature = "postgres",
        feature = "mysql",
        feature = "fjall"
    ))]
    /// Read a complete document from a shared storage namespace.
    Database {
        /// Handle whose clones share connection, admission and timeout limits.
        db: Database,
        /// Business key used by the trusted publisher for atomic replacement.
        key: String,
    },
}

impl Source {
    /// Select a file without opening it until the next load or refresh.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self::File(path.into())
    }

    /// One row per service in `liltwire_discovery(service TEXT PRIMARY KEY, document BLOB NOT NULL)`.
    /// The control plane owns schema creation and atomic row replacement.
    #[cfg(feature = "sqlite")]
    pub fn sqlite(pool: sqlx::SqlitePool, service: impl Into<String>) -> Self {
        Self::Sqlite {
            pool,
            service: service.into(),
        }
    }

    /// Uses the host's bounded Redis, PostgreSQL, MySQL or Fjall store. The key
    /// names a complete discovery document in its business-value namespace.
    #[cfg(any(
        feature = "redis",
        feature = "postgres",
        feature = "mysql",
        feature = "fjall"
    ))]
    pub fn database(db: Database, key: impl Into<String>) -> Self {
        Self::Database {
            db,
            key: key.into(),
        }
    }

    async fn read(&self) -> io::Result<DiscoverySnapshot> {
        let bytes = match self {
            Self::Dns(dns) => return dns.load().await,
            Self::File(path) => {
                let metadata = tokio::fs::metadata(path).await?;
                if !metadata.is_file() {
                    return Err(ErrorKind::InvalidInput.into());
                }
                if metadata.len() > MAX_DOCUMENT as u64 {
                    return Err(ErrorKind::FileTooLarge.into());
                }
                let mut bytes = Vec::with_capacity(metadata.len() as usize);
                // Metadata is only a hint. A concurrent replacement can grow the
                // document before open, so retain a sentinel byte for the size check.
                tokio::fs::File::open(path)
                    .await?
                    .take(MAX_DOCUMENT as u64 + 1)
                    .read_to_end(&mut bytes)
                    .await?;
                bytes
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite { pool, service } => {
                // Read at most one byte beyond the cap, even for oversized rows.
                sqlx::query_scalar::<_, Vec<u8>>(
                    "SELECT substr(CAST(document AS BLOB), 1, ?) \
                     FROM liltwire_discovery WHERE service = ?",
                )
                .bind(MAX_DOCUMENT as i64 + 1)
                .bind(service)
                .fetch_optional(pool)
                .await
                .map_err(|_| io::Error::other("SQLite discovery read failed"))?
                .ok_or(ErrorKind::NotFound)?
            }
            #[cfg(any(
                feature = "redis",
                feature = "postgres",
                feature = "mysql",
                feature = "fjall"
            ))]
            Self::Database { db, key } => db.get(key).await?.ok_or(ErrorKind::NotFound)?,
        };
        if bytes.len() > MAX_DOCUMENT {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let text = std::str::from_utf8(&bytes).map_err(|_| ErrorKind::InvalidData)?;
        let snapshot = DiscoverySnapshot::parse(text)?;
        #[cfg(feature = "sqlite")]
        if let Self::Sqlite { service, .. } = self
            && service != &snapshot.routes.service
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "wrong service in discovery row",
            ));
        }
        Ok(snapshot)
    }

    /// Load a validated snapshot with a deadline on the provider read.
    ///
    /// # Errors
    /// A missing source is distinct from a valid empty healthy set. Reject reads
    /// above 512 KiB, invalid UTF-8, malformed TOML and unknown backend names.
    /// DNS also rejects empty answers and more than 64 distinct endpoints
    /// during the lifetime of the source.
    pub async fn load(&self, deadline: Duration) -> io::Result<DiscoverySnapshot> {
        valid_duration(deadline)?;
        timeout(deadline, self.read()).await?
    }

    /// Apply a strictly newer policy. Equal revisions leave the live policy intact.
    ///
    /// # Errors
    /// Read failures, stale revisions and rejected route changes leave the
    /// last accepted gateway configuration available to existing sessions.
    pub async fn refresh(&self, gateway: &Gateway, deadline: Duration) -> io::Result<Update> {
        self.load(deadline).await?.apply(gateway)
    }

    /// Poll immediately and then at a fixed interval. Errors reach `observe`
    /// without replacing the last accepted state or stopping the watcher.
    /// The callback must not block. Cancellation interrupts a pending read.
    pub async fn watch(
        self,
        gateway: Gateway,
        period: Duration,
        deadline: Duration,
        stop: CancellationToken,
        mut observe: impl FnMut(io::Result<Update>),
    ) -> io::Result<()> {
        valid_duration(period)?;
        valid_duration(deadline)?;
        let mut clock = interval(period);
        clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(()),
                _ = clock.tick() => {}
            }
            let snapshot = tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(()),
                result = self.load(deadline) => result,
            };
            if stop.is_cancelled() {
                return Ok(());
            }
            observe(snapshot.and_then(|s| s.apply(&gateway)));
        }
    }
}

fn valid_duration(duration: Duration) -> io::Result<()> {
    if duration < Duration::from_millis(1) || Instant::now().checked_add(duration).is_none() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid discovery timer",
        ));
    }
    Ok(())
}
