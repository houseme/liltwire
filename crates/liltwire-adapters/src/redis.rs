//! Explicit standalone or cluster connections. Clones share a bounded command
//! budget. Each namespace is assigned one cluster hash tag for atomic scripts.
//! A timeout may follow a committed write. Reconcile before retrying it.

use redis::{
    Client, Cmd, FromRedisValue, RedisError,
    aio::{ConnectionManager, ConnectionManagerConfig, PubSub},
    cluster::ClusterClient,
    cluster_async::ClusterConnection,
};
use rustls as _;
use std::{
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    time::{Instant, MissedTickBehavior, interval, timeout},
};
use tokio_util::sync::CancellationToken;

const CONNECT: Duration = Duration::from_secs(3);
const COMMAND: Duration = Duration::from_secs(5);

enum Connection {
    Single(Box<Client>, ConnectionManager),
    Cluster(Box<ClusterClient>, ClusterConnection),
}

struct Shared {
    connection: Connection,
    slots: Semaphore,
    prefix: String,
}

/// A reusable connection with one environment-specific key prefix.
/// Open once during startup. Streams use a separate connection for blocking reads.
#[derive(Clone)]
pub struct RedisBackend(Arc<Shared>);

fn namespace(prefix: &str) -> io::Result<String> {
    let allowed = |c: u8| c.is_ascii_alphanumeric() || b"._-:".contains(&c);
    if !(1..=128).contains(&prefix.len()) {
        return Err(ErrorKind::InvalidInput.into());
    }
    if prefix.bytes().all(allowed) {
        return Ok(format!("lw:{{{prefix}}}"));
    }
    if let Some((before, tag)) = prefix.split_once('{')
        && let Some((tag, after)) = tag.split_once('}')
        && !tag.is_empty()
        && before
            .bytes()
            .chain(tag.bytes())
            .chain(after.bytes())
            .all(allowed)
    {
        return Ok(format!("lw:{prefix}"));
    }
    Err(ErrorKind::InvalidInput.into())
}

// Keep credentials, command arguments and raw server replies out of errors.
fn connection_error(error: RedisError) -> io::Error {
    let kind = match error.code() {
        Some("BUSYGROUP") => ErrorKind::AlreadyExists,
        Some("NOGROUP") => ErrorKind::NotFound,
        _ if error.is_timeout() => ErrorKind::TimedOut,
        _ if error.is_io_error() => ErrorKind::NotConnected,
        _ => ErrorKind::Other,
    };
    io::Error::new(kind, error.category())
}

impl RedisBackend {
    /// Connect to a standalone Redis. Use a unique prefix per environment.
    pub async fn connect(url: &str, prefix: &str) -> io::Result<Self> {
        let prefix = namespace(prefix)?;
        let client = Client::open(url).map_err(connection_error)?;
        Self::single(client, prefix).await
    }

    async fn single(client: Client, prefix: String) -> io::Result<Self> {
        let config = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(CONNECT))
            .set_response_timeout(Some(COMMAND))
            .set_number_of_retries(3);
        let link = timeout(CONNECT, client.get_connection_manager_with_config(config))
            .await?
            .map_err(connection_error)?;
        Ok(Self::new(
            Connection::Single(Box::new(client), link),
            prefix,
        ))
    }

    /// Connect using Redis Cluster topology discovery. The prefix may include
    /// one explicit nonempty hash tag, e.g. `game:{eu}:online`.
    pub async fn connect_cluster<'a>(
        nodes: impl IntoIterator<Item = &'a str>,
        prefix: &str,
    ) -> io::Result<Self> {
        let prefix = namespace(prefix)?;
        let nodes: Vec<_> = nodes.into_iter().take(65).collect();
        if !(1..=64).contains(&nodes.len()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let client = ClusterClient::builder(nodes)
            .connection_timeout(CONNECT)
            .response_timeout(COMMAND)
            .retries(3)
            .build()
            .map_err(connection_error)?;
        Self::cluster(client, prefix).await
    }

    async fn cluster(client: ClusterClient, prefix: String) -> io::Result<Self> {
        let link = timeout(CONNECT, client.get_async_connection())
            .await?
            .map_err(connection_error)?;
        Ok(Self::new(
            Connection::Cluster(Box::new(client), link),
            prefix,
        ))
    }

    fn new(connection: Connection, prefix: String) -> Self {
        Self(Arc::new(Shared {
            connection,
            slots: Semaphore::new(256),
            prefix,
        }))
    }

    pub(crate) fn key(&self, suffix: &str) -> String {
        format!("{}:{suffix}", self.0.prefix)
    }

    pub(crate) async fn query<T: FromRedisValue>(&self, cmd: &Cmd) -> io::Result<T> {
        let _slot = self
            .0
            .slots
            .try_acquire()
            .map_err(|_| ErrorKind::WouldBlock)?;
        timeout(COMMAND, async {
            match &self.0.connection {
                Connection::Single(_, c) => cmd.query_async(&mut c.clone()).await,
                Connection::Cluster(_, c) => cmd.query_async(&mut c.clone()).await,
            }
        })
        .await?
        .map_err(connection_error)
    }

    pub(crate) async fn dedicated(&self) -> io::Result<Self> {
        match &self.0.connection {
            Connection::Single(c, _) => Self::single((**c).clone(), self.0.prefix.clone()).await,
            Connection::Cluster(c, _) => Self::cluster((**c).clone(), self.0.prefix.clone()).await,
        }
    }

    pub(crate) async fn pubsub(&self) -> io::Result<PubSub> {
        let Connection::Single(client, _) = &self.0.connection else {
            return Err(ErrorKind::Unsupported.into());
        };
        timeout(CONNECT, client.get_async_pubsub())
            .await?
            .map_err(connection_error)
    }
}

/// Process-local readiness. A failed dependency must not restart the process.
pub struct RedisHealth {
    backend: RedisBackend,
    running: AtomicBool,
    ready: AtomicBool,
    checks: AtomicU64,
    failures: AtomicU64,
    latency_us: AtomicU64,
}

/// Independently sampled counters for readiness probes.
#[derive(Clone, Copy, Debug)]
pub struct RedisHealthStats {
    /// Completed PING attempts.
    pub checks: u64,
    /// Errors including timeouts.
    pub failures: u64,
    /// Most recent round trip, including failed attempts.
    pub latency_us: u64,
}

impl RedisHealth {
    /// Starts unready. Supervise [Self::run] alongside the service.
    pub fn new(backend: RedisBackend) -> Self {
        Self {
            backend,
            running: AtomicBool::new(false),
            ready: AtomicBool::new(false),
            checks: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            latency_us: AtomicU64::new(0),
        }
    }

    /// False before the first successful check and after the monitor exits.
    pub fn ready(&self) -> bool {
        self.ready.load(Relaxed)
    }

    /// The latest observation and cumulative counts across monitor restarts.
    pub fn stats(&self) -> RedisHealthStats {
        RedisHealthStats {
            checks: self.checks.load(Relaxed),
            failures: self.failures.load(Relaxed),
            latency_us: self.latency_us.load(Relaxed),
        }
    }

    /// Probe immediately, then periodically until shutdown. A transient failure
    /// makes the probe unready and the next successful PING restores it.
    pub async fn run(
        &self,
        shutdown: CancellationToken,
        period: Duration,
        deadline: Duration,
    ) -> io::Result<()> {
        if period < Duration::from_millis(1)
            || Instant::now().checked_add(period).is_none()
            || deadline.is_zero()
            || deadline > COMMAND
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.running.swap(true, Relaxed) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        struct Monitor<'a>(&'a RedisHealth);
        impl Drop for Monitor<'_> {
            fn drop(&mut self) {
                self.0.ready.store(false, Relaxed);
                self.0.running.store(false, Relaxed);
            }
        }
        let _monitor = Monitor(self);
        let mut timer = interval(period);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let ping = redis::cmd("PING");
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Ok(()),
            () = async {
                loop {
                    timer.tick().await;
                    let start = Instant::now();
                    let reply = timeout(deadline, self.backend.query::<String>(&ping)).await;
                    let ok = matches!(&reply, Ok(Ok(pong)) if pong == "PONG");
                    self.latency_us.store(start.elapsed().as_micros() as u64, Relaxed);
                    self.checks.fetch_add(1, Relaxed);
                    if !ok {
                        self.failures.fetch_add(1, Relaxed);
                    }
                    self.ready.store(ok, Relaxed);
                }
            } => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_tag_is_stable_for_all_suffixes() {
        assert_eq!(
            namespace("region:admission").unwrap(),
            "lw:{region:admission}"
        );
        assert_eq!(
            namespace("game:{realm}:online").unwrap(),
            "lw:game:{realm}:online"
        );
        assert!(namespace(&"x".repeat(129)).is_err());
    }
}
