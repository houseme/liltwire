//! Revisioned game rules. A single writer validates and publishes complete
//! snapshots. A reader can pin one revision for an entire tick or request.
use serde::{Deserialize, de::DeserializeOwned};
use std::{io, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::AsyncReadExt,
    sync::watch,
    time::{Instant, MissedTickBehavior, timeout},
};

const MAX_BYTES: usize = 256 * 1024;

/// A complete configuration published as one immutable unit.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Revision<T> {
    /// Positive, strictly increasing publication number chosen by the configuration owner.
    pub revision: u64,
    /// All rules for this version. Consumers can pin the enclosing revision across a whole tick.
    pub values: T,
}

/// Single writer that validates complete replacements before publishing them to readers.
pub struct ConfigCenter<T> {
    published: watch::Sender<Arc<Revision<T>>>,
    validate: fn(&T) -> io::Result<()>,
}

/// Read-only handle. A slow reader jumps to the latest published revision.
#[derive(Clone)]
pub struct ConfigReader<T>(watch::Receiver<Arc<Revision<T>>>);

impl<T> ConfigReader<T> {
    /// Pin the latest configuration without advancing the change notification cursor.
    pub fn current(&self) -> Arc<Revision<T>> {
        self.0.borrow().clone()
    }
    /// Wait for a newer version and mark it seen. The last unseen update remains
    /// available after the publisher closes. Subsequent calls return None.
    pub async fn changed(&mut self) -> Option<Arc<Revision<T>>> {
        self.0.changed().await.ok()?;
        Some(self.0.borrow_and_update().clone())
    }
}

impl<T: PartialEq> ConfigCenter<T> {
    /// Reject a zero revision or invalid initial values before creating any subscribers.
    pub fn new(initial: Revision<T>, validate: fn(&T) -> io::Result<()>) -> io::Result<Self> {
        if initial.revision == 0 {
            return Err(super::invalid("revision must be positive"));
        }
        validate(&initial.values)?;
        Ok(Self {
            published: watch::channel(Arc::new(initial)).0,
            validate,
        })
    }

    /// Create an independent cursor starting at the currently published version.
    pub fn subscribe(&self) -> ConfigReader<T> {
        ConfigReader(self.published.subscribe())
    }

    /// Return false only for an exact retry. Stale versions and conflicting
    /// values at the same revision leave all subscribers on the previous state.
    pub fn publish(&mut self, next: Revision<T>) -> io::Result<bool> {
        let current = self.published.borrow().clone();
        if *current == next {
            return Ok(false);
        }
        if next.revision <= current.revision {
            return Err(super::invalid(
                "stale or conflicting configuration revision",
            ));
        }
        (self.validate)(&next.values)?;
        self.published.send_replace(Arc::new(next));
        Ok(true)
    }
}

impl<T: DeserializeOwned + PartialEq> ConfigCenter<T> {
    async fn read(path: &Path) -> io::Result<Revision<T>> {
        let text = timeout(Duration::from_secs(3), async {
            let meta = tokio::fs::metadata(path).await?;
            if !meta.is_file() || meta.len() > MAX_BYTES as u64 {
                return Err(super::invalid("invalid configuration file or size"));
            }
            // The file can grow or be replaced after metadata was read. A
            // sentinel byte distinguishes an exact-limit file from a larger one.
            let mut text = String::new();
            tokio::fs::File::open(path)
                .await?
                .take(MAX_BYTES as u64 + 1)
                .read_to_string(&mut text)
                .await?;
            if text.len() > MAX_BYTES {
                return Err(io::ErrorKind::FileTooLarge.into());
            }
            io::Result::Ok(text)
        })
        .await??;
        toml::from_str(&text).map_err(|_| super::invalid("malformed game configuration"))
    }

    /// Read a bounded TOML file with a three-second deadline, then validate the initial rules.
    pub async fn load(
        path: impl AsRef<Path>,
        validate: fn(&T) -> io::Result<()>,
    ) -> io::Result<Self> {
        Self::new(Self::read(path.as_ref()).await?, validate)
    }

    /// Read and publish a file atomically from the readers' perspective. An exact retry returns false.
    pub async fn reload(&mut self, path: impl AsRef<Path>) -> io::Result<bool> {
        self.publish(Self::read(path.as_ref()).await?)
    }

    /// Drop this future to cancel the poller. A failed read never publishes
    /// defaults or disables future reloads. Publish files by atomic replacement.
    pub async fn watch(
        &mut self,
        path: impl AsRef<Path>,
        period: Duration,
        mut report: impl FnMut(io::Result<u64>),
    ) -> io::Result<()> {
        if period.is_zero() || Instant::now().checked_add(period).is_none() {
            return Err(super::invalid("invalid reload period"));
        }
        let mut clock = tokio::time::interval(period);
        clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            clock.tick().await;
            match self.reload(&path).await {
                Ok(false) => (),
                Ok(true) => report(Ok(self.published.borrow().revision)),
                Err(e) => report(Err(e)),
            }
        }
    }
}
