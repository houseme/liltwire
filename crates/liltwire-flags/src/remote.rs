use super::Snapshot;
use std::{
    io::{self, ErrorKind},
    path::PathBuf,
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    time::{Instant, timeout},
};
const LIMIT: usize = 256 * 1024;

/// Host-selected source of complete TOML snapshots.
pub enum Source {
    /// Path to an atomically replaced file.
    File(PathBuf),
    /// HTTP client and endpoint, preferably created with Source::https.
    #[cfg(feature = "http")]
    Http(reqwest::Client, reqwest::Url),
}

impl Source {
    /// Build a TLS-only source without automatic redirects.
    #[cfg(feature = "http")]
    pub fn https(url: &str) -> io::Result<Self> {
        let url = reqwest::Url::parse(url).map_err(|_| ErrorKind::InvalidInput)?;
        if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| ErrorKind::InvalidInput)?;
        Ok(Self::Http(client, url))
    }

    async fn load(&self) -> io::Result<Snapshot> {
        let mut data = Vec::new();
        match self {
            Self::File(path) => {
                let mut file = tokio::fs::File::open(path).await?.take((LIMIT + 1) as u64);
                file.read_to_end(&mut data).await?;
            }
            #[cfg(feature = "http")]
            Self::Http(client, url) => {
                let mut response = client
                    .get(url.clone())
                    .send()
                    .await
                    .map_err(|_| ErrorKind::NotConnected)?;
                if !response.status().is_success() {
                    return Err(ErrorKind::InvalidData.into());
                }
                while let Some(chunk) =
                    response.chunk().await.map_err(|_| ErrorKind::InvalidData)?
                {
                    if chunk.len() > LIMIT - data.len() {
                        return Err(ErrorKind::FileTooLarge.into());
                    }
                    data.extend_from_slice(&chunk);
                }
            }
        }
        if data.len() > LIMIT {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let snapshot: Snapshot =
            toml::from_str(std::str::from_utf8(&data).map_err(|_| ErrorKind::InvalidData)?)
                .map_err(|_| ErrorKind::InvalidData)?;
        if snapshot.revision == 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        snapshot.values.validate()?;
        Ok(snapshot)
    }
}

/// Local polling health since the refresher was created.
#[derive(Default, Clone, Copy, Debug)]
pub struct Stats {
    /// Failed attempts excluding calls rejected during backoff.
    pub failures: u64,
    /// Current failure streak used to schedule the next probe.
    pub consecutive_failures: u32,
    /// Revision accepted by the publication callback.
    pub last_revision: u64,
}
/// Poll in a host-owned task. After five failures only one probe per minute is allowed.
#[derive(Default)]
pub struct Refresh {
    stats: Stats,
    retry: Option<Instant>,
}
impl Refresh {
    /// Read polling health without contacting the source.
    pub fn stats(&self) -> Stats {
        self.stats
    }
    /// Load and validate one snapshot, respecting backoff and preserving the last good revision.
    pub async fn poll(
        &mut self,
        source: &Source,
        publish: impl FnOnce(u64, super::FlagSet) -> io::Result<bool>,
    ) -> io::Result<bool> {
        if self.retry.is_some_and(|at| Instant::now() < at) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let attempt = async {
            let next = timeout(Duration::from_secs(3), source.load()).await??;
            if next.revision < self.stats.last_revision {
                return Err(ErrorKind::InvalidInput.into());
            }
            let applied = publish(next.revision, next.values)?;
            self.stats.last_revision = next.revision;
            Ok(applied)
        }
        .await;
        if attempt.is_err() {
            self.stats.failures = self.stats.failures.saturating_add(1);
            self.stats.consecutive_failures = self.stats.consecutive_failures.saturating_add(1);
            let n = self.stats.consecutive_failures;
            self.retry =
                Some(Instant::now() + Duration::from_secs(if n >= 5 { 60 } else { 1 << (n - 1) }));
        } else {
            self.stats.consecutive_failures = 0;
            self.retry = None;
        }
        attempt
    }
}
