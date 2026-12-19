//! Convert EndpointSlice data into a bounded set of ready World targets for a single Service
//! and named TCP port.

use super::{KubernetesClient, decode, dns_label, status, transport};
use crate::discovery::{WorldDiscovery, WorldTarget};
use async_trait::async_trait;
use reqwest::Method;
use serde::Deserialize;
use std::{
    collections::BTreeSet,
    io::{self, ErrorKind},
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{sync::watch, time::sleep};
use tokio_util::sync::CancellationToken;

#[derive(Deserialize)]
struct List {
    metadata: ListMeta,
    items: Vec<Slice>,
}

#[derive(Deserialize)]
struct ListMeta {
    #[serde(rename = "resourceVersion")]
    version: String,
    #[serde(rename = "continue")]
    next: Option<String>,
}

#[derive(Deserialize)]
struct Slice {
    #[serde(rename = "addressType")]
    family: String,
    ports: Option<Vec<Port>>,
    endpoints: Vec<Endpoint>,
}

#[derive(Deserialize)]
struct Port {
    name: Option<String>,
    protocol: Option<String>,
    port: Option<u16>,
}

#[derive(Deserialize)]
struct Endpoint {
    addresses: Vec<IpAddr>,
    #[serde(default)]
    conditions: Conditions,
}

#[derive(Default, Deserialize)]
struct Conditions {
    ready: Option<bool>,
    serving: Option<bool>,
    terminating: Option<bool>,
}

/// One Service and named TCP port. Create one discovery instance per routing scope.
#[derive(Clone, Debug)]
pub struct EndpointWatcherConfig {
    service: String,
    port: String,
    capacity: usize,
}

impl EndpointWatcherConfig {
    /// Bind each discovered address to the same connection capacity.
    pub fn new(service: &str, port: &str, capacity: usize) -> Self {
        Self {
            service: service.into(),
            port: port.into(),
            capacity,
        }
    }
}

/// Cumulative watch statistics shared by all clones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndpointWatcherStats {
    /// Complete snapshots fetched by the watch loop.
    pub snapshots: u64,
    /// Failed requests and invalid snapshots in the watch loop.
    pub failures: u64,
}

#[derive(Debug, Default)]
struct Counters {
    snapshots: AtomicU64,
    failures: AtomicU64,
}

/// Discover a bounded set of ready, non-terminating endpoints.
#[derive(Clone, Debug)]
pub struct KubernetesWorldDiscovery {
    client: KubernetesClient,
    config: EndpointWatcherConfig,
    counters: Arc<Counters>,
}

impl KubernetesWorldDiscovery {
    /// Reject invalid Service or port names and invalid per-World capacity.
    pub fn new(client: KubernetesClient, config: EndpointWatcherConfig) -> io::Result<Self> {
        if !dns_label(&config.service)
            || !dns_label(&config.port)
            || !(1..=65535).contains(&config.capacity)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            client,
            config,
            counters: Arc::default(),
        })
    }

    /// Read counters without contacting the API.
    pub fn stats(&self) -> EndpointWatcherStats {
        EndpointWatcherStats {
            snapshots: self.counters.snapshots.load(Relaxed),
            failures: self.counters.failures.load(Relaxed),
        }
    }

    async fn list(&self) -> io::Result<(Vec<WorldTarget>, String)> {
        let selector = format!("kubernetes.io/service-name={}", self.config.service);
        let response = self
            .client
            .request(
                Method::GET,
                "discovery.k8s.io",
                "endpointslices",
                &[("labelSelector", &selector)],
            )
            .await?
            .send()
            .await
            .map_err(transport)?;
        let list: List = decode(response).await?;
        if list.metadata.version.is_empty()
            || list.metadata.next.is_some_and(|token| !token.is_empty())
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut addresses = BTreeSet::new();
        for slice in list.items {
            let port = slice.ports.into_iter().flatten().find(|p| {
                p.name.as_deref() == Some(&self.config.port)
                    && p.protocol.as_deref().unwrap_or("TCP") == "TCP"
            });
            let Some(port) = port else { continue };
            let port = port
                .port
                .filter(|p| *p != 0)
                .ok_or(ErrorKind::InvalidData)?;
            for endpoint in slice.endpoints {
                let c = endpoint.conditions;
                if c.ready == Some(false) || c.terminating == Some(true) || c.serving == Some(false)
                {
                    continue;
                }
                for ip in endpoint.addresses {
                    if ip.is_unspecified()
                        || ip.is_multicast()
                        || !matches!(
                            (slice.family.as_str(), ip),
                            ("IPv4", IpAddr::V4(_)) | ("IPv6", IpAddr::V6(_))
                        )
                    {
                        return Err(ErrorKind::InvalidData.into());
                    }
                    addresses.insert(SocketAddr::new(ip, port));
                    if addresses.len() > 64 {
                        return Err(ErrorKind::FileTooLarge.into());
                    }
                }
            }
        }
        let targets = addresses
            .into_iter()
            .map(|addr| WorldTarget {
                world_id: format!(
                    "k8s-{}-{}",
                    addr.ip().to_string().replace(':', "-"),
                    addr.port()
                ),
                addr,
                capacity: self.config.capacity,
            })
            .collect();
        Ok((targets, list.metadata.version))
    }

    // Each event invalidates the snapshot. Relisting after the first event
    // coalesces concurrent changes and avoids applying partial watch batches.
    async fn refresh(&self, targets: &watch::Sender<Vec<WorldTarget>>) -> io::Result<()> {
        let (next, version) = self.list().await?;
        self.counters.snapshots.fetch_add(1, Relaxed);
        targets.send_if_modified(|previous| {
            if *previous == next {
                return false;
            }
            *previous = next;
            true
        });
        let selector = format!("kubernetes.io/service-name={}", self.config.service);
        let mut response = self
            .client
            .request(
                Method::GET,
                "discovery.k8s.io",
                "endpointslices",
                &[
                    ("labelSelector", &selector),
                    ("resourceVersion", &version),
                    ("watch", "true"),
                    ("timeoutSeconds", "30"),
                ],
            )
            .await?
            .timeout(Duration::from_secs(35))
            .send()
            .await
            .map_err(transport)?;
        status(&response)?;
        response.chunk().await.map_err(transport)?;
        Ok(())
    }

    /// Publish complete snapshots until shutdown or all receivers leave.
    /// A watch interruption, including HTTP 410, triggers a fresh list.
    /// Failed lists leave the last successful target set unchanged.
    pub async fn run(
        &self,
        targets: watch::Sender<Vec<WorldTarget>>,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        loop {
            tokio::select! {
                biased;
                ()=shutdown.cancelled()=>return Ok(()),
                ()=targets.closed()=>return Ok(()),
                ()=async {
                    if self.refresh(&targets).await.is_err() {
                        self.counters.failures.fetch_add(1, Relaxed);
                        sleep(Duration::from_secs(1)).await;
                    } else {
                        sleep(Duration::from_millis(100)).await;
                    }
                }=>{}
            }
        }
    }
}

#[async_trait]
impl WorldDiscovery for KubernetesWorldDiscovery {
    async fn discover(&self) -> io::Result<Vec<WorldTarget>> {
        Ok(self.list().await?.0)
    }
}
