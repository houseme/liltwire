//! Namespace-scoped Kubernetes API access. Grant EndpointSlice list/watch to
//! discovery, Lease get to observers, and Lease get/create/update to coordinators.
//! Use a separate Lease per application, region and realm.

mod endpoints;
mod lease;

pub use endpoints::{EndpointWatcherConfig, EndpointWatcherStats, KubernetesWorldDiscovery};
pub use lease::{
    Assignments, LeaderElectionConfig, OwnershipCoordinator, OwnershipObserver, run_leader_elected,
};
use reqwest::{Certificate, Client, Method, RequestBuilder, Response, Url, redirect};
use serde::de::DeserializeOwned;
use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    time::Duration,
};

const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const MAX_BYTES: usize = 2 * 1024 * 1024;

/// Clones share a connection pool. API redirects and environment proxies are disabled.
#[derive(Clone, Debug)]
pub struct KubernetesClient {
    http: Client,
    base: String,
    namespace: String,
}

fn dns_label(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && !name.starts_with('-')
        && !name.ends_with('-')
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn transport(_: reqwest::Error) -> io::Error {
    io::Error::other("Kubernetes API transport failed")
}

impl KubernetesClient {
    /// Use the mounted ServiceAccount CA and reload the rotating bearer token per request.
    pub async fn in_cluster(namespace: &str) -> io::Result<Self> {
        let ca = tokio::fs::read(format!("{SERVICE_ACCOUNT}/ca.crt")).await?;
        let certs = Certificate::from_pem_bundle(&ca).map_err(transport)?;
        if certs.is_empty() {
            return Err(ErrorKind::InvalidData.into());
        }
        Self::build(
            namespace,
            "https://kubernetes.default.svc".to_owned(),
            Client::builder().https_only(true).tls_certs_only(certs),
        )
    }

    /// Connect to a trusted, loopback-only kubectl proxy. Sends no credentials.
    pub fn local_proxy(namespace: &str, addr: SocketAddr) -> io::Result<Self> {
        if !addr.ip().is_loopback() || addr.port() == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Self::build(namespace, format!("http://{addr}"), Client::builder())
    }

    fn build(namespace: &str, base: String, builder: reqwest::ClientBuilder) -> io::Result<Self> {
        if !dns_label(namespace) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let http = builder
            .no_proxy()
            .redirect(redirect::Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(transport)?;
        Ok(Self {
            http,
            base,
            namespace: namespace.to_owned(),
        })
    }

    async fn request(
        &self,
        method: Method,
        group: &str,
        resource: &str,
        query: &[(&str, &str)],
    ) -> io::Result<RequestBuilder> {
        let mut url = Url::parse(&format!(
            "{}/apis/{group}/v1/namespaces/{}/{resource}",
            self.base, self.namespace
        ))
        .map_err(|_| ErrorKind::InvalidInput)?;
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut request = self.http.request(method, url);
        if self.base.starts_with("https://") {
            let token = tokio::fs::read_to_string(format!("{SERVICE_ACCOUNT}/token")).await?;
            if token.trim().is_empty() {
                return Err(ErrorKind::InvalidData.into());
            }
            request = request.bearer_auth(token.trim());
        }
        Ok(request)
    }
}

fn status(response: &Response) -> io::Result<()> {
    if !response.status().is_success() {
        return Err(io::Error::other(format!(
            "Kubernetes API returned {}",
            response.status()
        )));
    }
    Ok(())
}

async fn decode<T: DeserializeOwned>(mut response: Response) -> io::Result<T> {
    status(&response)?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(transport)? {
        if chunk.len() > MAX_BYTES - body.len() {
            return Err(ErrorKind::FileTooLarge.into());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| ErrorKind::InvalidData.into())
}
