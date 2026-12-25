//! Shared file-based TLS 1.3 policies. Load from trusted configuration
//! before serving. A configured client CA always requires a client certificate.
use crate::invalid;
use liltwire::tls::{ClientIdentity, TlsClient, server_config_builder};
use rustls::{
    RootCertStore, ServerConfig,
    crypto::aws_lc_rs::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    server::WebPkiClientVerifier,
};
use serde::{Deserialize, de::DeserializeOwned};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

/// Listener identity. A missing client CA selects server-only TLS.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerTls {
    /// PEM certificate chain, leaf first.
    pub cert: PathBuf,
    /// Exactly one PEM private key matching the leaf.
    pub key: PathBuf,
    /// CA roots for mandatory client authentication.
    pub client_ca: Option<PathBuf>,
}

/// Outbound identity and trust policy. Only the supplied roots are trusted.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientTls {
    /// PEM roots for server verification.
    pub ca: PathBuf,
    /// Expected service DNS name or IP address, independent of the dial address.
    pub server_name: String,
    /// Optional client certificate chain. Requires a matching key.
    pub cert: Option<PathBuf>,
    /// Client private key for mutual TLS.
    pub key: Option<PathBuf>,
}

fn profile<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    let data = fs::read_to_string(path)?;
    toml::from_str(&data).map_err(|_| invalid("invalid TLS profile"))
}

fn chain(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|_| invalid("cannot open TLS certificate file"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid("invalid PEM certificate"))?;
    if certs.is_empty() {
        return Err(invalid("empty TLS certificate chain"));
    }
    Ok(certs)
}
fn identity(cert: &Path, key: &Path) -> io::Result<ClientIdentity> {
    let certificate_chain = chain(cert)?;
    let mut keys =
        PrivateKeyDer::pem_file_iter(key).map_err(|_| invalid("cannot open TLS key file"))?;
    let Some(Ok(private_key)) = keys.next() else {
        return Err(invalid("missing or invalid PEM private key"));
    };
    if keys.next().is_some() {
        return Err(invalid("expected one TLS private key"));
    }
    Ok(ClientIdentity {
        certificate_chain,
        private_key,
    })
}
fn roots(path: &Path) -> io::Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for der in chain(path)? {
        roots
            .add(der)
            .map_err(|_| invalid("invalid TLS trust anchor"))?;
    }
    Ok(roots)
}

impl ServerTls {
    /// Parse a standalone TOML profile with paths relative to its parent.
    pub fn load(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let mut spec: Self = profile(path)?;
        spec.resolve_paths(path);
        Ok(spec)
    }

    /// Resolve relative paths against a containing TOML file.
    pub fn resolve_paths(&mut self, source: &Path) {
        let base = source.parent().unwrap_or(Path::new(""));
        self.cert = base.join(&self.cert);
        self.key = base.join(&self.key);
        if let Some(ca) = &mut self.client_ca {
            *ca = base.join(&*ca);
        }
    }

    /// Validate the certificate and matching key. A configured trust bundle
    /// must be nonempty. Anonymous clients are rejected in mutual TLS mode.
    pub fn build(&self) -> io::Result<ServerConfig> {
        let id = identity(&self.cert, &self.key)?;
        let server = server_config_builder().map_err(io::Error::other)?;
        let builder = match &self.client_ca {
            None => server.with_no_client_auth(),
            Some(ca) => {
                let verifier = WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots(ca)?),
                    Arc::new(default_provider()),
                )
                .build()
                .map_err(|_| invalid("invalid TLS client CA"))?;
                server.with_client_cert_verifier(verifier)
            }
        };
        builder
            .with_single_cert(id.certificate_chain, id.private_key)
            .map_err(|_| invalid("invalid TLS server identity or mismatched key"))
    }
}
impl ClientTls {
    /// Parse a standalone TOML profile with paths relative to its parent.
    pub fn load(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let mut spec: Self = profile(path)?;
        spec.resolve_paths(path);
        Ok(spec)
    }
    /// Resolve relative paths against a containing TOML file.
    pub fn resolve_paths(&mut self, source: &Path) {
        let base = source.parent().unwrap_or(Path::new(""));
        self.ca = base.join(&self.ca);
        for p in [&mut self.cert, &mut self.key].into_iter().flatten() {
            *p = base.join(&*p);
        }
    }
    /// Load the complete trust policy and optional client identity. Handshakes
    /// have a five-second deadline. Wrap TCP dialing in a caller deadline too.
    pub fn build(&self) -> io::Result<TlsClient> {
        let name = ServerName::try_from(self.server_name.clone())
            .map_err(|_| invalid("invalid TLS server name"))?;
        let client = match (&self.cert, &self.key) {
            (None, None) => None,
            (Some(cert), Some(key)) => Some(identity(cert, key)?),
            _ => return Err(invalid("TLS client identity requires both cert and key")),
        };
        TlsClient::new(roots(&self.ca)?, name, Duration::from_secs(5), client)
            .map_err(|_| invalid("invalid TLS client identity or mismatched key"))
    }
}
