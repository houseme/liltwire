//! Ephemeral identity for these loopback examples only. The client trusts
//! exactly the generated certificate and still checks the server name.
use rustls::{RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};

pub fn localhost() -> Result<(ServerConfig, RootCertStore), Box<dyn std::error::Error>> {
    let pair = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let cert = pair.cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(pair.signing_key.serialize_der());
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone())?;
    let server =
        ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())?;
    Ok((server, roots))
}
