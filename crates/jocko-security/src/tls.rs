use crate::principal::Principal;
use anyhow::{Context, Result};
use rustls::RootCertStore;
use rustls::ServerConfig;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;
use x509_parser::prelude::{FromDer, X509Certificate};

/// Server TLS / mTLS configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    /// Optional CA bundle used to verify client certificates (mTLS).
    pub client_ca_path: Option<PathBuf>,
    /// If true and `client_ca_path` is set, reject clients without a valid certificate.
    #[serde(default)]
    pub require_client_auth: bool,
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let f = File::open(path).with_context(|| format!("open TLS cert {:?}", path))?;
    let mut reader = BufReader::new(f);
    let certs: Vec<_> = rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("parse PEM certs in {:?}", path))?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {:?}", path);
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let f = File::open(path).with_context(|| format!("open TLS key {:?}", path))?;
    let mut reader = BufReader::new(f);
    rustls_pemfile::private_key(&mut reader)
        .with_context(|| format!("parse PEM private key in {:?}", path))?
        .ok_or_else(|| anyhow::anyhow!("no private key found in {:?}", path))
}

/// Build a `tokio_rustls::TlsAcceptor` using the ring crypto provider.
pub fn build_tls_acceptor(cfg: &TlsConfig) -> Result<TlsAcceptor> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let certs = load_certs(&cfg.cert_path)?;
    let key = load_private_key(&cfg.key_path)?;

    let builder = ServerConfig::builder();
    let server_config = if let Some(ca_path) = &cfg.client_ca_path {
        let ca_certs = load_certs(ca_path)?;
        let mut roots = RootCertStore::empty();
        for cert in ca_certs {
            roots.add(cert).context("add client CA cert")?;
        }
        let verifier_builder = WebPkiClientVerifier::builder(Arc::new(roots));
        let verifier = if cfg.require_client_auth {
            verifier_builder.build().context("build mTLS verifier")?
        } else {
            verifier_builder
                .allow_unauthenticated()
                .build()
                .context("build optional mTLS verifier")?
        };
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .context("configure mTLS server cert")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("configure TLS server cert")?
    };

    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

/// Extract a Kafka `Principal` (`User:<CN>`) from a peer's presented X.509 client certificate.
pub fn extract_peer_principal(conn: &rustls::ServerConnection) -> Option<Principal> {
    let certs = conn.peer_certificates()?;
    let leaf = certs.first()?;
    let (_, parsed) = X509Certificate::from_der(leaf.as_ref()).ok()?;
    for cn in parsed.subject().iter_common_name() {
        if let Ok(s) = cn.as_str()
            && !s.is_empty()
        {
            return Some(Principal::user(s));
        }
    }
    Some(Principal::user(parsed.subject().to_string()))
}
