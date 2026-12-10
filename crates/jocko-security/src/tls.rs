use crate::principal::Principal;
use anyhow::{Context, Result};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector, client::TlsStream};
use x509_cert::{Certificate, der::Decode};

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

/// Build a `tokio_rustls::TlsConnector` for inter-broker TLS/mTLS connections.
pub fn build_tls_connector(cfg: &TlsConfig) -> Result<TlsConnector> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let certs = load_certs(&cfg.cert_path)?;
    let key = load_private_key(&cfg.key_path)?;

    let mut roots = RootCertStore::empty();
    if let Some(ca_path) = &cfg.client_ca_path {
        let ca_certs = load_certs(ca_path)?;
        for cert in ca_certs {
            roots.add(cert).context("add trusted CA cert")?;
        }
    } else {
        for cert in &certs {
            roots.add(cert.clone()).context("add self-signed cert")?;
        }
    }

    let client_config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(certs, key)
        .context("configure inter-broker TLS client cert")?;

    Ok(TlsConnector::from(Arc::new(client_config)))
}

/// Establish a client TLS connection over `stream` verifying the peer against `host` (DNS or IP).
pub async fn connect_tls(
    connector: &TlsConnector,
    host: &str,
    stream: TcpStream,
) -> Result<TlsStream<TcpStream>> {
    let trimmed = host.trim_start_matches('[').trim_end_matches(']');
    let server_name = ServerName::try_from(trimmed.to_string())
        .map_err(|_| anyhow::anyhow!("invalid TLS server name '{host}'"))?;
    let tls_stream = connector
        .connect(server_name, stream)
        .await
        .with_context(|| format!("TLS handshake failed to '{host}'"))?;
    Ok(tls_stream)
}

/// Extract a Kafka `Principal` (`User:<subject DN>`, e.g. `User:CN=systemtest`) from a peer's
/// presented X.509 client certificate, matching Apache Kafka's `DefaultKafkaPrincipalBuilder`.
pub fn extract_peer_principal(conn: &rustls::ServerConnection) -> Option<Principal> {
    let certs = conn.peer_certificates()?;
    let leaf = certs.first()?;
    extract_principal_from_der(leaf.as_ref())
}

/// Extract a Kafka `Principal` from a DER-encoded X.509 certificate's RFC 2253 subject DN.
pub fn extract_principal_from_der(der: &[u8]) -> Option<Principal> {
    let parsed = Certificate::from_der(der).ok()?;
    // Use an LDAP DN encoder: attribute values can themselves contain RDN delimiters.
    let subject = parsed.tbs_certificate.subject.to_string();
    if subject.is_empty() {
        return None;
    }
    Some(Principal::user(subject))
}
