//! TLS configuration and certificate loading.
//!
//! Provides utilities for setting up TLS with rustls, including loading
//! certificates and private keys from PEM files, and optionally configuring
//! client certificate verification (mTLS).

use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::RootCertStore;
use rustls_pki_types::pem::PemObject;
use thiserror::Error;
use tokio_rustls::TlsAcceptor;

/// TLS configuration loaded from command-line arguments.
#[derive(Debug, Clone)]
pub struct TlsConfig {
    /// Path to the server certificate (PEM format).
    pub cert_file: String,
    /// Path to the server private key (PEM format).
    pub key_file: String,
    /// Optional path to CA certificate for client verification.
    pub ca_cert_file: Option<String>,
    /// Whether to require client certificates (mTLS).
    pub auth_clients: bool,
}

/// Errors that can occur when loading TLS configuration.
#[derive(Debug, Error)]
pub enum TlsError {
    #[error("certificate file not found: {0}")]
    CertFileNotFound(String),

    #[error("private key file not found: {0}")]
    KeyFileNotFound(String),

    #[error("CA certificate file not found: {0}")]
    CaCertFileNotFound(String),

    #[error("failed to read certificate file: {0}")]
    CertReadError(#[source] io::Error),

    #[error("failed to parse PEM certificate: {0}")]
    PemError(String),

    #[error("failed to read private key file: {0}")]
    KeyReadError(#[source] io::Error),

    #[error("failed to read CA certificate file: {0}")]
    CaCertReadError(#[source] io::Error),

    #[error("no certificates found in file: {0}")]
    NoCertsFound(String),

    #[error("failed to build TLS config: {0}")]
    ConfigError(#[from] rustls::Error),

    #[error("failed to build client verifier: {0}")]
    VerifierError(String),
}

/// Opens a PEM file without a racy pre-open `exists()` check, mapping
/// `NotFound` to the caller's dedicated error variant.
fn open_pem_file(
    path: &str,
    not_found: fn(String) -> TlsError,
    read_err: fn(io::Error) -> TlsError,
) -> Result<BufReader<File>, TlsError> {
    File::open(Path::new(path))
        .map(BufReader::new)
        .map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                not_found(path.to_owned())
            } else {
                read_err(e)
            }
        })
}

/// Loads all PEM-encoded certificates from `path`.
fn load_pem_certs(
    path: &str,
    not_found: fn(String) -> TlsError,
    read_err: fn(io::Error) -> TlsError,
) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let reader = open_pem_file(path, not_found, read_err)?;
    let certs = CertificateDer::pem_reader_iter(reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsError::PemError(e.to_string()))?;
    if certs.is_empty() {
        return Err(TlsError::NoCertsFound(path.to_owned()));
    }
    Ok(certs)
}

/// Loads TLS configuration and creates a `TlsAcceptor` for RESP clients.
pub fn load_tls_acceptor(config: &TlsConfig) -> Result<TlsAcceptor, TlsError> {
    Ok(TlsAcceptor::from(Arc::new(load_server_config(config)?)))
}

/// Creates a `TlsAcceptor` for gRPC clients from the same configuration.
/// gRPC runs over HTTP/2, which clients ask for during the handshake.
#[cfg(feature = "grpc")]
pub fn load_grpc_acceptor(config: &TlsConfig) -> Result<TlsAcceptor, TlsError> {
    let mut server_config = load_server_config(config)?;
    server_config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

/// Builds the rustls server configuration.
///
/// Reads certificates and private key from PEM files. If `ca_cert_file` is
/// specified, sets up client certificate verification. When `auth_clients`
/// is true, clients must present valid certificates signed by the CA.
fn load_server_config(config: &TlsConfig) -> Result<rustls::ServerConfig, TlsError> {
    let certs = load_pem_certs(
        &config.cert_file,
        TlsError::CertFileNotFound,
        TlsError::CertReadError,
    )?;

    let key_reader = open_pem_file(
        &config.key_file,
        TlsError::KeyFileNotFound,
        TlsError::KeyReadError,
    )?;
    let key: PrivateKeyDer<'static> = PrivateKeyDer::from_pem_reader(key_reader)
        .map_err(|e| TlsError::PemError(e.to_string()))?;

    let server_config = if let Some(ref ca_path) = config.ca_cert_file {
        let ca_certs = load_pem_certs(
            ca_path,
            TlsError::CaCertFileNotFound,
            TlsError::CaCertReadError,
        )?;

        let mut root_store = RootCertStore::empty();
        for cert in ca_certs {
            root_store
                .add(cert)
                .map_err(|e| TlsError::VerifierError(e.to_string()))?;
        }

        let mut builder = WebPkiClientVerifier::builder(Arc::new(root_store));
        if !config.auth_clients {
            // allow but don't require client certs
            builder = builder.allow_unauthenticated();
        }
        let verifier = builder
            .build()
            .map_err(|e| TlsError::VerifierError(e.to_string()))?;

        rustls::ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)?
    } else {
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)?
    };

    Ok(server_config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_missing_cert_file() {
        let config = TlsConfig {
            cert_file: "/nonexistent/cert.pem".into(),
            key_file: "/nonexistent/key.pem".into(),
            ca_cert_file: None,
            auth_clients: false,
        };
        match load_tls_acceptor(&config) {
            Err(TlsError::CertFileNotFound(_)) => {}
            Err(e) => panic!("expected CertFileNotFound, got: {e}"),
            Ok(_) => panic!("expected error, got Ok"),
        }
    }

    #[test]
    fn test_missing_key_file() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("test_cert.pem");
        std::fs::write(
            &cert_path,
            "-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n",
        )
        .unwrap();

        let config = TlsConfig {
            cert_file: cert_path.to_string_lossy().into(),
            key_file: "/nonexistent/key.pem".into(),
            ca_cert_file: None,
            auth_clients: false,
        };
        match load_tls_acceptor(&config) {
            Err(TlsError::KeyFileNotFound(_)) => {}
            Err(e) => panic!("expected KeyFileNotFound, got: {e}"),
            Ok(_) => panic!("expected error, got Ok"),
        }
    }
}
