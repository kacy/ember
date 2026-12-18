//! TLS configuration and connection helpers for ember-client.
//!
//! All items in this module are only compiled when the `tls` feature is
//! enabled (which is the default). Downstream code that disables the feature
//! can use [`Client::connect`](crate::Client::connect) for plain TCP without
//! pulling in rustls.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::connection::Transport;

/// TLS configuration for client connections.
///
/// Pass this to [`Client::connect_tls`](crate::Client::connect_tls) or attach
/// it to a [`ClientConfig`](crate::ClientConfig) to establish a TLS-encrypted
/// connection.
///
/// When opening many connections (for example in a pool or benchmark), call
/// [`prepare`](Self::prepare) once so the compiled `rustls::ClientConfig` is
/// cached and shared across clones instead of reloading CA files or the OS
/// trust store on every connect.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct TlsClientConfig {
    /// Path to a custom CA certificate (PEM format) for verifying the server.
    ///
    /// When `None`, the platform's native root certificate store is used.
    pub ca_cert: Option<PathBuf>,

    /// Optional TLS server name (SNI) override.
    ///
    /// When `None`, the host passed to `connect` is used for SNI and
    /// certificate hostname verification. Set this when connecting by IP
    /// address or through a tunnel whose certificate matches a different DNS
    /// name.
    pub domain_name: Option<String>,

    /// Skip server certificate verification entirely.
    ///
    /// Logs a warning via `tracing::warn!` when built. Only use in development
    /// with self-signed certificates — never in production.
    pub insecure: bool,

    /// Pre-built rustls configuration cached by [`prepare`](Self::prepare) or
    /// [`from_rustls_config`](Self::from_rustls_config).
    cached: Option<Arc<rustls::ClientConfig>>,
}

impl TlsClientConfig {
    /// Creates a default TLS configuration using the platform's native root
    /// certificate store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Wraps a caller-constructed `rustls::ClientConfig`.
    ///
    /// Can be combined with [`with_domain_name`](Self::with_domain_name) to
    /// override SNI.
    pub fn from_rustls_config(config: Arc<rustls::ClientConfig>) -> Self {
        Self {
            cached: Some(config),
            ..Self::default()
        }
    }

    /// Sets a custom PEM-encoded CA certificate path for server verification.
    pub fn with_ca_cert(mut self, path: impl Into<PathBuf>) -> Self {
        self.ca_cert = Some(path.into());
        self.cached = None;
        self
    }

    /// Overrides the TLS server name (SNI) used during the handshake.
    pub fn with_domain_name(mut self, domain: impl Into<String>) -> Self {
        self.domain_name = Some(domain.into());
        self
    }

    /// Enables or disables server certificate verification.
    ///
    /// Setting this to `true` skips all certificate checks and should only be
    /// used in development or testing.
    pub fn with_insecure(mut self, insecure: bool) -> Self {
        self.insecure = insecure;
        self.cached = None;
        self
    }

    /// Builds a `rustls::ClientConfig` from these settings.
    ///
    /// Reads any configured CA PEM file or loads the platform's native root
    /// store synchronously.
    pub fn build_rustls_config(&self) -> io::Result<Arc<rustls::ClientConfig>> {
        if let Some(ref cached) = self.cached {
            return Ok(Arc::clone(cached));
        }
        build_client_config(self).map(Arc::new)
    }

    /// Builds a reusable `tokio_rustls::TlsConnector` from these settings.
    pub fn build_connector(&self) -> io::Result<TlsConnector> {
        self.build_rustls_config().map(TlsConnector::from)
    }

    /// Pre-builds and caches the internal `rustls::ClientConfig` so subsequent
    /// connects (including via cloned configs) do not re-read PEM files or the
    /// OS certificate store.
    ///
    /// Do not mutate `ca_cert` or `insecure` directly after calling `prepare`.
    pub fn prepare(mut self) -> io::Result<Self> {
        let config = build_client_config(&self)?;
        self.cached = Some(Arc::new(config));
        Ok(self)
    }
}

/// Establishes a TCP connection and upgrades it to TLS.
pub(crate) async fn connect(
    host: &str,
    port: u16,
    config: &TlsClientConfig,
) -> io::Result<Transport> {
    let connector = config.build_connector()?;

    let sni_host = config.domain_name.as_deref().unwrap_or(host);
    let server_name = ServerName::try_from(sni_host.to_owned()).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid server name '{sni_host}': {e}"),
        )
    })?;

    let tcp = TcpStream::connect((host, port)).await?;
    // Disable Nagle before the TLS handshake so small handshake records and
    // subsequent RESP commands never hit delayed-ACK stalls.
    tcp.set_nodelay(true)?;

    let tls_stream = connector.connect(server_name, tcp).await?;
    Ok(Transport::Tls(Box::new(tls_stream)))
}

/// Returns the process-wide default crypto provider if installed, falling back
/// to `aws-lc-rs`.
fn crypto_provider() -> Arc<CryptoProvider> {
    CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
}

/// Builds a `rustls::ClientConfig` from the provided options.
fn build_client_config(config: &TlsClientConfig) -> io::Result<rustls::ClientConfig> {
    let provider = crypto_provider();
    let builder = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?;

    if config.insecure {
        tracing::warn!("TLS certificate verification is disabled");
        return Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier::new(provider)))
            .with_no_client_auth());
    }

    let roots = load_root_certs(config.ca_cert.as_deref())?;
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

/// Loads root certificates from a custom CA file or the system trust store.
fn load_root_certs(ca_cert_path: Option<&Path>) -> io::Result<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();

    if let Some(path) = ca_cert_path {
        let pem = std::fs::read(path).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("failed to read CA cert '{}': {e}", path.display()),
            )
        })?;
        let certs = CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

        if certs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("no certificates found in '{}'", path.display()),
            ));
        }

        for cert in certs {
            roots.add(cert).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid CA certificate: {e}"),
                )
            })?;
        }
    } else {
        let native_certs = rustls_native_certs::load_native_certs();
        if !native_certs.errors.is_empty() {
            tracing::debug!(
                errors = native_certs.errors.len(),
                "some native root certificates failed to load"
            );
        }
        // An operating system's store can hold legacy certificates rustls
        // cannot parse; skip those instead of failing on the first one.
        let (added, ignored) = roots.add_parsable_certificates(native_certs.certs);
        if ignored > 0 {
            tracing::debug!(
                added,
                ignored,
                "skipped unparsable native root certificates"
            );
        }
    }

    Ok(roots)
}

/// A certificate verifier that accepts any server certificate. Used only when
/// `TlsClientConfig::insecure` is `true`.
#[derive(Debug)]
struct NoVerifier {
    provider: Arc<CryptoProvider>,
}

impl NoVerifier {
    fn new(provider: Arc<CryptoProvider>) -> Self {
        Self { provider }
    }
}

impl rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::PathBuf;
    use std::sync::Arc;

    use super::TlsClientConfig;

    #[test]
    fn missing_ca_file_preserves_not_found_kind() {
        let cfg = TlsClientConfig::new().with_ca_cert("/nonexistent/ember-test-ca.pem");
        let err = cfg.build_rustls_config().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn directory_as_ca_file_does_not_masquerade_as_not_found() {
        let cfg = TlsClientConfig::new().with_ca_cert(std::env::temp_dir());
        let err = cfg.build_rustls_config().unwrap_err();
        assert_ne!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn prepare_caches_and_reuses_arc_across_clones() {
        let prepared = TlsClientConfig::new()
            .with_insecure(true)
            .with_domain_name("ember.local")
            .prepare()
            .expect("insecure config builds");
        let cloned = prepared.clone();

        let cfg1 = prepared.build_rustls_config().unwrap();
        let cfg2 = cloned.build_rustls_config().unwrap();
        assert!(Arc::ptr_eq(&cfg1, &cfg2));
        assert_eq!(cloned.domain_name.as_deref(), Some("ember.local"));
    }

    #[test]
    fn builder_invalidates_cached_config_when_security_settings_change() {
        let prepared = TlsClientConfig::new()
            .with_insecure(true)
            .prepare()
            .unwrap();
        let modified = prepared
            .with_insecure(false)
            .with_ca_cert(PathBuf::from("/nonexistent/ca.pem"));
        assert!(modified.build_rustls_config().is_err());
    }
}
