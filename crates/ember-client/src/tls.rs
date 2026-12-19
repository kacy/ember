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
    /// Private so mutations must go through [`with_ca_cert`](Self::with_ca_cert),
    /// which invalidates any cached `rustls::ClientConfig`.
    ca_cert: Option<PathBuf>,

    /// Optional TLS server name (SNI) override.
    ///
    /// When `None`, the host passed to `connect` is used for SNI and
    /// certificate hostname verification. Set this when connecting by IP
    /// address or through a tunnel whose certificate matches a different DNS
    /// name.
    pub domain_name: Option<String>,

    /// Skip server certificate chain and hostname verification.
    ///
    /// Logs a warning via `tracing::warn!` when built. Private so mutations
    /// must go through [`with_insecure`](Self::with_insecure), which
    /// invalidates any cached `rustls::ClientConfig`. Only use in development
    /// with self-signed certificates — never in production.
    insecure: bool,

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

    /// Returns the custom CA certificate path, if configured.
    pub fn ca_cert(&self) -> Option<&Path> {
        self.ca_cert.as_deref()
    }

    /// Returns `true` if server certificate chain and hostname verification is
    /// disabled.
    pub fn is_insecure(&self) -> bool {
        self.insecure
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
    /// Setting this to `true` skips CA chain and hostname checks (while still
    /// verifying TLS handshake signatures against the presented certificate)
    /// and should only be used in development or testing.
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
    /// Subsequent calls to [`with_ca_cert`](Self::with_ca_cert) or
    /// [`with_insecure`](Self::with_insecure) automatically invalidate the
    /// cached configuration.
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

/// A certificate verifier that skips CA chain and hostname checks while still
/// verifying TLS handshake signatures against the presented certificate's
/// public key. Used only when [`TlsClientConfig::with_insecure`] is set to
/// `true`.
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
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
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
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use rustls::pki_types::{CertificateDer, ServerName};
    use rustls::sign::{CertifiedKey, Signer, SigningKey};
    use rustls::{
        CertificateError, ClientConnection, Error as TlsError, ServerConfig, ServerConnection,
        SignatureAlgorithm, SignatureScheme, SupportedProtocolVersion,
    };

    use super::{crypto_provider, TlsClientConfig};

    /// Public-only self-signed Ed25519 X.509 certificate (CN=ember-test) used
    /// solely to verify that `with_insecure(true)` still rejects forged TLS
    /// handshake signatures from a peer that does not possess the private key.
    const TEST_ED25519_CERT_DER: &[u8] = &[
        0x30, 0x82, 0x01, 0x1d, 0x30, 0x81, 0xd0, 0xa0, 0x03, 0x02, 0x01, 0x02, 0x02, 0x14, 0x44,
        0xff, 0x03, 0xda, 0xd2, 0x62, 0x1c, 0x50, 0x5c, 0x71, 0x04, 0x53, 0xb9, 0x45, 0xd1, 0xac,
        0x90, 0x53, 0xa9, 0xb0, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x30, 0x15, 0x31, 0x13,
        0x30, 0x11, 0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x0a, 0x65, 0x6d, 0x62, 0x65, 0x72, 0x2d,
        0x74, 0x65, 0x73, 0x74, 0x30, 0x1e, 0x17, 0x0d, 0x32, 0x36, 0x31, 0x32, 0x31, 0x39, 0x30,
        0x32, 0x31, 0x31, 0x34, 0x32, 0x5a, 0x17, 0x0d, 0x32, 0x36, 0x31, 0x32, 0x32, 0x30, 0x30,
        0x32, 0x31, 0x31, 0x34, 0x32, 0x5a, 0x30, 0x15, 0x31, 0x13, 0x30, 0x11, 0x06, 0x03, 0x55,
        0x04, 0x03, 0x0c, 0x0a, 0x65, 0x6d, 0x62, 0x65, 0x72, 0x2d, 0x74, 0x65, 0x73, 0x74, 0x30,
        0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00, 0x59, 0x02, 0x59, 0x25,
        0x33, 0xfd, 0xa1, 0xf4, 0x36, 0x42, 0x4e, 0xa6, 0x76, 0x64, 0x45, 0xf6, 0x29, 0x64, 0xd7,
        0xd1, 0x8e, 0xcf, 0xfe, 0xe0, 0x4d, 0xef, 0x61, 0x28, 0x3b, 0x41, 0xc9, 0x26, 0xa3, 0x32,
        0x30, 0x30, 0x30, 0x1d, 0x06, 0x03, 0x55, 0x1d, 0x0e, 0x04, 0x16, 0x04, 0x14, 0x22, 0x3a,
        0x99, 0x95, 0xa0, 0xd4, 0xad, 0xd3, 0x43, 0x69, 0x42, 0x0c, 0x62, 0x1d, 0xce, 0x98, 0x87,
        0x30, 0x93, 0xc9, 0x30, 0x0f, 0x06, 0x03, 0x55, 0x1d, 0x13, 0x01, 0x01, 0xff, 0x04, 0x05,
        0x30, 0x03, 0x01, 0x01, 0xff, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x41, 0x00,
        0xd8, 0x6b, 0xf8, 0x7b, 0x42, 0x6e, 0xe6, 0x41, 0xd3, 0xfe, 0x58, 0x13, 0xa3, 0xe6, 0x69,
        0x79, 0xad, 0xe4, 0x96, 0x9e, 0xb6, 0x05, 0x36, 0xc2, 0x5d, 0x3b, 0xc4, 0x76, 0xa6, 0x3d,
        0x83, 0x07, 0x9a, 0x3f, 0xf5, 0xed, 0x74, 0xcc, 0x5e, 0xc2, 0xe5, 0x45, 0x2e, 0xf3, 0xe8,
        0x09, 0x41, 0x84, 0x46, 0x9c, 0x20, 0x2f, 0xf5, 0x30, 0xde, 0x40, 0x58, 0x9c, 0x04, 0xd6,
        0xdc, 0x7c, 0xa8, 0x05,
    ];

    #[derive(Debug)]
    struct ForgedEd25519Key;

    #[derive(Debug)]
    struct ForgedEd25519Signer;

    impl SigningKey for ForgedEd25519Key {
        fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
            offered
                .contains(&SignatureScheme::ED25519)
                .then(|| Box::new(ForgedEd25519Signer) as Box<dyn Signer>)
        }

        fn algorithm(&self) -> SignatureAlgorithm {
            SignatureAlgorithm::ED25519
        }
    }

    impl Signer for ForgedEd25519Signer {
        fn sign(&self, _message: &[u8]) -> Result<Vec<u8>, TlsError> {
            Ok(vec![0xAA; 64])
        }

        fn scheme(&self) -> SignatureScheme {
            SignatureScheme::ED25519
        }
    }

    fn run_forged_handshake(version: &'static SupportedProtocolVersion) -> Result<(), TlsError> {
        let provider = crypto_provider();
        let certified = Arc::new(CertifiedKey::new(
            vec![CertificateDer::from(TEST_ED25519_CERT_DER)],
            Arc::new(ForgedEd25519Key),
        ));
        let server_cfg = Arc::new(
            ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(&[version])
                .unwrap()
                .with_no_client_auth()
                .with_cert_resolver(Arc::new(SingleCertResolver(certified))),
        );
        let client_cfg = TlsClientConfig::new()
            .with_insecure(true)
            .build_rustls_config()
            .unwrap();

        let server_name = ServerName::try_from("ember-test").unwrap();
        let mut client = ClientConnection::new(client_cfg, server_name).unwrap();
        let mut server = ServerConnection::new(server_cfg).unwrap();

        let mut c_to_s = Vec::new();
        let mut s_to_c = Vec::new();

        for _ in 0..8 {
            c_to_s.clear();
            while client.wants_write() {
                client.write_tls(&mut c_to_s).unwrap();
            }
            if !c_to_s.is_empty() {
                let mut slice = c_to_s.as_slice();
                server.read_tls(&mut slice).unwrap();
                let _ = server.process_new_packets();
            }

            s_to_c.clear();
            while server.wants_write() {
                server.write_tls(&mut s_to_c).unwrap();
            }
            if !s_to_c.is_empty() {
                let mut slice = s_to_c.as_slice();
                client.read_tls(&mut slice).unwrap();
                client.process_new_packets()?;
            }

            if !client.is_handshaking() {
                return Ok(());
            }
        }
        panic!("handshake did not terminate");
    }

    #[derive(Debug)]
    struct SingleCertResolver(Arc<CertifiedKey>);

    impl rustls::server::ResolvesServerCert for SingleCertResolver {
        fn resolve(
            &self,
            _client_hello: rustls::server::ClientHello<'_>,
        ) -> Option<Arc<CertifiedKey>> {
            Some(Arc::clone(&self.0))
        }
    }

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
        assert!(!modified.is_insecure());
        assert_eq!(modified.ca_cert(), Some(Path::new("/nonexistent/ca.pem")));
        assert!(modified.build_rustls_config().is_err());
    }

    #[test]
    fn getters_reflect_configured_tls_settings() {
        let default_cfg = TlsClientConfig::new();
        assert_eq!(default_cfg.ca_cert(), None);
        assert!(!default_cfg.is_insecure());

        let custom = default_cfg
            .with_ca_cert("/etc/ssl/ember-ca.pem")
            .with_insecure(true);
        assert_eq!(custom.ca_cert(), Some(Path::new("/etc/ssl/ember-ca.pem")));
        assert!(custom.is_insecure());
    }

    #[test]
    fn insecure_mode_still_rejects_forged_tls12_and_tls13_handshake_signatures() {
        for version in [&rustls::version::TLS13, &rustls::version::TLS12] {
            let err = run_forged_handshake(version).unwrap_err();
            assert!(
                matches!(
                    err,
                    TlsError::InvalidCertificate(CertificateError::BadSignature)
                        | TlsError::DecryptError
                ),
                "expected BadSignature/DecryptError for {version:?}, got {err:?}"
            );
        }
    }
}
