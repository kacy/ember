//! Shared Tokio runtime, TLS configuration, and connection helpers.
//!
//! Centralises runtime creation, TLS preparation (caching the compiled
//! `rustls::ClientConfig` across workers and cluster nodes), connecting via
//! `ember_client::Client::connect_with_config`, and `AUTH` handshakes.

use std::future::Future;
use std::path::Path;
use std::process::ExitCode;

use colored::Colorize;
use ember_client::{Client, ClientConfig, ClientError, TlsClientConfig};

/// Builds a multi-threaded Tokio runtime, printing an error on failure.
pub(crate) fn create_runtime() -> Result<tokio::runtime::Runtime, ExitCode> {
    tokio::runtime::Runtime::new().map_err(|e| {
        eprintln!("{}", format!("failed to create runtime: {e}").red());
        ExitCode::FAILURE
    })
}

/// Runs an async CLI entry point inside a fresh Tokio runtime.
pub(crate) fn run_with_runtime<F>(future: F) -> ExitCode
where
    F: Future<Output = ExitCode>,
{
    match create_runtime() {
        Ok(rt) => rt.block_on(future),
        Err(code) => code,
    }
}

/// Builds and prepares a [`TlsClientConfig`] from CLI flags.
///
/// Setting `--tls-ca-cert` or `--tls-insecure` implies `--tls` so credentials
/// are never silently sent over plaintext when TLS flags were supplied.
/// Calls [`TlsClientConfig::prepare`] once so the resulting config can be
/// cheaply cloned across benchmark workers or cluster connections.
pub(crate) fn build_tls_config(
    tls: bool,
    ca_cert: Option<&Path>,
    insecure: bool,
) -> Result<Option<TlsClientConfig>, ExitCode> {
    if !(tls || ca_cert.is_some() || insecure) {
        return Ok(None);
    }

    if insecure {
        eprintln!(
            "{}",
            "warning: TLS certificate verification is disabled".yellow()
        );
    }

    let mut config = TlsClientConfig::new().with_insecure(insecure);
    if let Some(path) = ca_cert {
        config = config.with_ca_cert(path);
    }

    config.prepare().map(Some).map_err(|e| {
        eprintln!("{}", format!("failed to initialize TLS: {e}").red());
        ExitCode::FAILURE
    })
}

/// Builds a default [`ClientConfig`] with optional TLS attached.
pub(crate) fn client_config(tls: Option<&TlsClientConfig>) -> ClientConfig {
    let mut config = ClientConfig::new();
    if let Some(tls) = tls {
        config = config.with_tls(tls.clone());
    }
    config
}

/// Connects using `config` and authenticates if `password` is provided.
///
/// Disconnects cleanly if authentication fails so callers never leak a
/// half-initialized socket.
pub(crate) async fn connect_raw(
    host: &str,
    port: u16,
    password: Option<&str>,
    config: &ClientConfig,
) -> Result<Client, ClientError> {
    let mut conn = Client::connect_with_config(host, port, config).await?;
    if let Some(pw) = password {
        if let Err(e) = conn.auth(pw).await {
            conn.disconnect().await;
            return Err(e);
        }
    }
    Ok(conn)
}

/// Connects to `host:port`, authenticates if needed, and prints a formatted
/// diagnostic on failure.
pub(crate) async fn connect_and_auth(
    host: &str,
    port: u16,
    password: Option<&str>,
    tls: Option<&TlsClientConfig>,
) -> Result<Client, ExitCode> {
    let config = client_config(tls);
    connect_raw(host, port, password, &config)
        .await
        .map_err(|e| {
            let msg = match e {
                ClientError::AuthFailed(_) => {
                    format!("authentication failed on {host}:{port}: {e}")
                }
                _ => format!("could not connect to {host}:{port}: {e}"),
            };
            eprintln!("{}", msg.red());
            ExitCode::FAILURE
        })
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{build_tls_config, client_config};

    #[test]
    fn build_tls_config_disabled_returns_none() {
        assert!(build_tls_config(false, None, false).unwrap().is_none());
    }

    #[test]
    fn build_tls_config_insecure_implies_tls() {
        let cfg = build_tls_config(false, None, true).unwrap().unwrap();
        assert!(cfg.insecure);
    }

    #[test]
    fn build_tls_config_missing_ca_returns_err() {
        let missing = Path::new("/nonexistent/ember-cli-test-ca.pem");
        assert!(build_tls_config(true, Some(missing), false).is_err());
    }

    #[test]
    fn client_config_attaches_tls() {
        assert!(client_config(None).tls.is_none());
        let tls = build_tls_config(false, None, true).unwrap().unwrap();
        assert!(client_config(Some(&tls)).tls.is_some());
    }
}
