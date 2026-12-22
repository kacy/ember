//! Shared Tokio runtime, TLS configuration, and connection helpers.
//!
//! Centralizes runtime creation, TLS preparation (caching the compiled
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

/// Credentials used to authenticate a connection (and re-authenticate on
/// automatic REPL reconnect).
///
/// Implements a redacted [`std::fmt::Debug`] so secrets are never written to
/// logs or panic output.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AuthCredentials {
    username: Option<String>,
    password: String,
}

impl AuthCredentials {
    /// Creates password-only credentials (`AUTH <password>`).
    pub(crate) fn password_only(password: impl Into<String>) -> Self {
        Self {
            username: None,
            password: password.into(),
        }
    }

    /// Creates ACL credentials (`AUTH <username> <password>`).
    pub(crate) fn user_and_password(
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            username: Some(username.into()),
            password: password.into(),
        }
    }

    /// Returns the ACL username, if any.
    pub(crate) fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }

    /// Returns the password.
    pub(crate) fn password(&self) -> &str {
        &self.password
    }
}

impl std::fmt::Debug for AuthCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthCredentials")
            .field("username", &self.username.as_ref().map(|_| "[REDACTED]"))
            .field("password", &"[REDACTED]")
            .finish()
    }
}

async fn connect_and_authenticate(
    host: &str,
    port: u16,
    username: Option<&str>,
    password: Option<&str>,
    config: &ClientConfig,
) -> Result<Client, ClientError> {
    let mut conn = Client::connect_with_config(host, port, config).await?;
    if let Some(pw) = password {
        let res = match username {
            Some(user) => conn.auth_user(user, pw).await,
            None => conn.auth(pw).await,
        };
        if let Err(e) = res {
            conn.disconnect().await;
            return Err(e);
        }
    }
    Ok(conn)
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
    connect_and_authenticate(host, port, None, password, config).await
}

/// Connects using `config` and authenticates with `auth` if provided.
///
/// Uses `AUTH <password>` for password-only credentials and
/// `AUTH <username> <password>` when an ACL username is set. Disconnects
/// cleanly if authentication fails so callers never leak a half-initialized
/// socket.
pub(crate) async fn connect_raw_with_auth(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    config: &ClientConfig,
) -> Result<Client, ClientError> {
    let username = auth.and_then(AuthCredentials::username);
    let password = auth.map(AuthCredentials::password);
    connect_and_authenticate(host, port, username, password, config).await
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

/// Connects, sends one command, prints the formatted response, and disconnects.
pub(crate) async fn exec_oneshot(
    host: &str,
    port: u16,
    password: Option<&str>,
    tls: Option<&TlsClientConfig>,
    command: &[String],
) -> ExitCode {
    let mut conn = match connect_and_auth(host, port, password, tls).await {
        Ok(c) => c,
        Err(code) => return code,
    };

    let exit_code = match conn.send(command).await {
        Ok(frame) => {
            println!("{}", crate::format::format_response(&frame));
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("{}", format!("error: {e}").red());
            ExitCode::FAILURE
        }
    };

    conn.disconnect().await;
    exit_code
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use ember_client::ClientError;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{build_tls_config, client_config, connect_raw_with_auth, AuthCredentials};

    #[test]
    fn build_tls_config_disabled_returns_none() {
        assert!(build_tls_config(false, None, false).unwrap().is_none());
    }

    #[test]
    fn build_tls_config_insecure_implies_tls() {
        let cfg = build_tls_config(false, None, true).unwrap().unwrap();
        assert!(cfg.is_insecure());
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

    #[test]
    fn auth_credentials_debug_redacts_secrets() {
        let pw_only = AuthCredentials::password_only("super-secret-pw");
        let pw_dbg = format!("{pw_only:?}");
        assert!(!pw_dbg.contains("super-secret-pw"));
        assert!(pw_dbg.contains("[REDACTED]"));

        let acl = AuthCredentials::user_and_password("alice-admin", "hunter2");
        let acl_dbg = format!("{acl:?}");
        assert!(!acl_dbg.contains("alice-admin"));
        assert!(!acl_dbg.contains("hunter2"));
        assert!(acl_dbg.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn connect_raw_with_auth_sends_expected_wire_commands() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let cfg = client_config(None);

        // 1. Password-only AUTH <pw>
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let n = sock.read(&mut buf).await.unwrap();
            let received = String::from_utf8_lossy(&buf[..n]).into_owned();
            sock.write_all(b"+OK\r\n").await.unwrap();
            (listener, received)
        });

        let creds = AuthCredentials::password_only("s3cr3t");
        let mut client = connect_raw_with_auth("127.0.0.1", port, Some(&creds), &cfg)
            .await
            .unwrap();
        let (listener, received) = server.await.unwrap();
        assert_eq!(received, "*2\r\n$4\r\nAUTH\r\n$6\r\ns3cr3t\r\n");
        client.disconnect().await;

        // 2. ACL AUTH <user> <pw>
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let n = sock.read(&mut buf).await.unwrap();
            let received = String::from_utf8_lossy(&buf[..n]).into_owned();
            sock.write_all(b"+OK\r\n").await.unwrap();
            (listener, received)
        });

        let acl_creds = AuthCredentials::user_and_password("alice", "s3cr3t");
        let mut client = connect_raw_with_auth("127.0.0.1", port, Some(&acl_creds), &cfg)
            .await
            .unwrap();
        let (listener, received) = server.await.unwrap();
        assert_eq!(
            received,
            "*3\r\n$4\r\nAUTH\r\n$5\r\nalice\r\n$6\r\ns3cr3t\r\n"
        );
        client.disconnect().await;

        // 3. Server rejects AUTH -> returns ClientError::AuthFailed
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"-WRONGPASS invalid credentials\r\n")
                .await
                .unwrap();
        });

        let err = connect_raw_with_auth("127.0.0.1", port, Some(&acl_creds), &cfg)
            .await
            .unwrap_err();
        server.await.unwrap();
        assert!(matches!(err, ClientError::AuthFailed(_)));
    }
}
