//! ember-cli: interactive command-line client for ember.
//!
//! Connects to an ember server over TCP (or TLS), sends commands as RESP3
//! frames, and pretty-prints responses. Supports one-shot mode, interactive
//! REPL, batch/pipe mode, watch mode, and named subcommands for cluster
//! management and benchmarking.

mod batch;
mod benchmark;
mod cluster;
mod commands;
mod connect;
mod doctor;
mod format;
mod repl;
mod watch;

use std::ffi::OsString;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use colored::Colorize;

use crate::connect::AuthCredentials;

/// Interactive CLI client for ember.
#[derive(Parser)]
#[command(name = "ember-cli", version, about)]
struct Args {
    /// Server hostname.
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    host: String,

    /// Server port.
    #[arg(short, long, default_value_t = 6379)]
    port: u16,

    /// Username for ACL AUTH (`AUTH <user> <password>`).
    #[arg(short = 'u', long, env = "EMBER_USER")]
    user: Option<String>,

    /// Password for AUTH. Prefer EMBER_PASSWORD or --password-file to avoid
    /// exposing credentials in process arguments.
    #[arg(short = 'a', long, env = "EMBER_PASSWORD", hide_env_values = true)]
    password: Option<String>,

    /// Path to a file containing the AUTH password (alternative to --password).
    /// Avoids exposing the password in process arguments; trailing CR/LF are trimmed.
    #[arg(long, env = "EMBER_PASSWORD_FILE")]
    password_file: Option<PathBuf>,

    /// Enable TLS for the connection.
    #[arg(long)]
    tls: bool,

    /// Path to a CA certificate (PEM) for verifying the server.
    /// Defaults to the system trust store when not set. Implies --tls.
    #[arg(long)]
    tls_ca_cert: Option<PathBuf>,

    /// Path to a client certificate chain (PEM) for mutual TLS (mTLS).
    /// Must be paired with --tls-key. Implies --tls.
    #[arg(long)]
    tls_cert: Option<PathBuf>,

    /// Path to a client private key (PEM) for mutual TLS (mTLS).
    /// Must be paired with --tls-cert. Implies --tls.
    #[arg(long)]
    tls_key: Option<PathBuf>,

    /// Override the TLS server name (SNI) used for certificate verification.
    /// Implies --tls.
    #[arg(long)]
    tls_domain: Option<String>,

    /// Skip TLS certificate verification (insecure, for development only).
    #[arg(long)]
    tls_insecure: bool,

    #[command(subcommand)]
    mode: Option<Mode>,
}

/// How to run the CLI.
#[derive(Subcommand)]
enum Mode {
    /// Cluster management commands.
    Cluster {
        #[command(subcommand)]
        cmd: cluster::ClusterCommand,
    },

    /// Run a built-in benchmark against the server.
    Benchmark(benchmark::BenchmarkArgs),

    /// Check server health and print a diagnostic snapshot.
    Doctor,

    /// Watch a key and print its value whenever it changes.
    ///
    /// Polls the server at the given interval. Press ctrl-c to stop.
    Watch {
        /// Key to monitor.
        key: String,
        /// Poll interval in milliseconds.
        #[arg(default_value_t = 1000)]
        interval_ms: u64,
    },

    /// One-shot mode: pass a raw command (e.g. `ember-cli SET key value`).
    #[command(external_subcommand)]
    Raw(Vec<OsString>),
}

fn main() -> ExitCode {
    let args = Args::parse();
    let auth = match resolve_auth(args.user, args.password, args.password_file.as_deref()) {
        Ok(auth) => auth,
        Err(msg) => {
            eprintln!("{}", format!("error: {msg}").red());
            return ExitCode::FAILURE;
        }
    };
    let tls = match connect::build_tls_config(
        args.tls,
        args.tls_ca_cert.as_deref(),
        args.tls_cert.as_deref(),
        args.tls_key.as_deref(),
        args.tls_domain.as_deref(),
        args.tls_insecure,
    ) {
        Ok(tls) => tls,
        Err(code) => return code,
    };

    let host = &args.host;
    let port = args.port;
    let auth_ref = auth.as_ref();
    let tls_ref = tls.as_ref();

    match args.mode {
        None => {
            if std::io::stdin().is_terminal() {
                repl::run_repl(host, port, auth_ref, tls_ref)
            } else {
                batch::run_batch(host, port, auth_ref, tls_ref)
            }
        }
        Some(Mode::Doctor) => doctor::run_doctor(host, port, auth_ref, tls_ref),
        Some(Mode::Watch { key, interval_ms }) => {
            watch::run_watch(host, port, auth_ref, tls_ref, &key, interval_ms)
        }
        Some(Mode::Cluster { cmd }) => cluster::run_cluster(&cmd, host, port, auth_ref, tls_ref),
        Some(Mode::Benchmark(bench_args)) => {
            benchmark::run_benchmark(&bench_args, host, port, auth_ref, tls_ref)
        }
        Some(Mode::Raw(raw)) => {
            let tokens: Vec<String> = raw
                .into_iter()
                .map(|s| s.to_string_lossy().into_owned())
                .collect();
            connect::run_with_runtime(connect::exec_oneshot(
                host, port, auth_ref, tls_ref, &tokens,
            ))
        }
    }
}

/// Resolves ACL username and password into [`AuthCredentials`].
///
/// When `--user` is set without a password, produces `AUTH <user> ""` so
/// passwordless (`nopass`) ACL users authenticate explicitly rather than
/// silently falling back to the `default` user.
fn resolve_auth(
    user: Option<String>,
    password: Option<String>,
    password_file: Option<&Path>,
) -> Result<Option<AuthCredentials>, String> {
    let password = resolve_password(password, password_file)?;
    Ok(match (user, password) {
        (Some(u), Some(pw)) => Some(AuthCredentials::user_and_password(u, pw)),
        (Some(u), None) => Some(AuthCredentials::user_and_password(u, "")),
        (None, Some(pw)) => Some(AuthCredentials::password_only(pw)),
        (None, None) => None,
    })
}

/// Resolves the AUTH password from `--password` / `EMBER_PASSWORD` or
/// `--password-file` / `EMBER_PASSWORD_FILE`.
///
/// The two sources are mutually exclusive. Trailing `\r` and `\n` characters
/// are trimmed from password files (matching `ember-server`'s
/// `--requirepass-file`), while preserving trailing spaces if part of a
/// password.
fn resolve_password(
    password: Option<String>,
    password_file: Option<&Path>,
) -> Result<Option<String>, String> {
    if password.is_some() && password_file.is_some() {
        return Err("--password and --password-file are mutually exclusive".to_string());
    }
    if let Some(pw) = password {
        return Ok(Some(pw));
    }
    if let Some(path) = password_file {
        let contents = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read --password-file '{}': {e}", path.display()))?;
        let trimmed = contents.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            return Err(format!("--password-file is empty: {}", path.display()));
        }
        return Ok(Some(trimmed.to_string()));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    use clap::{CommandFactory, Parser};

    use super::{resolve_auth, resolve_password, Args};
    use crate::connect::AuthCredentials;

    struct TempFile {
        path: PathBuf,
    }

    impl TempFile {
        fn write(contents: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("ember-cli-test-pw-{}-{n}.txt", std::process::id()));
            std::fs::write(&path, contents).unwrap();
            Self { path }
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    #[test]
    fn clap_exposes_password_env_and_password_file_flags() {
        let cmd = Args::command();
        let pw_arg = cmd
            .get_arguments()
            .find(|a| a.get_id() == "password")
            .unwrap();
        assert_eq!(pw_arg.get_env(), Some(OsStr::new("EMBER_PASSWORD")));
        assert!(pw_arg.is_hide_env_values_set());

        let file_arg = cmd
            .get_arguments()
            .find(|a| a.get_id() == "password_file")
            .unwrap();
        assert_eq!(file_arg.get_env(), Some(OsStr::new("EMBER_PASSWORD_FILE")));

        let user_arg = cmd.get_arguments().find(|a| a.get_id() == "user").unwrap();
        assert_eq!(user_arg.get_env(), Some(OsStr::new("EMBER_USER")));

        let parsed = Args::try_parse_from(["ember-cli", "--password-file", "/tmp/secret"]).unwrap();
        assert_eq!(
            parsed.password_file.as_deref(),
            Some(Path::new("/tmp/secret"))
        );

        let parsed_pw =
            Args::try_parse_from(["ember-cli", "-u", "alice", "-a", "hunter2"]).unwrap();
        assert_eq!(parsed_pw.user.as_deref(), Some("alice"));
        assert_eq!(parsed_pw.password.as_deref(), Some("hunter2"));

        let parsed_tls = Args::try_parse_from([
            "ember-cli",
            "--tls-cert",
            "/tmp/client.pem",
            "--tls-key",
            "/tmp/client.key",
            "--tls-domain",
            "cache.internal",
        ])
        .unwrap();
        assert_eq!(
            parsed_tls.tls_cert.as_deref(),
            Some(Path::new("/tmp/client.pem"))
        );
        assert_eq!(
            parsed_tls.tls_key.as_deref(),
            Some(Path::new("/tmp/client.key"))
        );
        assert_eq!(parsed_tls.tls_domain.as_deref(), Some("cache.internal"));

        let parsed_doctor = Args::try_parse_from(["ember-cli", "doctor"]).unwrap();
        assert!(matches!(parsed_doctor.mode, Some(super::Mode::Doctor)));
    }

    #[test]
    fn resolve_auth_handles_all_credential_combinations() {
        assert_eq!(resolve_auth(None, None, None).unwrap(), None);
        assert_eq!(
            resolve_auth(None, Some("pw".into()), None).unwrap(),
            Some(AuthCredentials::password_only("pw"))
        );
        assert_eq!(
            resolve_auth(Some("alice".into()), Some("pw".into()), None).unwrap(),
            Some(AuthCredentials::user_and_password("alice", "pw"))
        );
        assert_eq!(
            resolve_auth(Some("readonly".into()), None, None).unwrap(),
            Some(AuthCredentials::user_and_password("readonly", ""))
        );
    }

    #[test]
    fn resolve_password_none_and_direct() {
        assert_eq!(resolve_password(None, None).unwrap(), None);
        assert_eq!(
            resolve_password(Some("secret".into()), None).unwrap(),
            Some("secret".into())
        );
    }

    #[test]
    fn resolve_password_reads_file_and_trims_crlf() {
        let lf = TempFile::write("s3cr3t\n");
        assert_eq!(
            resolve_password(None, Some(&lf.path)).unwrap(),
            Some("s3cr3t".into())
        );

        let crlf = TempFile::write("s3cr3t\r\n");
        assert_eq!(
            resolve_password(None, Some(&crlf.path)).unwrap(),
            Some("s3cr3t".into())
        );

        let trailing_space = TempFile::write("s3cr3t \r\n\n");
        assert_eq!(
            resolve_password(None, Some(&trailing_space.path)).unwrap(),
            Some("s3cr3t ".into())
        );
    }

    #[test]
    fn resolve_password_rejects_both_empty_and_missing_file() {
        let f = TempFile::write("from-file\n");
        let err = resolve_password(Some("from-flag".into()), Some(&f.path)).unwrap_err();
        assert!(err.contains("mutually exclusive"), "{err}");

        let empty = TempFile::write("\r\n");
        let err = resolve_password(None, Some(&empty.path)).unwrap_err();
        assert!(err.contains("empty"), "{err}");

        let missing = Path::new("/nonexistent/ember-cli-missing-password-file");
        let err = resolve_password(None, Some(missing)).unwrap_err();
        assert!(err.contains("failed to read"), "{err}");
    }
}
