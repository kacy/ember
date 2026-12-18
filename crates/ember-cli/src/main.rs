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
mod format;
mod repl;
mod watch;

use std::ffi::OsString;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use colored::Colorize;
use ember_client::TlsClientConfig;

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

    /// Password for AUTH.
    #[arg(short = 'a', long)]
    password: Option<String>,

    /// Enable TLS for the connection.
    #[arg(long)]
    tls: bool,

    /// Path to a CA certificate (PEM) for verifying the server.
    /// Defaults to the system trust store when not set.
    #[arg(long)]
    tls_ca_cert: Option<PathBuf>,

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
    let tls =
        match connect::build_tls_config(args.tls, args.tls_ca_cert.as_deref(), args.tls_insecure) {
            Ok(tls) => tls,
            Err(code) => return code,
        };

    let host = &args.host;
    let port = args.port;
    let password = args.password.as_deref();
    let tls_ref = tls.as_ref();

    match args.mode {
        None => {
            if std::io::stdin().is_terminal() {
                repl::run_repl(host, port, password, tls_ref)
            } else {
                batch::run_batch(host, port, password, tls_ref)
            }
        }
        Some(Mode::Watch { key, interval_ms }) => {
            watch::run_watch(host, port, password, tls_ref, &key, interval_ms)
        }
        Some(Mode::Cluster { cmd }) => cluster::run_cluster(&cmd, host, port, password, tls_ref),
        Some(Mode::Benchmark(bench_args)) => {
            benchmark::run_benchmark(&bench_args, host, port, password, tls_ref)
        }
        Some(Mode::Raw(raw)) => {
            let tokens: Vec<String> = raw
                .into_iter()
                .map(|s| s.to_string_lossy().into_owned())
                .collect();
            run_oneshot(host, port, password, tls_ref, &tokens)
        }
    }
}

/// Sends a single command and prints the response.
fn run_oneshot(
    host: &str,
    port: u16,
    password: Option<&str>,
    tls: Option<&TlsClientConfig>,
    command: &[String],
) -> ExitCode {
    connect::run_with_runtime(async {
        let mut conn = match connect::connect_and_auth(host, port, password, tls).await {
            Ok(c) => c,
            Err(code) => return code,
        };

        let exit_code = match conn.send(command).await {
            Ok(frame) => {
                println!("{}", format::format_response(&frame));
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{}", format!("error: {e}").red());
                ExitCode::FAILURE
            }
        };

        conn.disconnect().await;
        exit_code
    })
}
