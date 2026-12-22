//! Watch mode: polls a key at a configurable interval and prints its value
//! whenever it changes.
//!
//! Run until ctrl-c is pressed:
//!   ember-cli watch mykey
//!   ember-cli watch mykey 500

use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use colored::Colorize;
use ember_client::TlsClientConfig;
use tokio::time::MissedTickBehavior;

use crate::connect::{self, AuthCredentials};
use crate::format::format_response;

/// Polls `key` every `interval_ms` milliseconds and prints its value when
/// it changes. Runs until ctrl-c is pressed or the connection fails.
pub(crate) fn run_watch(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
    key: &str,
    interval_ms: u64,
) -> ExitCode {
    connect::run_with_runtime(run_watch_async(host, port, auth, tls, key, interval_ms))
}

async fn run_watch_async(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
    key: &str,
    interval_ms: u64,
) -> ExitCode {
    let mut conn = match connect::connect_and_auth(host, port, auth, tls).await {
        Ok(c) => c,
        Err(code) => return code,
    };

    let period_ms = interval_ms.max(1);
    println!("watching key: {}", key.cyan());
    println!("interval: {period_ms}ms  (ctrl-c to stop)");
    println!();

    let mut ticker = tokio::time::interval(Duration::from_millis(period_ms));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    let mut last_value: Option<String> = None;
    let mut exit_code = ExitCode::SUCCESS;

    // Pin the shutdown future once so select! can poll it on every iteration
    // without re-registering the signal handler.
    let mut shutdown = std::pin::pin!(tokio::signal::ctrl_c());

    loop {
        tokio::select! {
            biased;

            _ = &mut shutdown => {
                println!("\nstopped.");
                break;
            }

            _ = ticker.tick() => {
                match conn.send(&["GET", key]).await {
                    Ok(frame) => {
                        let formatted = format_response(&frame);
                        if last_value.as_deref() != Some(formatted.as_str()) {
                            println!("{} {formatted}", timestamp().dimmed());
                            last_value = Some(formatted);
                        }
                    }
                    Err(e) => {
                        eprintln!("{}", format!("error: {e}").red());
                        exit_code = ExitCode::FAILURE;
                        break;
                    }
                }
            }
        }
    }

    conn.disconnect().await;
    exit_code
}

/// Returns the current Unix timestamp formatted for display.
fn timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format!("[{secs}]")
}
