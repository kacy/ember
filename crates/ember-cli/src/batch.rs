//! Batch mode: reads commands from stdin line by line and executes them.
//!
//! Useful for scripting and CI pipelines:
//!
//!   echo 'SET mykey "hello world"' | ember-cli
//!   ember-cli < commands.txt
//!
//! Blank lines and lines beginning with `#` are treated as comments and
//! skipped. Each non-empty line is tokenized (supporting single and double
//! quotes) and sent as a RESP3 command. Results are printed to stdout;
//! server and transport errors go to stderr.

use std::io::{self, BufRead};
use std::process::ExitCode;

use colored::Colorize;
use ember_client::TlsClientConfig;
use ember_protocol::Frame;

use crate::connect::{self, AuthCredentials};
use crate::format::format_response;
use crate::repl::tokenize;

/// Reads commands from stdin line by line and executes them against the server.
///
/// Exits with failure if stdin cannot be read, a line has invalid quoting, or
/// the connection breaks. Server-level errors (e.g. wrong type, wrong arity)
/// are printed to stderr and do not stop processing.
pub(crate) fn run_batch(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    connect::run_with_runtime(run_batch_async(host, port, auth, tls))
}

async fn run_batch_async(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    let mut conn = match connect::connect_and_auth(host, port, auth, tls).await {
        Ok(c) => c,
        Err(code) => return code,
    };

    let mut exit_code = ExitCode::SUCCESS;
    let stdin = io::stdin();

    for (idx, line) in stdin.lock().lines().enumerate() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                eprintln!("{}", format!("read error: {e}").red());
                exit_code = ExitCode::FAILURE;
                break;
            }
        };

        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }

        let tokens = match tokenize(trimmed) {
            Ok(t) => t,
            Err(e) => {
                eprintln!("{}", format!("parse error on line {}: {e}", idx + 1).red());
                exit_code = ExitCode::FAILURE;
                break;
            }
        };
        if tokens.is_empty() {
            continue;
        }

        match conn.send(&tokens).await {
            Ok(frame @ Frame::Error(_)) => eprintln!("{}", format_response(&frame)),
            Ok(frame) => println!("{}", format_response(&frame)),
            Err(e) => {
                eprintln!("{}", format!("error: {e}").red());
                exit_code = ExitCode::FAILURE;
                break;
            }
        }
    }

    conn.disconnect().await;
    exit_code
}
