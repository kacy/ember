//! `cluster check` health and slot coverage verification.

use std::process::ExitCode;

use colored::Colorize;
use ember_client::TlsClientConfig;
use ember_protocol::Frame;

use crate::connect;

use super::parse::{
    find_uncovered_ranges, format_slot_ranges, frame_to_string, parse_cluster_info_field,
    parse_host_port, parse_nodes_output, truncate_id,
};
use super::SLOT_COUNT;

/// Connects to a node, fetches `CLUSTER INFO` and `CLUSTER NODES`, and
/// verifies full 16384-slot coverage with no FAIL/PFAIL nodes.
pub(super) async fn run_cluster_check(
    addr: &str,
    password: Option<&str>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    let (host, port) = match parse_host_port(addr) {
        Ok(hp) => hp,
        Err(e) => {
            eprintln!("{}", format!("invalid address '{addr}': {e}").red());
            return ExitCode::FAILURE;
        }
    };

    let mut conn = match connect::connect_and_auth(host, port, password, tls).await {
        Ok(c) => c,
        Err(code) => return code,
    };

    let cluster_info = match conn.send(&["CLUSTER", "INFO"]).await {
        Ok(Frame::Error(e)) => {
            eprintln!("{}", format!("CLUSTER INFO failed: {e}").red());
            conn.disconnect().await;
            return ExitCode::FAILURE;
        }
        Ok(frame) => frame_to_string(&frame),
        Err(e) => {
            eprintln!("{}", format!("CLUSTER INFO failed: {e}").red());
            conn.disconnect().await;
            return ExitCode::FAILURE;
        }
    };

    let nodes_output = match conn.send(&["CLUSTER", "NODES"]).await {
        Ok(Frame::Error(e)) => {
            eprintln!("{}", format!("CLUSTER NODES failed: {e}").red());
            conn.disconnect().await;
            return ExitCode::FAILURE;
        }
        Ok(frame) => frame_to_string(&frame),
        Err(e) => {
            eprintln!("{}", format!("CLUSTER NODES failed: {e}").red());
            conn.disconnect().await;
            return ExitCode::FAILURE;
        }
    };

    conn.disconnect().await;

    let nodes = parse_nodes_output(&nodes_output);
    let mut errors: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut slot_coverage = vec![false; SLOT_COUNT as usize];
    let mut primary_count = 0usize;

    for node in &nodes {
        let short_id = truncate_id(&node.id, 8);
        if node.is_fail {
            errors.push(format!("node {short_id} ({}) is in FAIL state", node.addr));
        } else if node.is_pfail {
            warnings.push(format!(
                "node {short_id} ({}) is in PFAIL state (possible failure)",
                node.addr
            ));
        }

        if node.is_primary {
            primary_count += 1;
        }

        for &slot in &node.slots {
            if let Some(covered) = slot_coverage.get_mut(slot as usize) {
                *covered = true;
            }
        }
    }

    let covered = slot_coverage.iter().filter(|&&c| c).count();
    let uncovered = SLOT_COUNT as usize - covered;

    if uncovered > 0 {
        let ranges = find_uncovered_ranges(&slot_coverage);
        errors.push(format!(
            "{uncovered} slots not covered: {}",
            format_slot_ranges(&ranges)
        ));
    }

    let state = parse_cluster_info_field(&cluster_info, "cluster_state").unwrap_or("unknown");

    println!("{}", "=== cluster check ===".bold());
    println!("connected to: {addr}");
    println!(
        "cluster state: {}",
        if state == "ok" {
            state.green().to_string()
        } else {
            state.red().to_string()
        }
    );
    println!("nodes: {} ({primary_count} primaries)", nodes.len());
    println!(
        "slot coverage: {covered}/{} ({:.1}%)",
        SLOT_COUNT,
        covered as f64 / SLOT_COUNT as f64 * 100.0
    );

    if !warnings.is_empty() {
        println!();
        for w in &warnings {
            println!("{} {w}", "[WARN]".yellow());
        }
    }

    if !errors.is_empty() {
        println!();
        for e in &errors {
            println!("{} {e}", "[ERR]".red());
        }
        return ExitCode::FAILURE;
    }

    if warnings.is_empty() {
        println!("\n{}", "all checks passed".green());
    }

    ExitCode::SUCCESS
}
