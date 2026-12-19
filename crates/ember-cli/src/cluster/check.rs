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

    let report = evaluate_cluster_health(&cluster_info, &nodes_output);

    println!("{}", "=== cluster check ===".bold());
    println!("connected to: {addr}");
    println!(
        "cluster state: {}",
        if report.state == "ok" {
            report.state.green().to_string()
        } else {
            report.state.red().to_string()
        }
    );
    println!(
        "nodes: {} ({} primaries)",
        report.node_count, report.primary_count
    );
    println!(
        "slot coverage: {}/{} ({:.1}%)",
        report.covered_slots,
        SLOT_COUNT,
        report.covered_slots as f64 / SLOT_COUNT as f64 * 100.0
    );

    if !report.warnings.is_empty() {
        println!();
        for w in &report.warnings {
            println!("{} {w}", "[WARN]".yellow());
        }
    }

    if !report.errors.is_empty() {
        println!();
        for e in &report.errors {
            println!("{} {e}", "[ERR]".red());
        }
        return ExitCode::FAILURE;
    }

    if report.warnings.is_empty() {
        println!("\n{}", "all checks passed".green());
    }

    ExitCode::SUCCESS
}

/// Aggregated results of checking cluster info and node topology.
struct ClusterCheckReport {
    state: String,
    node_count: usize,
    primary_count: usize,
    covered_slots: usize,
    warnings: Vec<String>,
    errors: Vec<String>,
}

/// Evaluates `CLUSTER INFO` and `CLUSTER NODES` outputs for health issues,
/// slot coverage gaps, and non-`ok` cluster state.
fn evaluate_cluster_health(cluster_info: &str, nodes_output: &str) -> ClusterCheckReport {
    let nodes = parse_nodes_output(nodes_output);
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

    let covered_slots = slot_coverage.iter().filter(|&&c| c).count();
    let uncovered = SLOT_COUNT as usize - covered_slots;

    if uncovered > 0 {
        let ranges = find_uncovered_ranges(&slot_coverage);
        errors.push(format!(
            "{uncovered} slots not covered: {}",
            format_slot_ranges(&ranges)
        ));
    }

    let state = parse_cluster_info_field(cluster_info, "cluster_state")
        .unwrap_or("unknown")
        .to_string();

    if state != "ok" {
        errors.push(format!("cluster state is '{state}' (expected 'ok')"));
    }

    ClusterCheckReport {
        state,
        node_count: nodes.len(),
        primary_count,
        covered_slots,
        warnings,
        errors,
    }
}

#[cfg(test)]
mod tests {
    use std::process::ExitCode;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{evaluate_cluster_health, run_cluster_check};

    const HEALTHY_NODES: &str = "\
aaa111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-5460\n\
bbb222 127.0.0.1:7002@17002 master - 0 0 2 connected 5461-10922\n\
ccc333 127.0.0.1:7003@17003 master - 0 0 3 connected 10923-16383\n";

    #[test]
    fn healthy_cluster_has_no_errors_or_warnings() {
        let report = evaluate_cluster_health("cluster_state:ok\r\n", HEALTHY_NODES);
        assert_eq!(report.state, "ok");
        assert_eq!(report.node_count, 3);
        assert_eq!(report.primary_count, 3);
        assert_eq!(report.covered_slots, 16384);
        assert!(report.errors.is_empty());
        assert!(report.warnings.is_empty());
    }

    #[test]
    fn cluster_state_fail_reports_error_even_with_full_slot_coverage() {
        let report = evaluate_cluster_health("cluster_state:fail\r\n", HEALTHY_NODES);
        assert_eq!(report.state, "fail");
        assert_eq!(report.covered_slots, 16384);
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.contains("cluster state is 'fail'")),
            "expected cluster state error, got {:?}",
            report.errors
        );
    }

    #[test]
    fn missing_cluster_state_reports_error() {
        let report = evaluate_cluster_health("cluster_known_nodes:3\r\n", HEALTHY_NODES);
        assert_eq!(report.state, "unknown");
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.contains("cluster state is 'unknown'")),
            "expected unknown cluster state error, got {:?}",
            report.errors
        );
    }

    #[test]
    fn fail_pfail_and_uncovered_slots_are_reported() {
        let nodes = "\
aaa111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-5460\n\
bbb222 127.0.0.1:7002@17002 master,fail - 0 0 2 disconnected 5461-10922\n\
ccc333 127.0.0.1:7003@17003 master,fail? - 0 0 3 disconnected 10923-16380\n";
        let report = evaluate_cluster_health("cluster_state:ok\r\n", nodes);
        assert!(report.errors.iter().any(|e| e.contains("FAIL state")));
        assert!(report
            .errors
            .iter()
            .any(|e| e.contains("3 slots not covered")));
        assert!(report.warnings.iter().any(|w| w.contains("PFAIL state")));
    }

    fn bulk(s: &str) -> Vec<u8> {
        format!("${}\r\n{s}\r\n", s.len()).into_bytes()
    }

    #[tokio::test]
    async fn run_cluster_check_fails_when_cluster_state_is_not_ok() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 512];
            // 1. CLUSTER INFO -> cluster_state:fail
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(&bulk("cluster_state:fail\r\n"))
                .await
                .unwrap();
            // 2. CLUSTER NODES -> all 16384 slots covered, no FAIL flags
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(&bulk(HEALTHY_NODES)).await.unwrap();
        });

        let code = run_cluster_check(&addr, None, None).await;
        server.await.unwrap();
        assert_eq!(code, ExitCode::FAILURE);
    }
}
