//! Multi-node `cluster create` orchestration.

use std::process::ExitCode;
use std::time::Duration;

use colored::Colorize;
use ember_client::{Client, TlsClientConfig};
use ember_protocol::Frame;

use crate::connect;

use super::parse::{
    frame_to_string, is_ok, parse_cluster_info_field, parse_host_port, truncate_id,
};
use super::SLOT_COUNT;

struct NodeConn<'a> {
    addr: &'a str,
    host: &'a str,
    port: u16,
    conn: Client,
    node_id: String,
}

/// Orchestrates creating a new cluster from a list of node addresses.
///
/// Steps:
/// 1. Parse all `host:port` addresses once and connect to every node
/// 2. Verify each node is in cluster mode with no slots assigned and fetch MYID
/// 3. Assign 16384 slots evenly across primary nodes via `ADDSLOTSRANGE`
/// 4. Issue bidirectional `CLUSTER MEET` commands
/// 5. Wait for cluster convergence (checking immediately, sleeping on retry)
/// 6. Assign replicas to primaries when `replicas > 0`
pub(super) async fn run_cluster_create(
    addrs: &[String],
    replicas: usize,
    password: Option<&str>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    let parsed: Vec<(&str, &str, u16)> = match addrs
        .iter()
        .map(|addr| {
            parse_host_port(addr)
                .map(|(host, port)| (addr.as_str(), host, port))
                .map_err(|e| format!("invalid address '{addr}': {e}"))
        })
        .collect()
    {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{}", e.red());
            return ExitCode::FAILURE;
        }
    };

    let primary_count = parsed.len() / (1 + replicas);
    let replica_count = parsed.len() - primary_count;

    println!(">>> creating cluster with {primary_count} primaries and {replica_count} replicas");

    let mut nodes: Vec<NodeConn<'_>> = Vec::with_capacity(parsed.len());
    let result =
        connect_and_setup(&parsed, primary_count, replicas, password, tls, &mut nodes).await;

    for mut node in nodes {
        node.conn.disconnect().await;
    }

    match result {
        Ok(()) => {
            println!("{}", ">>> cluster created successfully".green());
            ExitCode::SUCCESS
        }
        Err(code) => code,
    }
}

async fn connect_and_setup<'a>(
    parsed: &[(&'a str, &'a str, u16)],
    primary_count: usize,
    replicas: usize,
    password: Option<&str>,
    tls: Option<&TlsClientConfig>,
    nodes: &mut Vec<NodeConn<'a>>,
) -> Result<(), ExitCode> {
    for &(addr, host, port) in parsed {
        let mut conn = connect::connect_and_auth(host, port, password, tls).await?;

        // Verify node is in cluster mode and has no slots assigned.
        match conn.send(&["CLUSTER", "INFO"]).await {
            Ok(Frame::Error(e)) => {
                eprintln!("{}", format!("CLUSTER INFO failed on {addr}: {e}").red());
                conn.disconnect().await;
                return Err(ExitCode::FAILURE);
            }
            Ok(frame) => {
                let info = frame_to_string(&frame);
                if !info.contains("cluster_state:") {
                    eprintln!(
                        "{}",
                        format!("{addr} does not appear to be in cluster mode").red()
                    );
                    conn.disconnect().await;
                    return Err(ExitCode::FAILURE);
                }
                if let Some(assigned) = parse_cluster_info_field(&info, "cluster_slots_assigned") {
                    if assigned != "0" {
                        eprintln!(
                            "{}",
                            format!(
                                "{addr} already has {assigned} slots assigned — node must be empty"
                            )
                            .red()
                        );
                        conn.disconnect().await;
                        return Err(ExitCode::FAILURE);
                    }
                }
            }
            Err(e) => {
                eprintln!("{}", format!("CLUSTER INFO failed on {addr}: {e}").red());
                conn.disconnect().await;
                return Err(ExitCode::FAILURE);
            }
        }

        let node_id = match conn.send(&["CLUSTER", "MYID"]).await {
            Ok(Frame::Bulk(b)) => String::from_utf8_lossy(&b).into_owned(),
            Ok(Frame::Simple(s)) => s,
            Ok(frame) => {
                eprintln!(
                    "{}",
                    format!("CLUSTER MYID failed on {addr}: {}", frame_to_string(&frame)).red()
                );
                conn.disconnect().await;
                return Err(ExitCode::FAILURE);
            }
            Err(e) => {
                eprintln!("{}", format!("CLUSTER MYID failed on {addr}: {e}").red());
                conn.disconnect().await;
                return Err(ExitCode::FAILURE);
            }
        };

        println!("  {addr} {}", node_id.dimmed());
        nodes.push(NodeConn {
            addr,
            host,
            port,
            conn,
            node_id,
        });
    }

    assign_slots(&mut nodes[..primary_count]).await?;
    meet_nodes(nodes).await?;
    wait_for_convergence(nodes).await;

    if replicas > 0 && nodes.len() > primary_count {
        assign_replicas(nodes, primary_count).await?;
    }

    Ok(())
}

async fn assign_slots(primaries: &mut [NodeConn<'_>]) -> Result<(), ExitCode> {
    let primary_count = primaries.len();
    let slots_per_primary = SLOT_COUNT / primary_count as u16;
    let remainder = SLOT_COUNT % primary_count as u16;

    println!(">>> assigning {SLOT_COUNT} slots across {primary_count} primaries");

    let mut cursor: u16 = 0;
    for (i, node) in primaries.iter_mut().enumerate() {
        let count = slots_per_primary + u16::from((i as u16) < remainder);
        let start = cursor;
        let end = cursor + count - 1;
        cursor += count;

        let start_s = start.to_string();
        let end_s = end.to_string();
        match node
            .conn
            .send(&["CLUSTER", "ADDSLOTSRANGE", &start_s, &end_s])
            .await
        {
            Ok(frame) if is_ok(&frame) => {
                println!("  {}: slots {start}-{end} ({count} slots)", node.addr);
            }
            Ok(frame) => {
                eprintln!(
                    "{}",
                    format!(
                        "ADDSLOTSRANGE failed on {}: {}",
                        node.addr,
                        frame_to_string(&frame)
                    )
                    .red()
                );
                return Err(ExitCode::FAILURE);
            }
            Err(e) => {
                eprintln!(
                    "{}",
                    format!("ADDSLOTSRANGE failed on {}: {e}", node.addr).red()
                );
                return Err(ExitCode::FAILURE);
            }
        }
    }
    Ok(())
}

async fn meet_nodes(nodes: &mut [NodeConn<'_>]) -> Result<(), ExitCode> {
    println!(">>> sending CLUSTER MEET commands");

    let Some((first, rest)) = nodes.split_first_mut() else {
        return Ok(());
    };

    for peer in rest.iter() {
        let port_s = peer.port.to_string();
        match first
            .conn
            .send(&["CLUSTER", "MEET", peer.host, &port_s])
            .await
        {
            Ok(frame) if is_ok(&frame) => {
                println!("  {} -> {}", first.addr, peer.addr);
            }
            Ok(frame) => {
                eprintln!(
                    "{}",
                    format!(
                        "CLUSTER MEET failed for {}: {}",
                        peer.addr,
                        frame_to_string(&frame)
                    )
                    .red()
                );
                return Err(ExitCode::FAILURE);
            }
            Err(e) => {
                eprintln!(
                    "{}",
                    format!("CLUSTER MEET failed for {}: {e}", peer.addr).red()
                );
                return Err(ExitCode::FAILURE);
            }
        }
    }

    // Meet back from each peer to the first node to speed gossip convergence.
    let first_port_s = first.port.to_string();
    for peer in rest.iter_mut() {
        let _ = peer
            .conn
            .send(&["CLUSTER", "MEET", first.host, &first_port_s])
            .await;
    }

    Ok(())
}

async fn wait_for_convergence(nodes: &mut [NodeConn<'_>]) {
    const MAX_ATTEMPTS: usize = 30;
    let expected_nodes = nodes.len();
    println!(">>> waiting for cluster convergence ({expected_nodes} nodes)");

    for attempt in 0..MAX_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        let mut converged = true;
        for node in nodes.iter_mut() {
            match node.conn.send(&["CLUSTER", "INFO"]).await {
                Ok(frame) => {
                    let info = frame_to_string(&frame);
                    let known = parse_cluster_info_field(&info, "cluster_known_nodes")
                        .and_then(|s| s.parse::<usize>().ok())
                        .unwrap_or(0);
                    if known < expected_nodes {
                        converged = false;
                        if attempt % 5 == 4 {
                            println!(
                                "  {} sees {known}/{expected_nodes} nodes...",
                                node.addr.dimmed()
                            );
                        }
                        break;
                    }
                }
                Err(_) => {
                    converged = false;
                    break;
                }
            }
        }

        if converged {
            println!("  {} all {expected_nodes} nodes converged", "✓".green());
            return;
        }
    }

    eprintln!(
        "{}",
        "warning: convergence timed out after 30s — some nodes may not see all peers yet".yellow()
    );
}

async fn assign_replicas(nodes: &mut [NodeConn<'_>], primary_count: usize) -> Result<(), ExitCode> {
    println!(">>> assigning replicas");

    let (primaries, replicas) = nodes.split_at_mut(primary_count);
    for (i, replica) in replicas.iter_mut().enumerate() {
        let primary = &primaries[i % primary_count];

        match replica
            .conn
            .send(&["CLUSTER", "REPLICATE", &primary.node_id])
            .await
        {
            Ok(frame) if is_ok(&frame) => {
                println!(
                    "  {} -> replica of {} ({})",
                    replica.addr,
                    primary.addr,
                    truncate_id(&primary.node_id, 8)
                );
            }
            Ok(frame) => {
                eprintln!(
                    "{}",
                    format!(
                        "CLUSTER REPLICATE failed on {}: {}",
                        replica.addr,
                        frame_to_string(&frame)
                    )
                    .red()
                );
                return Err(ExitCode::FAILURE);
            }
            Err(e) => {
                eprintln!(
                    "{}",
                    format!("CLUSTER REPLICATE failed on {}: {e}", replica.addr).red()
                );
                return Err(ExitCode::FAILURE);
            }
        }
    }
    Ok(())
}
