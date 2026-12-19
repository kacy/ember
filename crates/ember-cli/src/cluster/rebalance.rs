//! `cluster rebalance` slot redistribution across all primary nodes.

use std::collections::BTreeMap;
use std::process::ExitCode;

use colored::Colorize;
use ember_client::TlsClientConfig;
use ember_protocol::Frame;

use crate::connect;

use super::parse::{
    find_node, frame_to_string, parse_host_port, parse_nodes_output, truncate_id, NodeInfo,
};
use super::reshard::migrate_slots;
use super::SLOT_COUNT;

/// Rebalances hash slots evenly across all primary nodes.
///
/// Computes the ideal distribution (`16384 / primaries`), builds a migration
/// plan with exact slot IDs from over-provisioned to under-provisioned
/// primaries, and executes each `(from, to)` batch via [`migrate_slots`].
pub(super) async fn run_cluster_rebalance(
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

    let all_nodes = parse_nodes_output(&nodes_output);
    let primaries = healthy_primaries(&all_nodes);

    if primaries.is_empty() {
        eprintln!("{}", "no healthy primary nodes found".red());
        return ExitCode::FAILURE;
    }

    let ideal = SLOT_COUNT as usize / primaries.len();
    let remainder = SLOT_COUNT as usize % primaries.len();

    println!("{}", "=== current distribution ===".bold());
    for p in &primaries {
        let id_short = truncate_id(&p.id, 8);
        let count = p.slots.len();
        let diff = count as i64 - ideal as i64;
        let diff_str = if diff > 0 {
            format!("+{diff}").yellow().to_string()
        } else if diff < 0 {
            format!("{diff}").yellow().to_string()
        } else {
            "=".dimmed().to_string()
        };
        println!("  {id_short} ({}) : {count} slots ({diff_str})", p.addr);
    }
    println!("  ideal: {ideal} slots per primary (+{remainder} remainder)");

    let grouped = plan_rebalance(&primaries);
    let total_migrations: usize = grouped.values().map(Vec::len).sum();

    if total_migrations == 0 {
        println!("\n{}", "cluster is already balanced".green());
        return ExitCode::SUCCESS;
    }

    println!("\n>>> rebalancing: {total_migrations} slot migrations planned");

    for ((from_id, to_id), slots) in &grouped {
        let from_short = truncate_id(from_id, 8);
        let to_short = truncate_id(to_id, 8);
        println!("  {from_short} -> {to_short}: {} slots", slots.len());

        let (Ok(source), Ok(target)) =
            (find_node(&all_nodes, from_id), find_node(&all_nodes, to_id))
        else {
            eprintln!(
                "{}",
                "internal error: planned node missing from topology".red()
            );
            return ExitCode::FAILURE;
        };

        let result = migrate_slots(&all_nodes, source, target, slots, password, tls).await;
        if result != ExitCode::SUCCESS {
            return result;
        }
    }

    println!("\n{}", "=== rebalance complete ===".green());
    ExitCode::SUCCESS
}

/// Filters parsed cluster nodes down to healthy primaries eligible for
/// rebalancing (excluding `fail`, `pfail`/`fail?`, `handshake`, and replicas).
fn healthy_primaries(nodes: &[NodeInfo]) -> Vec<&NodeInfo> {
    nodes.iter().filter(|n| n.is_healthy_primary()).collect()
}

/// Computes exact slot migrations grouped by `(from_node_id, to_node_id)`.
fn plan_rebalance(primaries: &[&NodeInfo]) -> BTreeMap<(String, String), Vec<u16>> {
    let mut grouped: BTreeMap<(String, String), Vec<u16>> = BTreeMap::new();
    if primaries.is_empty() {
        return grouped;
    }

    let ideal = SLOT_COUNT as usize / primaries.len();
    let remainder = SLOT_COUNT as usize % primaries.len();

    let mut donors: Vec<(&str, &[u16])> = Vec::new();
    let mut receivers: Vec<(&str, usize)> = Vec::new();

    for (i, p) in primaries.iter().enumerate() {
        let target_count = ideal + usize::from(i < remainder);
        if p.slots.len() > target_count {
            donors.push((p.id.as_str(), &p.slots[target_count..]));
        } else if p.slots.len() < target_count {
            receivers.push((p.id.as_str(), target_count - p.slots.len()));
        }
    }

    let mut donor_idx = 0;
    let mut slot_idx = 0;

    for (receiver_id, deficit) in receivers {
        for _ in 0..deficit {
            while donor_idx < donors.len() && slot_idx >= donors[donor_idx].1.len() {
                donor_idx += 1;
                slot_idx = 0;
            }
            if donor_idx >= donors.len() {
                break;
            }
            let (donor_id, donor_slots) = donors[donor_idx];
            grouped
                .entry((donor_id.to_string(), receiver_id.to_string()))
                .or_default()
                .push(donor_slots[slot_idx]);
            slot_idx += 1;
        }
    }

    grouped
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{healthy_primaries, plan_rebalance};
    use crate::cluster::parse::{parse_nodes_output, NodeInfo};
    use crate::cluster::SLOT_COUNT;

    fn primary(id: &str, slots: Vec<u16>) -> NodeInfo {
        NodeInfo {
            id: id.into(),
            addr: "127.0.0.1:7000".into(),
            is_primary: true,
            is_fail: false,
            is_pfail: false,
            is_handshake: false,
            slots,
        }
    }

    #[test]
    fn healthy_primaries_excludes_fail_pfail_handshake_and_replicas() {
        let output = "\
aaa111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-16383\n\
bbb222 127.0.0.1:7002@17002 master - 0 0 2 connected\n\
ccc333 127.0.0.1:7003@17003 master,fail - 0 0 3 disconnected\n\
ddd444 127.0.0.1:7004@17004 master,fail? - 0 0 4 disconnected\n\
eee555 127.0.0.1:7005@17005 master,handshake - 0 0 5 disconnected\n\
fff666 127.0.0.1:7006@17006 slave aaa111 0 0 1 connected\n";

        let all_nodes = parse_nodes_output(output);
        let primaries = healthy_primaries(&all_nodes);
        let ids: Vec<&str> = primaries.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, vec!["aaa111", "bbb222"]);

        let plan = plan_rebalance(&primaries);
        assert_eq!(plan.len(), 1);
        assert!(plan.contains_key(&("aaa111".into(), "bbb222".into())));
        assert_eq!(plan[&("aaa111".into(), "bbb222".into())].len(), 8192);
    }

    #[test]
    fn already_balanced_cluster_plans_no_moves() {
        // 16384 = 5462 + 5461 + 5461
        let a = primary("a", (0..5462).collect());
        let b = primary("b", (5462..10923).collect());
        let c = primary("c", (10923..SLOT_COUNT).collect());

        assert!(plan_rebalance(&[&a, &b, &c]).is_empty());
    }

    #[test]
    fn unbalanced_cluster_plans_exact_disjoint_excess_slots() {
        let a = primary("a", (0..SLOT_COUNT).collect());
        let b = primary("b", vec![]);
        let c = primary("c", vec![]);

        let plan = plan_rebalance(&[&a, &b, &c]);
        let a_to_b = &plan[&("a".into(), "b".into())];
        let a_to_c = &plan[&("a".into(), "c".into())];

        assert_eq!(a_to_b.len(), 5461);
        assert_eq!(a_to_c.len(), 5461);

        // Excess slots must come from tail (5462..16384) and be strictly disjoint.
        let mut moved = HashSet::new();
        for &s in a_to_b.iter().chain(a_to_c.iter()) {
            assert!(s >= 5462, "unexpected non-excess slot {s}");
            assert!(moved.insert(s), "duplicate slot {s} in plan");
        }
        assert_eq!(moved.len(), 10922);
    }
}
