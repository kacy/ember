//! Slot migration (`cluster reshard`) and shared slot-migration helper.

use std::process::ExitCode;

use colored::Colorize;
use ember_client::{Client, TlsClientConfig};
use ember_protocol::Frame;

use crate::connect;

use super::parse::{
    find_node, frame_to_string, frame_to_string_list, is_ok, parse_host_port, parse_nodes_output,
    result_msg, truncate_id, NodeInfo,
};

/// Moves `slot_count` slots from `from_id` to `to_id`.
///
/// Queries `CLUSTER NODES` from `addr`, picks the first `slot_count` slots
/// owned by the source node, and delegates to [`migrate_slots`].
pub(super) async fn run_cluster_reshard(
    addr: &str,
    slot_count: u16,
    from_id: &str,
    to_id: &str,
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

    let mut seed = match connect::connect_and_auth(host, port, password, tls).await {
        Ok(c) => c,
        Err(code) => return code,
    };

    let nodes_output = match seed.send(&["CLUSTER", "NODES"]).await {
        Ok(Frame::Error(e)) => {
            eprintln!("{}", format!("CLUSTER NODES failed: {e}").red());
            seed.disconnect().await;
            return ExitCode::FAILURE;
        }
        Ok(frame) => frame_to_string(&frame),
        Err(e) => {
            eprintln!("{}", format!("CLUSTER NODES failed: {e}").red());
            seed.disconnect().await;
            return ExitCode::FAILURE;
        }
    };
    seed.disconnect().await;

    let all_nodes = parse_nodes_output(&nodes_output);

    let source = match find_node(&all_nodes, from_id) {
        Ok(n) => n,
        Err(e) => {
            eprintln!("{}", format!("source node: {e}").red());
            return ExitCode::FAILURE;
        }
    };

    let target = match find_node(&all_nodes, to_id) {
        Ok(n) => n,
        Err(e) => {
            eprintln!("{}", format!("target node: {e}").red());
            return ExitCode::FAILURE;
        }
    };

    if source.id == target.id {
        eprintln!("{}", "--from and --to resolved to the same node".red());
        return ExitCode::FAILURE;
    }

    if source.slots.is_empty() {
        eprintln!("{}", "source node has no slots to move".red());
        return ExitCode::FAILURE;
    }

    let slots_to_move: Vec<u16> = source
        .slots
        .iter()
        .copied()
        .take(slot_count as usize)
        .collect();
    if slots_to_move.len() < slot_count as usize {
        eprintln!(
            "{}",
            format!(
                "source only has {} slots, requested {slot_count}",
                slots_to_move.len()
            )
            .yellow()
        );
    }

    migrate_slots(&all_nodes, source, target, &slots_to_move, password, tls).await
}

/// Migrates the exact `slots_to_move` from `source` to `target`.
///
/// For each slot:
/// 1. `SETSLOT <slot> IMPORTING <source>` on target
/// 2. `SETSLOT <slot> MIGRATING <target>` on source
/// 3. Loop `GETKEYSINSLOT` + `MIGRATE` until empty
/// 4. Propagate `SETSLOT <slot> NODE <target>` to target, source, and all
///    other known healthy primary nodes
pub(super) async fn migrate_slots(
    all_nodes: &[NodeInfo],
    source: &NodeInfo,
    target: &NodeInfo,
    slots_to_move: &[u16],
    password: Option<&str>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    println!(
        ">>> resharding {} slots from {} to {}",
        slots_to_move.len(),
        truncate_id(&source.id, 8),
        truncate_id(&target.id, 8)
    );

    let (source_host, source_port) = match parse_host_port(&source.addr) {
        Ok(hp) => hp,
        Err(e) => {
            eprintln!(
                "{}",
                format!("invalid source address '{}': {e}", source.addr).red()
            );
            return ExitCode::FAILURE;
        }
    };
    let (target_host, target_port) = match parse_host_port(&target.addr) {
        Ok(hp) => hp,
        Err(e) => {
            eprintln!(
                "{}",
                format!("invalid target address '{}': {e}", target.addr).red()
            );
            return ExitCode::FAILURE;
        }
    };

    let mut source_conn =
        match connect::connect_and_auth(source_host, source_port, password, tls).await {
            Ok(c) => c,
            Err(code) => return code,
        };
    let mut target_conn =
        match connect::connect_and_auth(target_host, target_port, password, tls).await {
            Ok(c) => c,
            Err(code) => {
                source_conn.disconnect().await;
                return code;
            }
        };

    // Connect to all remaining healthy primary nodes so SETSLOT NODE updates
    // propagate across the whole cluster immediately.
    let mut other_primaries: Vec<(&str, Client)> = Vec::new();
    for node in all_nodes
        .iter()
        .filter(|n| n.is_primary && !n.is_fail && n.id != source.id && n.id != target.id)
    {
        let (h, p) = match parse_host_port(&node.addr) {
            Ok(hp) => hp,
            Err(e) => {
                eprintln!(
                    "{}",
                    format!("invalid primary address '{}': {e}", node.addr).red()
                );
                disconnect_clients(&mut source_conn, &mut target_conn, &mut other_primaries).await;
                return ExitCode::FAILURE;
            }
        };
        match connect::connect_and_auth(h, p, password, tls).await {
            Ok(c) => other_primaries.push((node.addr.as_str(), c)),
            Err(code) => {
                disconnect_clients(&mut source_conn, &mut target_conn, &mut other_primaries).await;
                return code;
            }
        }
    }

    let target_port_s = target_port.to_string();
    let mut moved = 0usize;

    for &slot in slots_to_move {
        let slot_s = slot.to_string();

        // 1. SETSLOT IMPORTING on target.
        let r = target_conn
            .send(&["CLUSTER", "SETSLOT", &slot_s, "IMPORTING", &source.id])
            .await;
        if !matches!(&r, Ok(f) if is_ok(f)) {
            eprintln!(
                "{}",
                format!(
                    "SETSLOT IMPORTING failed for slot {slot}: {}",
                    result_msg(&r)
                )
                .red()
            );
            break;
        }

        // 2. SETSLOT MIGRATING on source.
        let r = source_conn
            .send(&["CLUSTER", "SETSLOT", &slot_s, "MIGRATING", &target.id])
            .await;
        if !matches!(&r, Ok(f) if is_ok(f)) {
            eprintln!(
                "{}",
                format!(
                    "SETSLOT MIGRATING failed for slot {slot}: {}",
                    result_msg(&r)
                )
                .red()
            );
            // No key has moved yet, so revert the target's importing state.
            let _ = target_conn
                .send(&["CLUSTER", "SETSLOT", &slot_s, "STABLE"])
                .await;
            break;
        }

        // 3. Migrate keys. A key that fails to move stays in the slot, so stop
        //    rather than looping forever and leave the slot owned by source.
        if !migrate_slot_keys(
            &mut source_conn,
            slot,
            &slot_s,
            target_host,
            &target_port_s,
            password,
        )
        .await
        {
            eprintln!(
                "{}",
                format!("slot {slot} is still migrating; fix the error and run reshard again")
                    .red()
            );
            break;
        }

        // 4. Propagate SETSLOT NODE to target, source, and all other primaries.
        let mut assigned = true;
        let targets = [
            (target.addr.as_str(), &mut target_conn),
            (source.addr.as_str(), &mut source_conn),
        ];
        for (addr, conn) in targets
            .into_iter()
            .chain(other_primaries.iter_mut().map(|(a, c)| (*a, c)))
        {
            let r = conn
                .send(&["CLUSTER", "SETSLOT", &slot_s, "NODE", &target.id])
                .await;
            if !matches!(&r, Ok(f) if is_ok(f)) {
                eprintln!(
                    "{}",
                    format!(
                        "SETSLOT NODE failed for slot {slot} on {addr}: {}",
                        result_msg(&r)
                    )
                    .red()
                );
                assigned = false;
            }
        }
        if !assigned {
            break;
        }

        moved += 1;
        if moved.is_multiple_of(100) || moved == slots_to_move.len() {
            println!("  moved {moved}/{} slots", slots_to_move.len());
        }
    }

    disconnect_clients(&mut source_conn, &mut target_conn, &mut other_primaries).await;

    if moved == slots_to_move.len() {
        println!(
            "{}",
            format!(">>> reshard complete: {moved} slots moved").green()
        );
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "{}",
            format!(
                "reshard incomplete: {moved}/{} slots moved",
                slots_to_move.len()
            )
            .yellow()
        );
        ExitCode::FAILURE
    }
}

/// Moves all keys in `slot` from `source_conn` to `target_host:target_port_s`.
/// Returns `true` if the slot was completely drained, `false` on error.
async fn migrate_slot_keys(
    source_conn: &mut Client,
    slot: u16,
    slot_s: &str,
    target_host: &str,
    target_port_s: &str,
    password: Option<&str>,
) -> bool {
    loop {
        let keys_frame = match source_conn
            .send(&["CLUSTER", "GETKEYSINSLOT", slot_s, "100"])
            .await
        {
            Ok(f) => f,
            Err(e) => {
                eprintln!(
                    "{}",
                    format!("GETKEYSINSLOT failed for slot {slot}: {e}").red()
                );
                return false;
            }
        };

        let keys = match frame_to_string_list(&keys_frame) {
            Ok(keys) => keys,
            Err(e) => {
                eprintln!(
                    "{}",
                    format!("GETKEYSINSLOT failed for slot {slot}: {e}").red()
                );
                return false;
            }
        };
        if keys.is_empty() {
            return true;
        }

        for key in &keys {
            let mut args = vec![
                "MIGRATE",
                target_host,
                target_port_s,
                key,
                "0",
                "5000",
                "REPLACE",
            ];
            if let Some(pw) = password {
                args.extend(["AUTH", pw]);
            }
            let r = source_conn.send(&args).await;
            // NOKEY means the key expired or was deleted after GETKEYSINSLOT.
            let ok = matches!(&r, Ok(Frame::Simple(s)) if s == "OK" || s == "NOKEY");
            if !ok {
                eprintln!(
                    "{}",
                    format!(
                        "MIGRATE failed for key '{key}' in slot {slot}: {}",
                        result_msg(&r)
                    )
                    .red()
                );
                return false;
            }
        }
    }
}

async fn disconnect_clients(
    source: &mut Client,
    target: &mut Client,
    others: &mut [(&str, Client)],
) {
    source.disconnect().await;
    target.disconnect().await;
    for (_, conn) in others {
        conn.disconnect().await;
    }
}
