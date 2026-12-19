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

    if !source.is_healthy_primary() {
        eprintln!(
            "{}",
            format!(
                "source node '{}' is not a healthy primary",
                truncate_id(&source.id, 8)
            )
            .red()
        );
        return ExitCode::FAILURE;
    }

    if !target.is_healthy_primary() {
        eprintln!(
            "{}",
            format!(
                "target node '{}' is not a healthy primary",
                truncate_id(&target.id, 8)
            )
            .red()
        );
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
    for node in other_healthy_primaries(all_nodes, &source.id, &target.id) {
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

        // 4. Commit ownership on target first; abort immediately if target
        //    rejects SETSLOT NODE so source and peers never point at target
        //    while target still points at source (preventing MOVED ping-pong).
        if !broadcast_setslot_node(
            slot,
            &slot_s,
            &target.id,
            (target.addr.as_str(), &mut target_conn),
            (source.addr.as_str(), &mut source_conn),
            &mut other_primaries,
        )
        .await
        {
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

/// Returns all healthy primary nodes other than `source_id` and `target_id`.
fn other_healthy_primaries<'a>(
    all_nodes: &'a [NodeInfo],
    source_id: &str,
    target_id: &str,
) -> Vec<&'a NodeInfo> {
    all_nodes
        .iter()
        .filter(|n| n.is_healthy_primary() && n.id != source_id && n.id != target_id)
        .collect()
}

/// Broadcasts `CLUSTER SETSLOT <slot> NODE <target_id>` to `target` first,
/// then to `source` and all `other_primaries`.
///
/// If `target` returns an error or disconnects, aborts immediately without
/// notifying `source` or other primaries so the cluster never enters a
/// permanent `MOVED` ping-pong loop between `source` and `target`.
async fn broadcast_setslot_node(
    slot: u16,
    slot_s: &str,
    target_id: &str,
    (target_addr, target_conn): (&str, &mut Client),
    (source_addr, source_conn): (&str, &mut Client),
    other_primaries: &mut [(&str, Client)],
) -> bool {
    let r = target_conn
        .send(&["CLUSTER", "SETSLOT", slot_s, "NODE", target_id])
        .await;
    if !matches!(&r, Ok(f) if is_ok(f)) {
        eprintln!(
            "{}",
            format!(
                "SETSLOT NODE failed for slot {slot} on target {target_addr}: {}",
                result_msg(&r)
            )
            .red()
        );
        return false;
    }

    let mut assigned = true;
    for (addr, conn) in std::iter::once((source_addr, source_conn))
        .chain(other_primaries.iter_mut().map(|(a, c)| (*a, c)))
    {
        let r = conn
            .send(&["CLUSTER", "SETSLOT", slot_s, "NODE", target_id])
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
    assigned
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use ember_client::Client;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{broadcast_setslot_node, other_healthy_primaries};
    use crate::cluster::parse::parse_nodes_output;

    #[test]
    fn other_healthy_primaries_excludes_unhealthy_and_endpoints() {
        let output = "\
src111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-5460\n\
dst222 127.0.0.1:7002@17002 master - 0 0 2 connected 5461-10922\n\
ok3333 127.0.0.1:7003@17003 master - 0 0 3 connected 10923-16383\n\
fail44 127.0.0.1:7004@17004 master,fail - 0 0 4 disconnected\n\
pfail5 127.0.0.1:7005@17005 master,fail? - 0 0 5 disconnected\n\
hs6666 127.0.0.1:7006@17006 master,handshake - 0 0 6 disconnected\n\
rep777 127.0.0.1:7007@17007 slave ok3333 0 0 3 connected\n";

        let nodes = parse_nodes_output(output);
        let others = other_healthy_primaries(&nodes, "src111", "dst222");
        let ids: Vec<&str> = others.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids, vec!["ok3333"]);
    }

    async fn spawn_mock_node(
        label: &'static str,
        reply: Option<&'static [u8]>,
        log: Arc<Mutex<Vec<(&'static str, String)>>>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 512];
            if let Ok(n) = sock.read(&mut buf).await {
                if n > 0 {
                    let cmd = String::from_utf8_lossy(&buf[..n]).into_owned();
                    if !cmd.contains("QUIT") {
                        log.lock().unwrap().push((label, cmd));
                    }
                    if let Some(bytes) = reply {
                        let _ = sock.write_all(bytes).await;
                    }
                }
            }
        });
        (port, handle)
    }

    #[tokio::test]
    async fn broadcast_setslot_node_aborts_on_target_error_without_notifying_source_or_peers() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let (target_port, target_task) = spawn_mock_node(
            "target",
            Some(b"-ERR slot is not importing\r\n"),
            Arc::clone(&log),
        )
        .await;
        let (source_port, source_task) =
            spawn_mock_node("source", Some(b"+OK\r\n"), Arc::clone(&log)).await;
        let (peer_port, peer_task) =
            spawn_mock_node("peer", Some(b"+OK\r\n"), Arc::clone(&log)).await;

        let mut target_conn = Client::connect("127.0.0.1", target_port).await.unwrap();
        let mut source_conn = Client::connect("127.0.0.1", source_port).await.unwrap();
        let peer_conn = Client::connect("127.0.0.1", peer_port).await.unwrap();
        let mut others = vec![("127.0.0.1:peer", peer_conn)];

        let ok = broadcast_setslot_node(
            42,
            "42",
            "target-id",
            ("127.0.0.1:target", &mut target_conn),
            ("127.0.0.1:source", &mut source_conn),
            &mut others,
        )
        .await;
        assert!(!ok);

        target_conn.disconnect().await;
        source_conn.disconnect().await;
        others[0].1.disconnect().await;
        target_task.await.unwrap();
        source_task.await.unwrap();
        peer_task.await.unwrap();

        let recorded = log.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, "target");
        assert!(recorded[0].1.contains("SETSLOT"));
        assert!(recorded[0].1.contains("target-id"));
    }

    #[tokio::test]
    async fn broadcast_setslot_node_aborts_on_target_disconnect() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let (target_port, target_task) = spawn_mock_node("target", None, Arc::clone(&log)).await;
        let (source_port, source_task) =
            spawn_mock_node("source", Some(b"+OK\r\n"), Arc::clone(&log)).await;

        let mut target_conn = Client::connect("127.0.0.1", target_port).await.unwrap();
        let mut source_conn = Client::connect("127.0.0.1", source_port).await.unwrap();
        let mut others = Vec::new();

        let ok = broadcast_setslot_node(
            7,
            "7",
            "target-id",
            ("127.0.0.1:target", &mut target_conn),
            ("127.0.0.1:source", &mut source_conn),
            &mut others,
        )
        .await;
        assert!(!ok);

        target_conn.disconnect().await;
        source_conn.disconnect().await;
        target_task.await.unwrap();
        source_task.await.unwrap();

        let recorded = log.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, "target");
    }

    #[tokio::test]
    async fn broadcast_setslot_node_notifies_target_then_source_then_peers() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let (target_port, target_task) =
            spawn_mock_node("target", Some(b"+OK\r\n"), Arc::clone(&log)).await;
        let (source_port, source_task) =
            spawn_mock_node("source", Some(b"+OK\r\n"), Arc::clone(&log)).await;
        let (peer_port, peer_task) =
            spawn_mock_node("peer", Some(b"+OK\r\n"), Arc::clone(&log)).await;

        let mut target_conn = Client::connect("127.0.0.1", target_port).await.unwrap();
        let mut source_conn = Client::connect("127.0.0.1", source_port).await.unwrap();
        let peer_conn = Client::connect("127.0.0.1", peer_port).await.unwrap();
        let mut others = vec![("127.0.0.1:peer", peer_conn)];

        let ok = broadcast_setslot_node(
            42,
            "42",
            "target-id",
            ("127.0.0.1:target", &mut target_conn),
            ("127.0.0.1:source", &mut source_conn),
            &mut others,
        )
        .await;
        assert!(ok);

        target_conn.disconnect().await;
        source_conn.disconnect().await;
        others[0].1.disconnect().await;
        target_task.await.unwrap();
        source_task.await.unwrap();
        peer_task.await.unwrap();

        let labels: Vec<&'static str> = log.lock().unwrap().iter().map(|(l, _)| *l).collect();
        assert_eq!(labels, vec!["target", "source", "peer"]);
    }
}
