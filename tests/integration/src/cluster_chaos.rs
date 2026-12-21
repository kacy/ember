//! Deterministic multi-node cluster chaos integration tests.
//!
//! Exercises failure injection, failover under active writes, forged gossip
//! epochs and minority split-brain resistance, mid-flight slot migration
//! recovery (both abort and completion), and replica disconnect + full resync
//! parity. Every synchronization point polls with generous deadlines rather
//! than relying on fixed sleeps.

use std::collections::HashSet;
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use ember_protocol::slots::key_slot;
use ember_protocol::{parse_frame, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::helpers::{ServerOptions, TestClient, TestServer};

/// Extracts a `key:value` field from `CLUSTER INFO` or `INFO replication` output.
fn parse_info_field<'a>(info: &'a str, key: &str) -> Option<&'a str> {
    info.lines().find_map(|line| {
        let line = line.trim();
        line.strip_prefix(key)?.strip_prefix(':')
    })
}

/// Polls `CLUSTER INFO` and `CLUSTER NODES` on `client` until it reports the
/// expected node count with zero `handshake` placeholders, all 16,384 slots
/// assigned, and `cluster_state:ok`.
async fn wait_cluster_converged(client: &mut TestClient, expected_nodes: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let expected_nodes_str = expected_nodes.to_string();
    loop {
        let info_resp = client.cmd(&["CLUSTER", "INFO"]).await;
        let info_ok = if let Frame::Bulk(ref data) = info_resp {
            let text = String::from_utf8_lossy(data);
            parse_info_field(&text, "cluster_state") == Some("ok")
                && parse_info_field(&text, "cluster_slots_assigned") == Some("16384")
                && parse_info_field(&text, "cluster_known_nodes")
                    == Some(expected_nodes_str.as_str())
        } else {
            false
        };
        if info_ok {
            let nodes_resp = client.cmd(&["CLUSTER", "NODES"]).await;
            if let Frame::Bulk(ref data) = nodes_resp {
                let nodes = String::from_utf8_lossy(data);
                let lines: Vec<&str> = nodes.lines().filter(|l| !l.trim().is_empty()).collect();
                if lines.len() == expected_nodes && lines.iter().all(|l| !l.contains("handshake")) {
                    return;
                }
            }
        }
        assert!(
            Instant::now() <= deadline,
            "cluster did not converge to {expected_nodes} non-handshake nodes within {timeout:?}; \
             last CLUSTER INFO: {info_resp:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Polls `CLUSTER NODES` on `client` until `replica_id` is visible as a
/// non-handshake `slave` replicating `primary_id`, and every ID in
/// `primary_ids` is visible as a non-handshake `master`.
///
/// Automatic failover voters (`failover.rs`) only grant votes to a known
/// replica of the failed primary (`candidate.replicates == Some(failed_primary)`),
/// so every voting primary must observe `RoleChanged` before any primary is killed.
async fn wait_topology_roles_converged(
    client: &mut TestClient,
    label: &str,
    primary_ids: &[&str],
    replica_id: &str,
    replicated_primary_id: &str,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        let resp = client.cmd(&["CLUSTER", "NODES"]).await;
        if let Frame::Bulk(ref data) = resp {
            let text = String::from_utf8_lossy(data);
            let lines: Vec<Vec<&str>> = text
                .lines()
                .map(|l| l.split_whitespace().collect::<Vec<&str>>())
                .filter(|parts| parts.len() >= 4)
                .collect();

            let replica_ok = lines.iter().any(|parts| {
                parts[0] == replica_id
                    && parts[2].split(',').any(|f| f == "slave")
                    && !parts[2].contains("handshake")
                    && parts[3] == replicated_primary_id
            });
            let primaries_ok = primary_ids.iter().all(|pid| {
                lines.iter().any(|parts| {
                    parts[0] == *pid
                        && parts[2].split(',').any(|f| f == "master")
                        && !parts[2].contains("handshake")
                })
            });
            if replica_ok && primaries_ok {
                return;
            }
        }
        assert!(
            Instant::now() <= deadline,
            "{label}: topology roles did not converge (replica={replica_id} -> {replicated_primary_id}) \
             within {timeout:?}; last CLUSTER NODES: {resp:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Polls `CLUSTER REPLICATE <primary_id>` until gossip delivers the primary's
/// identity and the command returns `+OK`.
async fn wait_replicate(replica: &mut TestClient, primary_id: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let resp = replica.cmd(&["CLUSTER", "REPLICATE", primary_id]).await;
        match resp {
            Frame::Simple(ref s) if s == "OK" => return,
            _ if Instant::now() > deadline => {
                panic!("CLUSTER REPLICATE {primary_id} failed within {timeout:?}: {resp:?}");
            }
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

/// Polls `CLUSTER SLOTS` until at least `min_ranges` slot ranges are visible.
async fn wait_slot_ranges(client: &mut TestClient, min_ranges: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if let Frame::Array(ranges) = client.cmd(&["CLUSTER", "SLOTS"]).await {
            if ranges.len() >= min_ranges {
                return;
            }
        }
        assert!(
            Instant::now() <= deadline,
            "CLUSTER SLOTS did not reach {min_ranges} ranges within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Returns `true` if `ROLE` currently reports this server as a `master`.
async fn is_master(client: &mut TestClient) -> bool {
    matches!(
        client.cmd(&["ROLE"]).await,
        Frame::Array(ref parts) if matches!(parts.first(), Some(Frame::Bulk(b)) if b.as_ref() == b"master")
    )
}

/// Returns `true` if `ROLE` currently reports this server as a `slave`.
async fn is_replica_role(client: &mut TestClient) -> bool {
    matches!(
        client.cmd(&["ROLE"]).await,
        Frame::Array(ref parts) if matches!(parts.first(), Some(Frame::Bulk(b)) if b.as_ref() == b"slave")
    )
}

/// Finds `count` distinct keys whose hash slots fall in `min_slot..=max_slot`
/// (spreading across distinct slots where possible).
fn keys_in_slot_range(prefix: &str, min_slot: u16, max_slot: u16, count: usize) -> Vec<String> {
    let mut out = Vec::with_capacity(count);
    let mut seen_slots = HashSet::new();
    for i in 0.. {
        let key = format!("{prefix}:{i}");
        let slot = key_slot(key.as_bytes());
        if (min_slot..=max_slot).contains(&slot) && seen_slots.insert(slot) {
            out.push(key);
            if out.len() == count {
                return out;
            }
        }
    }
    unreachable!()
}

/// Finds `count` distinct hash tags (`{prefixN}`) hashing to distinct slots
/// within `min_slot..=max_slot`.
fn hash_tags_in_slot_range(
    prefix: &str,
    min_slot: u16,
    max_slot: u16,
    count: usize,
) -> Vec<(String, u16)> {
    let mut out = Vec::with_capacity(count);
    let mut seen_slots = HashSet::new();
    for i in 0.. {
        let tag = format!("{{{prefix}{i}}}");
        let slot = key_slot(tag.as_bytes());
        if (min_slot..=max_slot).contains(&slot) && seen_slots.insert(slot) {
            out.push((tag, slot));
            if out.len() == count {
                return out;
            }
        }
    }
    unreachable!()
}

/// Forms a full-mesh 4-node cluster: three primaries owning disjoint slot
/// ranges (`0..=5460`, `5461..=10922`, `10923..=16383`) plus one replica
/// attached to `primary_a`.
async fn start_four_node_ha_cluster(
    auth_pass: Option<&str>,
) -> (TestServer, TestServer, TestServer, TestServer) {
    let make = || {
        TestServer::start_with(ServerOptions {
            cluster_enabled: true,
            cluster_node_timeout_ms: Some(1500),
            cluster_auth_pass: auth_pass.map(str::to_owned),
            ..Default::default()
        })
    };

    let primary_a = make();
    let primary_b = make();
    let primary_c = make();
    let replica_a = make();

    let mut ca = primary_a.connect().await;
    let mut cb = primary_b.connect().await;
    let mut cc = primary_c.connect().await;
    let mut cr = replica_a.connect().await;

    // Stage 1: Pair `primary_a` and `replica_a` first so `replica_a` transitions
    // to `slave <primary_a_id>` while `primary_a` is its sole peer (guaranteeing
    // 100% delivery of `RoleChanged` to `primary_a`).
    ca.ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await;
    ca.ok(&["CLUSTER", "MEET", "127.0.0.1", &replica_a.port.to_string()])
        .await;

    let primary_a_id = ca.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on A");
    let primary_b_id = cb.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on B");
    let primary_c_id = cc.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on C");
    let replica_a_id = cr.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on R");

    wait_replicate(&mut cr, &primary_a_id, Duration::from_secs(30)).await;
    wait_topology_roles_converged(
        &mut ca,
        "primary_a (stage 1)",
        &[primary_a_id.as_str()],
        &replica_a_id,
        &primary_a_id,
        Duration::from_secs(30),
    )
    .await;

    // Stage 2: Bring voting primaries `primary_b` and `primary_c` into the
    // cluster via `primary_a` so `primary_a`'s `Welcome` reply delivers
    // `replica_a`'s `slave <primary_a_id>` role immediately and deterministically.
    cb.ok(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await;
    cc.ok(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await;
    cb.ok(&["CLUSTER", "MEET", "127.0.0.1", &primary_a.port.to_string()])
        .await;
    cc.ok(&["CLUSTER", "MEET", "127.0.0.1", &primary_a.port.to_string()])
        .await;

    // Confirm all 4 nodes converge on the full non-handshake membership, all
    // 16,384 slots, and exact primary/replica roles before any chaos begins.
    wait_cluster_converged(&mut ca, 4, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut cb, 4, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut cc, 4, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut cr, 4, Duration::from_secs(30)).await;

    let primary_ids = [
        primary_a_id.as_str(),
        primary_b_id.as_str(),
        primary_c_id.as_str(),
    ];
    for (label, client) in [
        ("primary_a", &mut ca),
        ("primary_b", &mut cb),
        ("primary_c", &mut cc),
        ("replica_a", &mut cr),
    ] {
        wait_topology_roles_converged(
            client,
            label,
            &primary_ids,
            &replica_a_id,
            &primary_a_id,
            Duration::from_secs(30),
        )
        .await;
    }
    wait_slot_ranges(&mut cr, 3, Duration::from_secs(30)).await;

    (primary_a, primary_b, primary_c, replica_a)
}

/// Sends a single RESP command over a raw `TcpStream` without panicking on
/// disconnect, returning `None` if the connection closes or errors.
async fn try_cmd(stream: &mut TcpStream, buf: &mut BytesMut, args: &[&str]) -> Option<Frame> {
    let frame = Frame::Array(
        args.iter()
            .map(|a| Frame::Bulk(Bytes::copy_from_slice(a.as_bytes())))
            .collect(),
    );
    let mut wire = BytesMut::new();
    frame.serialize(&mut wire);
    stream.write_all(&wire).await.ok()?;

    loop {
        match parse_frame(buf) {
            Ok(Some((reply, consumed))) => {
                let _ = buf.split_to(consumed);
                return Some(reply);
            }
            Ok(None) => {
                let n = stream.read_buf(buf).await.ok()?;
                if n == 0 {
                    return None;
                }
            }
            Err(_) => return None,
        }
    }
}

/// Scenario 1: Primary crash and automatic failover under an active write stream.
///
/// Writes keys across slots on all shards, streams continuous committed writes
/// into `primary_a` while abruptly killing it with SIGKILL, verifies automatic
/// quorum failover promotes `replica_a`, confirms every committed write is
/// preserved, and confirms surviving primaries converge `MOVED` redirects onto
/// the newly promoted primary.
#[tokio::test]
async fn chaos_primary_crash_and_failover_under_active_writes() {
    let (mut primary_a, primary_b, primary_c, replica_a) = start_four_node_ha_cluster(None).await;

    let mut ca = primary_a.connect().await;
    let mut cb = primary_b.connect().await;
    let mut cc = primary_c.connect().await;
    let mut cr = replica_a.connect().await;

    let replica_a_id = cr.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on R");

    // Populate baseline keys across multiple slots on primary_a and anchor keys on B and C.
    let baseline_keys = keys_in_slot_range("failover:base", 0, 5460, 24);
    for (i, key) in baseline_keys.iter().enumerate() {
        ca.ok(&["SET", key, &format!("base-val-{i}")]).await;
    }
    let list_key = &keys_in_slot_range("failover:list", 0, 5460, 1)[0];
    ca.get_int(&["RPUSH", list_key, "x", "y", "z"]).await;
    let hash_key = &keys_in_slot_range("failover:hash", 0, 5460, 1)[0];
    ca.get_int(&["HSET", hash_key, "f1", "v1", "f2", "v2"])
        .await;

    let key_b = &keys_in_slot_range("shardb:anchor", 5461, 10922, 1)[0];
    let key_c = &keys_in_slot_range("shardc:anchor", 10923, 16383, 1)[0];
    cb.ok(&["SET", key_b, "b-intact"]).await;
    cc.ok(&["SET", key_c, "c-intact"]).await;

    // Ensure baseline writes reached replica_a before launching the active writer.
    assert_eq!(ca.get_int(&["WAIT", "1", "10000"]).await, 1);
    drop(ca);

    // Spawn an active writer that continuously writes batches across multiple
    // slots to primary_a, commits each batch via WAIT 1, and keeps writing right
    // through SIGKILL. Each write targets a unique key (spread across 8 slots
    // owned by primary_a via hash tags) so an in-flight write that replicates
    // just before SIGKILL never overwrites an earlier committed key.
    let stream_tags: Vec<String> = hash_tags_in_slot_range("fstr", 0, 5460, 8)
        .into_iter()
        .map(|(tag, _)| tag)
        .collect();
    let committed: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let committed_batches = Arc::new(AtomicUsize::new(0));
    let stop_writer = Arc::new(AtomicBool::new(false));

    let writer_port = primary_a.port;
    let writer_committed = Arc::clone(&committed);
    let writer_batches = Arc::clone(&committed_batches);
    let writer_stop = Arc::clone(&stop_writer);

    let writer_handle = tokio::spawn(async move {
        let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{writer_port}")).await else {
            return;
        };
        let mut buf = BytesMut::with_capacity(4096);
        let mut round = 0usize;

        while !writer_stop.load(Ordering::Acquire) {
            let mut batch = Vec::new();
            let mut write_failed = false;
            for offset in 0..5 {
                let tag = &stream_tags[(round * 5 + offset) % stream_tags.len()];
                let key = format!("{tag}:r{round}:i{offset}");
                let val = format!("round-{round}-item-{offset}");
                match try_cmd(&mut stream, &mut buf, &["SET", &key, &val]).await {
                    Some(Frame::Simple(s)) if s == "OK" => batch.push((key, val)),
                    _ => {
                        write_failed = true;
                        break;
                    }
                }
            }
            if write_failed {
                break;
            }
            match try_cmd(&mut stream, &mut buf, &["WAIT", "1", "5000"]).await {
                Some(Frame::Integer(n)) if n >= 1 => {
                    writer_committed.lock().unwrap().extend(batch);
                    writer_batches.fetch_add(1, Ordering::Release);
                    round += 1;
                }
                _ => break,
            }
        }
    });

    // Wait until at least 3 active batches have been committed on the live stream.
    let wait_stream_deadline = Instant::now() + Duration::from_secs(15);
    while committed_batches.load(Ordering::Acquire) < 3 {
        assert!(
            Instant::now() <= wait_stream_deadline,
            "active writer did not commit 3 batches in time"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Abruptly crash primary_a right in the middle of active writes.
    primary_a.kill();
    stop_writer.store(true, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(10), writer_handle)
        .await
        .expect("writer task did not exit after primary kill")
        .expect("writer task panicked");

    // Wait for automatic quorum failover to promote replica_a to primary.
    let promote_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let master = is_master(&mut cr).await;
        let info = cr.cmd(&["CLUSTER", "INFO"]).await;
        let state_ok = matches!(
            info,
            Frame::Bulk(ref data) if parse_info_field(&String::from_utf8_lossy(data), "cluster_state") == Some("ok")
        );
        if master && state_ok {
            break;
        }
        assert!(
            Instant::now() <= promote_deadline,
            "replica_a did not promote within 60s; last CLUSTER INFO: {info:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Both surviving primaries must converge topology and emit MOVED redirects
    // pointing directly to the promoted replica's port.
    let probe_key = &baseline_keys[0];
    let probe_slot = key_slot(probe_key.as_bytes());
    let expected_moved = format!("MOVED {probe_slot} 127.0.0.1:{}", replica_a.port);

    for (label, peer) in [("primary_b", &mut cb), ("primary_c", &mut cc)] {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let nodes = match peer.cmd(&["CLUSTER", "NODES"]).await {
                Frame::Bulk(data) => String::from_utf8_lossy(&data).into_owned(),
                other => panic!("unexpected CLUSTER NODES from {label}: {other:?}"),
            };
            let sees_master = nodes
                .lines()
                .any(|line| line.starts_with(&replica_a_id) && line.contains("master"));
            let redirect = peer.cmd(&["GET", probe_key]).await;
            let moved_ok = matches!(&redirect, Frame::Error(msg) if msg == &expected_moved);
            if sees_master && moved_ok {
                break;
            }
            assert!(
                Instant::now() <= deadline,
                "{label} did not converge MOVED to promoted replica ({expected_moved}); \
                 last redirect={redirect:?}, CLUSTER NODES:\n{nodes}"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    // Verify every baseline key and every committed stream write survived failover.
    for (i, key) in baseline_keys.iter().enumerate() {
        assert_eq!(
            cr.get_bulk(&["GET", key]).await,
            Some(format!("base-val-{i}")),
            "baseline key {key} lost or corrupted during failover"
        );
    }
    assert_eq!(
        cr.cmd(&["LRANGE", list_key, "0", "-1"]).await,
        Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"x")),
            Frame::Bulk(Bytes::from_static(b"y")),
            Frame::Bulk(Bytes::from_static(b"z")),
        ])
    );
    assert_eq!(
        cr.get_bulk(&["HGET", hash_key, "f2"]).await,
        Some("v2".into())
    );

    // Build final expected value per key for the committed stream (later rounds overwrite earlier ones).
    let mut final_committed = std::collections::HashMap::new();
    for (k, v) in committed.lock().unwrap().iter() {
        final_committed.insert(k.clone(), v.clone());
    }
    assert!(
        final_committed.len() >= 15,
        "expected at least 15 committed streamed writes, got {}",
        final_committed.len()
    );
    for (key, expected_val) in &final_committed {
        assert_eq!(
            cr.get_bulk(&["GET", key]).await.as_deref(),
            Some(expected_val.as_str()),
            "committed streamed key {key} lost after failover"
        );
    }

    // Promoted primary accepts new writes, and unaffected shards remain intact.
    cr.ok(&["SET", &baseline_keys[0], "post-failover-write"])
        .await;
    assert_eq!(
        cr.get_bulk(&["GET", &baseline_keys[0]]).await,
        Some("post-failover-write".into())
    );
    assert_eq!(cb.get_bulk(&["GET", key_b]).await, Some("b-intact".into()));
    assert_eq!(cc.get_bulk(&["GET", key_c]).await, Some("c-intact".into()));
}

/// Encodes a raw `GossipMessage::SlotsAnnounce` packet claiming slots `0..=16383`
/// at `config_epoch` for a rogue UUID.
fn forged_slots_announce_packet(rogue_uuid: [u8; 16], config_epoch: u64) -> Vec<u8> {
    let mut buf = BytesMut::new();
    buf.put_u8(6); // MSG_SLOTS_ANNOUNCE
    buf.put_slice(&rogue_uuid);
    buf.put_u64_le(1); // incarnation
    buf.put_u64_le(config_epoch);
    buf.put_u16_le(1); // 1 slot range
    buf.put_u16_le(0);
    buf.put_u16_le(16383);
    buf.to_vec()
}

/// Encodes a raw `GossipMessage::Election` (`VoteRequest`) packet at `epoch`.
fn forged_vote_request_packet(
    candidate: [u8; 16],
    failed_primary: [u8; 16],
    epoch: u64,
) -> Vec<u8> {
    let mut buf = BytesMut::new();
    buf.put_u8(7); // MSG_ELECTION
    buf.put_slice(&candidate);
    buf.put_u8(7); // ELECTION_VOTE_REQUEST
    buf.put_slice(&candidate);
    buf.put_slice(&failed_primary);
    buf.put_u64_le(epoch);
    buf.put_u64_le(u64::MAX);
    buf.to_vec()
}

/// Encodes an unsolicited `GossipMessage::Welcome` advertising a rogue owner of
/// all slots at `config_epoch`.
fn forged_welcome_packet(rogue_uuid: [u8; 16], config_epoch: u64) -> Vec<u8> {
    let mut buf = BytesMut::new();
    buf.put_u8(5); // MSG_WELCOME
    buf.put_slice(&rogue_uuid);
    buf.put_u16_le(1); // 1 member
    buf.put_slice(&rogue_uuid);
    buf.put_u8(4); // ADDR_IPV4
    buf.put_slice(&[127, 0, 0, 1]);
    buf.put_u16_le(65000);
    buf.put_u64_le(1); // incarnation
    buf.put_u8(1); // PeerRole::Primary
    buf.put_u8(0); // replicates = None
    buf.put_u64_le(config_epoch);
    buf.put_u16_le(1); // 1 slot range
    buf.put_u16_le(0);
    buf.put_u16_le(16383);
    buf.to_vec()
}

/// Scenario 2: Forged epoch / spoofed gossip and minority split-brain resistance.
///
/// 1. Blasts forged `SlotsAnnounce` (epoch `u64::MAX`), unsolicited `Welcome`,
///    and forged `VoteRequest` UDP packets (both unsigned and with bogus HMAC
///    tags) at every node in an authenticated 4-node cluster, verifying that
///    topology, config epoch, and slot ownership remain untouched.
/// 2. Kills two of the three voting primaries (`p1` and `p2`), leaving only
///    minority `(p3, r1)` (1 voter < quorum of 2). Verifies `p3` fences writes
///    with `CLUSTERDOWN` while preserving reads, and verifies `r1` CANNOT win
///    an election or hijack `p1`'s slots without quorum.
#[tokio::test]
async fn chaos_forged_epoch_and_split_brain_resistance() {
    let (mut p1, mut p2, p3, r1) = start_four_node_ha_cluster(Some("chaos-auth-secret")).await;

    let mut c1 = p1.connect().await;
    let mut c2 = p2.connect().await;
    let mut c3 = p3.connect().await;
    let mut cr = r1.connect().await;

    let key_p1 = &keys_in_slot_range("split:p1", 0, 5460, 1)[0];
    let key_p3 = &keys_in_slot_range("split:p3", 10923, 16383, 1)[0];
    c1.ok(&["SET", key_p1, "p1-data"]).await;
    assert_eq!(c1.get_int(&["WAIT", "1", "10000"]).await, 1);
    c3.ok(&["SET", key_p3, "p3-data"]).await;

    let epoch_before: u64 = {
        let info = c1.get_bulk(&["CLUSTER", "INFO"]).await.unwrap();
        parse_info_field(&info, "cluster_current_epoch")
            .unwrap()
            .parse()
            .unwrap()
    };

    // --- Part A: Inject forged higher-epoch gossip packets over UDP ---
    let rogue_id = [0xDE; 16];
    let fake_primary = [0xAD; 16];
    let forged_announce = forged_slots_announce_packet(rogue_id, u64::MAX);
    let mut bad_hmac_announce = Vec::with_capacity(8 + forged_announce.len() + 32);
    bad_hmac_announce.extend_from_slice(&1_700_000_000_000u64.to_le_bytes());
    bad_hmac_announce.extend_from_slice(&forged_announce);
    bad_hmac_announce.extend_from_slice(&[0xBA; 32]); // invalid HMAC tag
    let forged_welcome = forged_welcome_packet(rogue_id, u64::MAX / 2);
    let forged_vote = forged_vote_request_packet(rogue_id, fake_primary, epoch_before + 10_000);

    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind attacker udp socket");
    for port in [p1.port, p2.port, p3.port, r1.port] {
        // TestServer sets --cluster-port-offset 1, so gossip listens on port + 1.
        let gossip_addr = format!("127.0.0.1:{}", port + 1);
        for pkt in [
            &forged_announce,
            &bad_hmac_announce,
            &forged_welcome,
            &forged_vote,
        ] {
            sock.send_to(pkt, &gossip_addr)
                .expect("send forged udp packet");
        }
    }

    // Drive live operations on all nodes and verify forged packets had zero effect.
    c1.ok(&["SET", key_p1, "p1-data-verified"]).await;
    assert_eq!(c1.get_int(&["WAIT", "1", "10000"]).await, 1);
    c3.ok(&["SET", key_p3, "p3-data-verified"]).await;

    for (label, client) in [
        ("p1", &mut c1),
        ("p2", &mut c2),
        ("p3", &mut c3),
        ("r1", &mut cr),
    ] {
        let info = client.get_bulk(&["CLUSTER", "INFO"]).await.unwrap();
        assert_eq!(
            parse_info_field(&info, "cluster_known_nodes"),
            Some("4"),
            "{label}: forged gossip injected an unauthorized node:\n{info}"
        );
        let epoch_now: u64 = parse_info_field(&info, "cluster_current_epoch")
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            epoch_now <= epoch_before + 2,
            "{label}: forged epoch poisoned cluster_current_epoch ({epoch_before} -> {epoch_now})"
        );
        assert_eq!(
            parse_info_field(&info, "cluster_state"),
            Some("ok"),
            "{label}: cluster health degraded by forged gossip:\n{info}"
        );
    }
    assert!(is_replica_role(&mut cr).await, "r1 must remain a replica");

    // --- Part B: Minority partition — no quorum election and primary write fencing ---
    // Kill p1 (r1's primary) AND p2 (1 of 2 other voting primaries).
    // Only p3 (1 voter) and r1 survive out of 3 voting primaries (quorum = 2).
    drop(c1);
    drop(c2);
    p1.kill();
    p2.kill();

    // 1. Minority primary p3 must detect loss of majority and reject writes with CLUSTERDOWN.
    //    Probe with a separate key so `key_p3` is never overwritten during the
    //    pre-detection window, then confirm writes to `key_p3` itself are fenced.
    let probe_p3 = &keys_in_slot_range("split:p3probe", 10923, 16383, 1)[0];
    let fence_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match c3.cmd(&["SET", probe_p3, "probe"]).await {
            Frame::Error(ref msg) if msg.starts_with("CLUSTERDOWN") => break,
            other => {
                assert!(
                    Instant::now() <= fence_deadline,
                    "minority primary p3 still accepted writes after losing majority: {other:?}"
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Once fenced, writes to `key_p3` must fail with CLUSTERDOWN while reads
    // continue serving the intact pre-partition value.
    let fenced_write = c3.cmd(&["SET", key_p3, "split-brain-write"]).await;
    assert!(
        matches!(fenced_write, Frame::Error(ref msg) if msg.starts_with("CLUSTERDOWN")),
        "expected CLUSTERDOWN for write to {key_p3}, got {fenced_write:?}"
    );
    assert_eq!(
        c3.get_bulk(&["GET", key_p3]).await,
        Some("p3-data-verified".into())
    );

    // 2. Replica r1 must detect p1's failure (`cluster_state:fail`).
    let fail_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let info = cr.get_bulk(&["CLUSTER", "INFO"]).await.unwrap();
        if parse_info_field(&info, "cluster_state") == Some("fail") {
            break;
        }
        assert!(
            Instant::now() <= fail_deadline,
            "r1 never detected p1 failure; CLUSTER INFO:\n{info}"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // 3. Even across multiple election delay windows, r1 must NOT promote
    //    without a quorum of 2 primary votes and must keep refusing writes.
    let observe_until = Instant::now() + Duration::from_secs(3);
    while Instant::now() < observe_until {
        assert!(
            is_replica_role(&mut cr).await,
            "r1 promoted itself without quorum!"
        );
        let write_resp = cr.cmd(&["SET", key_p1, "illegal-minority-write"]).await;
        assert!(
            matches!(write_resp, Frame::Error(ref e) if e.starts_with("MOVED") || e.starts_with("READONLY")),
            "minority replica r1 accepted write without quorum: {write_resp:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Replicated read on r1 still serves the committed pre-crash value untouched.
    assert_eq!(
        cr.get_bulk(&["GET", key_p1]).await,
        Some("p1-data-verified".into())
    );
}

/// Scenario 3: Mid-flight slot migration recovery (both completion and abort+resume).
///
/// Exercises:
/// - Partial migration on slot `S1`: verifies `ASK` vs local serving, `ASKING`
///   one-shot behavior, `TRYAGAIN` for multi-key commands spanning migrated and
///   remaining keys, live writes to remaining and new keys, and clean completion
///   via `SETSLOT NODE` with gossip convergence on a third observer node.
/// - Mid-flight abort on slot `S2`: migrates a subset of keys, aborts with
///   `SETSLOT STABLE` on source and target, verifies source resumes direct
///   ownership without `ASK` while target returns `MOVED`, then resumes and
///   completes migration verifying zero lost or duplicated keys across both slots.
#[tokio::test]
async fn chaos_mid_flight_slot_migration_recovery() {
    let make = || {
        TestServer::start_with(ServerOptions {
            cluster_enabled: true,
            cluster_node_timeout_ms: Some(1500),
            ..Default::default()
        })
    };
    let node0 = make();
    let node1 = make();
    let node2 = make();

    let mut source = node0.connect().await;
    let mut target = node1.connect().await;
    let mut observer = node2.connect().await;

    source
        .ok(&["CLUSTER", "MEET", "127.0.0.1", &node1.port.to_string()])
        .await;
    source
        .ok(&["CLUSTER", "MEET", "127.0.0.1", &node2.port.to_string()])
        .await;
    target
        .ok(&["CLUSTER", "MEET", "127.0.0.1", &node2.port.to_string()])
        .await;

    source.ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await;
    target
        .ok(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"])
        .await;
    observer
        .ok(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"])
        .await;

    wait_cluster_converged(&mut source, 3, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut target, 3, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut observer, 3, Duration::from_secs(30)).await;

    let source_id = source.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    let target_id = target.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    let target_port = node1.port.to_string();

    let tags = hash_tags_in_slot_range("mig", 0, 5460, 2);
    let (tag1, slot1) = (&tags[0].0, tags[0].1);
    let (tag2, slot2) = (&tags[1].0, tags[1].1);
    let slot1_str = slot1.to_string();
    let slot2_str = slot2.to_string();

    // --- Part A: Partial migration + ASK/ASKING routing + clean completion on slot1 ---
    let s1_keys: Vec<String> = (0..10).map(|i| format!("{tag1}:k{i}")).collect();
    for (i, key) in s1_keys.iter().enumerate() {
        source.ok(&["SET", key, &format!("val-{i}")]).await;
    }

    target
        .ok(&["CLUSTER", "SETSLOT", &slot1_str, "IMPORTING", &source_id])
        .await;
    source
        .ok(&["CLUSTER", "SETSLOT", &slot1_str, "MIGRATING", &target_id])
        .await;

    // Migrate the first half (k0..k4) to target.
    for key in &s1_keys[..5] {
        source
            .ok(&["MIGRATE", "127.0.0.1", &target_port, key, "0", "5000"])
            .await;
    }

    // Verify migrated keys trigger ASK on source, MOVED without ASKING on target,
    // and succeed with ASKING on target.
    let expected_ask = format!("ASK {slot1_str} 127.0.0.1:{target_port}");
    for (i, key) in s1_keys[..5].iter().enumerate() {
        assert_eq!(
            source.cmd(&["GET", key]).await,
            Frame::Error(expected_ask.clone())
        );
        let without_asking = target.cmd(&["GET", key]).await;
        assert!(
            matches!(&without_asking, Frame::Error(e) if e.starts_with("MOVED")),
            "target served importing key without ASKING: {without_asking:?}"
        );
        target.ok(&["ASKING"]).await;
        assert_eq!(
            target.get_bulk(&["GET", key]).await,
            Some(format!("val-{i}"))
        );
    }

    // Remaining keys (k5..k9) are still served directly on source and can be updated.
    for (offset, key) in s1_keys[5..].iter().enumerate() {
        assert_eq!(
            source.get_bulk(&["GET", key]).await,
            Some(format!("val-{}", offset + 5))
        );
    }
    source.ok(&["SET", &s1_keys[5], "val-5-updated"]).await;

    // Brand-new key in slot1 must be redirected to target via ASK.
    let new_key = format!("{tag1}:created-mid-flight");
    assert_eq!(
        source.cmd(&["SET", &new_key, "fresh"]).await,
        Frame::Error(expected_ask.clone())
    );
    target.ok(&["ASKING"]).await;
    target.ok(&["SET", &new_key, "fresh"]).await;

    // Multi-key command spanning migrated + remaining keys returns TRYAGAIN.
    let cross_state = source.cmd(&["MGET", &s1_keys[0], &s1_keys[5]]).await;
    assert!(
        matches!(&cross_state, Frame::Error(e) if e.starts_with("TRYAGAIN")),
        "expected TRYAGAIN for split MGET, got {cross_state:?}"
    );

    // Zero duplication mid-flight: exact disjoint counts on source and target.
    assert_eq!(
        source
            .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot1_str])
            .await,
        5
    );
    assert_eq!(
        target
            .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot1_str])
            .await,
        6
    );

    // Migrate remaining keys (k5..k9) and finalize slot1 ownership on target.
    for key in &s1_keys[5..] {
        source
            .ok(&["MIGRATE", "127.0.0.1", &target_port, key, "0", "5000"])
            .await;
    }
    source
        .ok(&["CLUSTER", "SETSLOT", &slot1_str, "NODE", &target_id])
        .await;
    target
        .ok(&["CLUSTER", "SETSLOT", &slot1_str, "NODE", &target_id])
        .await;

    // Third node (observer) must learn the new owner via gossip and redirect to target.
    let expected_moved = format!("MOVED {slot1_str} 127.0.0.1:{target_port}");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let resp = observer.cmd(&["GET", &s1_keys[0]]).await;
        if resp == Frame::Error(expected_moved.clone()) {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "observer did not converge slot1 to target; last reply: {resp:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // All 11 keys must exist on target directly (no ASKING) and 0 on source.
    for (i, key) in s1_keys.iter().enumerate() {
        let expected = if i == 5 {
            "val-5-updated".to_owned()
        } else {
            format!("val-{i}")
        };
        assert_eq!(target.get_bulk(&["GET", key]).await, Some(expected));
    }
    assert_eq!(
        target.get_bulk(&["GET", &new_key]).await,
        Some("fresh".into())
    );
    assert_eq!(
        target
            .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot1_str])
            .await,
        11
    );
    assert_eq!(
        source
            .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot1_str])
            .await,
        0
    );

    // --- Part B: Mid-flight abort (SETSLOT STABLE) + clean resume on slot2 ---
    let s2_keys: Vec<String> = (0..6).map(|i| format!("{tag2}:a{i}")).collect();
    for (i, key) in s2_keys.iter().enumerate() {
        source.ok(&["SET", key, &format!("abort-val-{i}")]).await;
    }

    target
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "IMPORTING", &source_id])
        .await;
    source
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "MIGRATING", &target_id])
        .await;

    // Move 2 of 6 keys, then abort mid-flight via STABLE on both nodes.
    for key in &s2_keys[..2] {
        source
            .ok(&["MIGRATE", "127.0.0.1", &target_port, key, "0", "5000"])
            .await;
    }
    assert!(matches!(
        source.cmd(&["GET", &s2_keys[0]]).await,
        Frame::Error(ref e) if e.starts_with("ASK")
    ));

    source
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "STABLE"])
        .await;
    target
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "STABLE"])
        .await;

    // After STABLE, source serves remaining keys and brand-new writes directly
    // (no ASK), while target refuses even with ASKING (MOVED back to source).
    let post_abort_key = format!("{tag2}:after-abort");
    source.ok(&["SET", &post_abort_key, "stable-ok"]).await;
    assert_eq!(
        source.get_bulk(&["GET", &s2_keys[2]]).await,
        Some("abort-val-2".into())
    );
    target.ok(&["ASKING"]).await;
    let rejected_after_stable = target.cmd(&["GET", &s2_keys[0]]).await;
    assert!(
        matches!(&rejected_after_stable, Frame::Error(e) if e.starts_with("MOVED")),
        "target should return MOVED after STABLE cleared IMPORTING, got {rejected_after_stable:?}"
    );

    // Resume migration cleanly: move remaining keys and finalize ownership on target.
    target
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "IMPORTING", &source_id])
        .await;
    source
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "MIGRATING", &target_id])
        .await;
    for key in s2_keys[2..].iter().chain(std::iter::once(&post_abort_key)) {
        source
            .ok(&["MIGRATE", "127.0.0.1", &target_port, key, "0", "5000"])
            .await;
    }
    source
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "NODE", &target_id])
        .await;
    target
        .ok(&["CLUSTER", "SETSLOT", &slot2_str, "NODE", &target_id])
        .await;

    // Zero lost and zero duplicated keys across the abort-and-resume cycle.
    for (i, key) in s2_keys.iter().enumerate() {
        assert_eq!(
            target.get_bulk(&["GET", key]).await,
            Some(format!("abort-val-{i}")),
            "slot2 key {key} lost after abort+resume"
        );
    }
    assert_eq!(
        target.get_bulk(&["GET", &post_abort_key]).await,
        Some("stable-ok".into())
    );
    assert_eq!(
        target
            .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot2_str])
            .await,
        7
    );
    assert_eq!(
        source
            .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot2_str])
            .await,
        0
    );
}

/// Scenario 4: Replica disconnect, offline mutations (deletes + overwrites),
/// and full resync recovery with exact state parity.
///
/// Runs the replica with `appendonly = true` on a persistent directory so that
/// when it restarts, it first recovers stale pre-disconnect keys (including
/// keys that the primary subsequently deleted!) before reconnecting and
/// executing a full resync. Verifies zero ghost deleted keys, exact collection
/// parity, and resumed incremental streaming.
#[tokio::test]
async fn chaos_replica_disconnect_and_full_resync_recovery() {
    let primary = TestServer::start_with(ServerOptions {
        cluster_enabled: true,
        cluster_bootstrap: true,
        cluster_auth_pass: Some("resync-chaos-secret".into()),
        ..Default::default()
    });

    let replica_dir = tempfile::tempdir().expect("create persistent replica dir");
    let start_replica = || {
        TestServer::start_with(ServerOptions {
            cluster_enabled: true,
            appendonly: true,
            appendfsync: Some("always"),
            data_dir_path: Some(replica_dir.path().to_path_buf()),
            cluster_auth_pass: Some("resync-chaos-secret".into()),
            ..Default::default()
        })
    };

    let mut replica = start_replica();
    let mut cp = primary.connect().await;
    let mut cr = replica.connect().await;

    // --- Phase 1: Initial dataset across all core data types ---
    cp.ok(&["SET", "keep:1", "stable-value"]).await;
    cp.ok(&["SET", "overwrite:1", "before-disconnect"]).await;
    cp.ok(&["SET", "delete:1", "ghost-candidate-1"]).await;
    cp.ok(&["SET", "delete:2", "ghost-candidate-2"]).await;
    cp.ok(&["SET", "counter", "10"]).await;
    cp.get_int(&["RPUSH", "list:1", "a", "b", "c"]).await;
    cp.get_int(&["HSET", "hash:1", "f1", "a", "f2", "b"]).await;
    cp.get_int(&["SADD", "set:1", "m1", "m2"]).await;
    cp.get_int(&["ZADD", "zset:1", "1", "a", "2", "b"]).await;
    cp.get_int(&["HSET", "delete:hash", "ghost", "yes"]).await;
    cp.get_int(&["RPUSH", "delete:list", "ghost-elem"]).await;

    let primary_id = cp.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    cp.ok(&["CLUSTER", "MEET", "127.0.0.1", &replica.port.to_string()])
        .await;
    wait_replicate(&mut cr, &primary_id, Duration::from_secs(30)).await;

    // Wait for initial full sync + verify initial parity.
    let sync1_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let info = cp.get_bulk(&["INFO", "replication"]).await.unwrap();
        if parse_info_field(&info, "connected_replicas") == Some("1")
            && parse_info_field(&info, "sync_full") == Some("1")
        {
            break;
        }
        assert!(
            Instant::now() <= sync1_deadline,
            "initial full sync did not complete; INFO replication:\n{info}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(cp.get_int(&["WAIT", "1", "10000"]).await, 1);
    assert_eq!(
        cr.get_bulk(&["GET", "delete:1"]).await,
        Some("ghost-candidate-1".into())
    );
    assert_eq!(cr.get_int(&["DBSIZE"]).await, cp.get_int(&["DBSIZE"]).await);

    // --- Phase 2: Abruptly kill replica and wait for primary to see disconnect ---
    drop(cr);
    replica.kill();

    let disconnect_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let info = cp.get_bulk(&["INFO", "replication"]).await.unwrap();
        if parse_info_field(&info, "connected_replicas") == Some("0") {
            break;
        }
        assert!(
            Instant::now() <= disconnect_deadline,
            "primary never observed replica disconnect; INFO replication:\n{info}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // --- Phase 3: Divergent mutations on primary while replica is offline ---
    for key in ["delete:1", "delete:2", "delete:hash", "delete:list"] {
        assert_eq!(cp.get_int(&["DEL", key]).await, 1);
    }
    cp.ok(&["SET", "overwrite:1", "after-disconnect"]).await;
    assert_eq!(cp.get_int(&["INCRBY", "counter", "5"]).await, 15);
    cp.get_int(&["RPUSH", "list:1", "d"]).await;
    assert_eq!(cp.get_bulk(&["LPOP", "list:1"]).await, Some("a".into()));
    cp.get_int(&["HDEL", "hash:1", "f2"]).await;
    cp.get_int(&["HSET", "hash:1", "f3", "c"]).await;
    cp.get_int(&["SREM", "set:1", "m1"]).await;
    cp.get_int(&["SADD", "set:1", "m3"]).await;
    cp.get_int(&["ZREM", "zset:1", "a"]).await;
    cp.get_int(&["ZADD", "zset:1", "3", "c"]).await;
    for i in 0..50 {
        cp.ok(&["SET", &format!("post_disconnect:{i}"), &format!("v{i}")])
            .await;
    }

    // --- Phase 4: Restart replica on the SAME data dir (stale AOF + nodes.conf) ---
    let replica2 = start_replica();
    let mut cr2 = replica2.connect().await;

    // Wait for automatic resume_replication() + second full resync.
    let sync2_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let info = cp.get_bulk(&["INFO", "replication"]).await.unwrap();
        if parse_info_field(&info, "connected_replicas") == Some("1")
            && parse_info_field(&info, "sync_full") == Some("2")
        {
            break;
        }
        assert!(
            Instant::now() <= sync2_deadline,
            "restarted replica did not complete full resync; INFO replication:\n{info}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(cp.get_int(&["WAIT", "1", "10000"]).await, 1);

    // Send live incremental mutations after resync to verify streaming resumed.
    cp.ok(&["SET", "post_resync:live", "streamed-ok"]).await;
    assert_eq!(cp.get_int(&["DEL", "post_disconnect:0"]).await, 1);
    assert_eq!(cp.get_int(&["WAIT", "1", "10000"]).await, 1);

    // --- Verify exact state parity and zero ghost deleted keys ---
    assert_eq!(
        cr2.get_int(&["DBSIZE"]).await,
        cp.get_int(&["DBSIZE"]).await,
        "DBSIZE mismatch between primary and resynced replica"
    );

    for ghost_key in [
        "delete:1",
        "delete:2",
        "delete:hash",
        "delete:list",
        "post_disconnect:0",
    ] {
        assert_eq!(
            cr2.get_int(&["EXISTS", ghost_key]).await,
            0,
            "ghost deleted key {ghost_key} reappeared on replica after resync"
        );
    }

    assert_eq!(
        cr2.get_bulk(&["GET", "keep:1"]).await,
        Some("stable-value".into())
    );
    assert_eq!(
        cr2.get_bulk(&["GET", "overwrite:1"]).await,
        Some("after-disconnect".into())
    );
    assert_eq!(cr2.get_bulk(&["GET", "counter"]).await, Some("15".into()));
    assert_eq!(
        cr2.get_bulk(&["GET", "post_resync:live"]).await,
        Some("streamed-ok".into())
    );

    assert_eq!(
        cr2.cmd(&["LRANGE", "list:1", "0", "-1"]).await,
        Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"b")),
            Frame::Bulk(Bytes::from_static(b"c")),
            Frame::Bulk(Bytes::from_static(b"d")),
        ])
    );
    assert_eq!(
        cr2.get_bulk(&["HGET", "hash:1", "f1"]).await,
        Some("a".into())
    );
    assert_eq!(
        cr2.get_bulk(&["HGET", "hash:1", "f2"]).await,
        None,
        "ghost deleted hash field f2 survived resync"
    );
    assert_eq!(
        cr2.get_bulk(&["HGET", "hash:1", "f3"]).await,
        Some("c".into())
    );

    assert_eq!(cr2.get_int(&["SISMEMBER", "set:1", "m1"]).await, 0);
    assert_eq!(cr2.get_int(&["SISMEMBER", "set:1", "m2"]).await, 1);
    assert_eq!(cr2.get_int(&["SISMEMBER", "set:1", "m3"]).await, 1);

    assert_eq!(cr2.get_bulk(&["ZSCORE", "zset:1", "a"]).await, None);
    assert_eq!(
        cr2.get_bulk(&["ZSCORE", "zset:1", "b"]).await,
        Some("2".into())
    );
    assert_eq!(
        cr2.get_bulk(&["ZSCORE", "zset:1", "c"]).await,
        Some("3".into())
    );

    for i in 1..50 {
        assert_eq!(
            cr2.get_bulk(&["GET", &format!("post_disconnect:{i}")])
                .await,
            Some(format!("v{i}"))
        );
    }
}

/// Scenario 5: Unstaged `CLUSTER REPLICATE` on an already-meshed 4-node cluster
/// followed by primary SIGKILL and automatic quorum failover.
///
/// Forms a full-mesh 4-node cluster FIRST while every node is still a primary,
/// then issues `CLUSTER REPLICATE` on the 4th node without staged formation.
/// Verifies SWIM epidemic `RoleChanged` relay and periodic role anti-entropy
/// converge all three primaries onto the replica role, then SIGKILLs its
/// primary and confirms automatic quorum failover promotes the replica and
/// converges `MOVED` redirects across surviving primaries.
#[tokio::test]
async fn chaos_meshed_cluster_replicate_converges_and_fails_over() {
    let make = || {
        TestServer::start_with(ServerOptions {
            cluster_enabled: true,
            cluster_node_timeout_ms: Some(1500),
            ..Default::default()
        })
    };

    let mut primary_a = make();
    let primary_b = make();
    let primary_c = make();
    let node_d = make();

    let mut ca = primary_a.connect().await;
    let mut cb = primary_b.connect().await;
    let mut cc = primary_c.connect().await;
    let mut cd = node_d.connect().await;

    let primary_a_id = ca.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on A");
    let primary_b_id = cb.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on B");
    let primary_c_id = cc.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on C");
    let node_d_id = cd.get_bulk(&["CLUSTER", "MYID"]).await.expect("MYID on D");

    // Assign all 16,384 slots across A, B, C while leaving D an empty primary.
    ca.ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await;
    cb.ok(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await;
    cc.ok(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await;

    // Form a fully meshed 4-node cluster BEFORE any CLUSTER REPLICATE runs.
    ca.ok(&["CLUSTER", "MEET", "127.0.0.1", &primary_b.port.to_string()])
        .await;
    ca.ok(&["CLUSTER", "MEET", "127.0.0.1", &primary_c.port.to_string()])
        .await;
    ca.ok(&["CLUSTER", "MEET", "127.0.0.1", &node_d.port.to_string()])
        .await;
    cb.ok(&["CLUSTER", "MEET", "127.0.0.1", &primary_c.port.to_string()])
        .await;
    cb.ok(&["CLUSTER", "MEET", "127.0.0.1", &node_d.port.to_string()])
        .await;
    cc.ok(&["CLUSTER", "MEET", "127.0.0.1", &node_d.port.to_string()])
        .await;

    wait_cluster_converged(&mut ca, 4, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut cb, 4, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut cc, 4, Duration::from_secs(30)).await;
    wait_cluster_converged(&mut cd, 4, Duration::from_secs(30)).await;

    // Confirm every node currently views all 4 nodes as non-handshake primaries.
    let all_ids = [
        primary_a_id.as_str(),
        primary_b_id.as_str(),
        primary_c_id.as_str(),
        node_d_id.as_str(),
    ];
    for (label, client) in [
        ("primary_a", &mut ca),
        ("primary_b", &mut cb),
        ("primary_c", &mut cc),
        ("node_d", &mut cd),
    ] {
        let nodes = client
            .get_bulk(&["CLUSTER", "NODES"])
            .await
            .expect("CLUSTER NODES");
        for id in all_ids {
            assert!(
                nodes.lines().any(|line| {
                    let parts: Vec<&str> = line.split_whitespace().collect();
                    parts.len() >= 3
                        && parts[0] == id
                        && parts[2].split(',').any(|f| f == "master")
                        && !parts[2].contains("handshake")
                }),
                "{label} did not see {id} as primary before CLUSTER REPLICATE:\n{nodes}"
            );
        }
    }

    // Now issue CLUSTER REPLICATE on node_d against the already-meshed cluster.
    wait_replicate(&mut cd, &primary_a_id, Duration::from_secs(15)).await;

    // Every voting primary and node_d itself must converge on node_d's replica role.
    let primary_ids = [
        primary_a_id.as_str(),
        primary_b_id.as_str(),
        primary_c_id.as_str(),
    ];
    for (label, client) in [
        ("primary_a", &mut ca),
        ("primary_b", &mut cb),
        ("primary_c", &mut cc),
        ("node_d", &mut cd),
    ] {
        wait_topology_roles_converged(
            client,
            label,
            &primary_ids,
            &node_d_id,
            &primary_a_id,
            Duration::from_secs(30),
        )
        .await;
    }

    // Write keys to primary_a and ensure they replicate to node_d before SIGKILL.
    let shard_a_keys = keys_in_slot_range("meshed:rep", 0, 5460, 16);
    for (i, key) in shard_a_keys.iter().enumerate() {
        ca.ok(&["SET", key, &format!("meshed-val-{i}")]).await;
    }
    let key_b = &keys_in_slot_range("meshed:b", 5461, 10922, 1)[0];
    let key_c = &keys_in_slot_range("meshed:c", 10923, 16383, 1)[0];
    cb.ok(&["SET", key_b, "b-ok"]).await;
    cc.ok(&["SET", key_c, "c-ok"]).await;
    assert_eq!(ca.get_int(&["WAIT", "1", "10000"]).await, 1);

    // Abruptly SIGKILL primary_a and verify automatic quorum failover succeeds.
    drop(ca);
    primary_a.kill();

    let promote_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let master = is_master(&mut cd).await;
        let info = cd.cmd(&["CLUSTER", "INFO"]).await;
        let state_ok = matches!(
            info,
            Frame::Bulk(ref data)
                if parse_info_field(&String::from_utf8_lossy(data), "cluster_state") == Some("ok")
        );
        if master && state_ok {
            break;
        }
        assert!(
            Instant::now() <= promote_deadline,
            "node_d did not promote after primary_a SIGKILL; last CLUSTER INFO: {info:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Both surviving primaries must see node_d as primary and redirect shard A keys to it.
    let probe_key = &shard_a_keys[0];
    let probe_slot = key_slot(probe_key.as_bytes());
    let expected_moved = format!("MOVED {probe_slot} 127.0.0.1:{}", node_d.port);

    for (label, peer) in [("primary_b", &mut cb), ("primary_c", &mut cc)] {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let nodes = match peer.cmd(&["CLUSTER", "NODES"]).await {
                Frame::Bulk(data) => String::from_utf8_lossy(&data).into_owned(),
                other => panic!("unexpected CLUSTER NODES from {label}: {other:?}"),
            };
            let sees_master = nodes
                .lines()
                .any(|line| line.starts_with(&node_d_id) && line.contains("master"));
            let redirect = peer.cmd(&["GET", probe_key]).await;
            let moved_ok = matches!(&redirect, Frame::Error(msg) if msg == &expected_moved);
            if sees_master && moved_ok {
                break;
            }
            assert!(
                Instant::now() <= deadline,
                "{label} did not converge MOVED to promoted node_d ({expected_moved}); \
                 last redirect={redirect:?}, CLUSTER NODES:\n{nodes}"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    // All committed writes survived failover, promoted node accepts writes,
    // and unaffected shards remain intact.
    for (i, key) in shard_a_keys.iter().enumerate() {
        assert_eq!(
            cd.get_bulk(&["GET", key]).await,
            Some(format!("meshed-val-{i}")),
            "key {key} lost during meshed-cluster failover"
        );
    }
    cd.ok(&["SET", probe_key, "after-meshed-failover"]).await;
    assert_eq!(
        cd.get_bulk(&["GET", probe_key]).await,
        Some("after-meshed-failover".into())
    );
    assert_eq!(cb.get_bulk(&["GET", key_b]).await, Some("b-ok".into()));
    assert_eq!(cc.get_bulk(&["GET", key_c]).await, Some("c-ok".into()));
}
