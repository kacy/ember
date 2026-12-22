//! Integration tests for cluster command dispatch.

use ember_protocol::Frame;

use crate::helpers::{ServerOptions, TestCluster, TestServer};

/// Starts a single-node cluster server (all 16384 slots assigned).
fn cluster_server() -> TestServer {
    TestServer::start_with(ServerOptions {
        cluster_enabled: true,
        cluster_bootstrap: true,
        ..Default::default()
    })
}

/// Starts a cluster server without bootstrapping (no slots assigned).
fn cluster_server_empty() -> TestServer {
    TestServer::start_with(ServerOptions {
        cluster_enabled: true,
        ..Default::default()
    })
}

// -- query commands --

#[tokio::test]
async fn cluster_info() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let resp = c.cmd(&["CLUSTER", "INFO"]).await;
    match resp {
        Frame::Bulk(data) => {
            let text = String::from_utf8_lossy(&data);
            assert!(
                text.contains("cluster_state:ok"),
                "expected cluster_state:ok, got: {text}"
            );
            assert!(
                text.contains("cluster_slots_assigned:16384"),
                "expected 16384 slots assigned, got: {text}"
            );
        }
        other => panic!("expected Bulk, got {other:?}"),
    }
}

#[tokio::test]
async fn cluster_nodes() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let resp = c.cmd(&["CLUSTER", "NODES"]).await;
    match resp {
        Frame::Bulk(data) => {
            let text = String::from_utf8_lossy(&data);
            assert!(
                text.contains("myself"),
                "node entry should contain 'myself'"
            );
            assert!(
                text.contains("master"),
                "node entry should contain 'master'"
            );
        }
        other => panic!("expected Bulk, got {other:?}"),
    }
}

#[tokio::test]
async fn cluster_slots() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let resp = c.cmd(&["CLUSTER", "SLOTS"]).await;
    match resp {
        Frame::Array(ref entries) => {
            assert!(
                !entries.is_empty(),
                "bootstrapped cluster should have slot ranges"
            );
        }
        other => panic!("expected Array, got {other:?}"),
    }
}

#[tokio::test]
async fn cluster_myid() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let id = c
        .get_bulk(&["CLUSTER", "MYID"])
        .await
        .expect("MYID should return a bulk string");

    // UUID v4 format: 8-4-4-4-12 hex digits
    assert_eq!(id.len(), 36, "node ID should be a 36-char UUID, got: {id}");
    assert_eq!(id.matches('-').count(), 4, "UUID should have 4 hyphens");
}

#[tokio::test]
async fn cluster_keyslot() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let slot = c.get_int(&["CLUSTER", "KEYSLOT", "foo"]).await;
    assert!((0..16384).contains(&slot), "slot out of range: {slot}");

    // same key should always hash to the same slot
    let slot2 = c.get_int(&["CLUSTER", "KEYSLOT", "foo"]).await;
    assert_eq!(slot, slot2);
}

// -- state-changing commands --

#[tokio::test]
async fn cluster_addslots() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    // empty cluster should have 0 slots
    let info = c.cmd(&["CLUSTER", "INFO"]).await;
    let text = match &info {
        Frame::Bulk(data) => String::from_utf8_lossy(data).to_string(),
        other => panic!("expected Bulk, got {other:?}"),
    };
    assert!(text.contains("cluster_slots_assigned:0"), "got: {text}");

    // add a few slots
    c.ok(&["CLUSTER", "ADDSLOTS", "0", "1", "2"]).await;

    let info = c.cmd(&["CLUSTER", "INFO"]).await;
    let text = match &info {
        Frame::Bulk(data) => String::from_utf8_lossy(data).to_string(),
        other => panic!("expected Bulk, got {other:?}"),
    };
    assert!(text.contains("cluster_slots_assigned:3"), "got: {text}");
}

#[tokio::test]
async fn cluster_delslots() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    c.ok(&["CLUSTER", "ADDSLOTS", "100", "101", "102"]).await;
    c.ok(&["CLUSTER", "DELSLOTS", "101"]).await;

    let info = c.cmd(&["CLUSTER", "INFO"]).await;
    let text = match &info {
        Frame::Bulk(data) => String::from_utf8_lossy(data).to_string(),
        other => panic!("expected Bulk, got {other:?}"),
    };
    assert!(text.contains("cluster_slots_assigned:2"), "got: {text}");
}

#[tokio::test]
async fn cluster_forget_unknown() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let err = c
        .err(&["CLUSTER", "FORGET", "00000000-0000-0000-0000-000000000000"])
        .await;
    assert!(
        err.contains("Unknown node") || err.contains("unknown"),
        "expected unknown node error, got: {err}"
    );
}

// -- data routing --

#[tokio::test]
async fn cluster_set_get_owned_slot() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // bootstrapped node owns all slots, so data commands should work
    c.ok(&["SET", "hello", "world"]).await;
    let val = c.get_bulk(&["GET", "hello"]).await;
    assert_eq!(val, Some("world".into()));
}

#[tokio::test]
async fn cluster_no_slots_returns_error() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    let err = c.err(&["SET", "key", "val"]).await;
    assert!(
        err.contains("CLUSTERDOWN"),
        "expected CLUSTERDOWN error, got: {err}"
    );
}

// -- slot queries --

#[tokio::test]
async fn cluster_countkeysinslot() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // figure out which slot "mykey" hashes to
    let slot = c.get_int(&["CLUSTER", "KEYSLOT", "mykey"]).await;

    c.ok(&["SET", "mykey", "value"]).await;
    let count = c
        .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot.to_string()])
        .await;
    assert_eq!(count, 1);
}

#[tokio::test]
async fn cluster_getkeysinslot() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let slot = c.get_int(&["CLUSTER", "KEYSLOT", "slotkey"]).await;
    c.ok(&["SET", "slotkey", "val"]).await;

    let resp = c
        .cmd(&["CLUSTER", "GETKEYSINSLOT", &slot.to_string(), "10"])
        .await;
    match resp {
        Frame::Array(keys) => {
            assert_eq!(keys.len(), 1);
            assert!(matches!(&keys[0], Frame::Bulk(b) if b == &b"slotkey"[..]));
        }
        other => panic!("expected Array, got {other:?}"),
    }
}

// -- cluster replicate / failover --

#[tokio::test]
async fn cluster_replicate_unknown_node() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // using a well-formed UUID that isn't in the cluster
    let err = c
        .err(&[
            "CLUSTER",
            "REPLICATE",
            "00000000-0000-0000-0000-000000000000",
        ])
        .await;
    assert!(
        err.contains("Unknown node ID"),
        "expected unknown node error, got: {err}"
    );
}

#[tokio::test]
async fn cluster_replicate_self_rejected() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // fetch our own node ID first
    let my_id = c
        .get_bulk(&["CLUSTER", "MYID"])
        .await
        .expect("MYID returned nil");
    let err = c.err(&["CLUSTER", "REPLICATE", &my_id]).await;
    assert!(
        err.contains("Cannot replicate self"),
        "expected self-replicate error, got: {err}"
    );
}

#[tokio::test]
async fn cluster_replicate_invalid_id() {
    let server = cluster_server();
    let mut c = server.connect().await;

    let err = c.err(&["CLUSTER", "REPLICATE", "not-a-uuid"]).await;
    assert!(
        err.contains("Invalid node ID"),
        "expected invalid node ID error, got: {err}"
    );
}

#[tokio::test]
async fn cluster_failover_requires_replica() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // failover only makes sense on a replica; a primary should reject it
    let err = c.err(&["CLUSTER", "FAILOVER"]).await;
    assert!(
        err.contains("FAILOVER to a replica"),
        "expected replica-only error, got: {err}"
    );
}

#[tokio::test]
async fn cluster_migrate_missing_key() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // as in Redis, a missing key isn't an error
    let port = server.port.to_string();
    let reply = c
        .cmd(&["MIGRATE", "127.0.0.1", &port, "key", "0", "1000"])
        .await;
    assert_eq!(reply, Frame::Simple("NOKEY".into()));
}

#[tokio::test]
async fn migrate_only_reaches_nodes_of_the_cluster() {
    let server = cluster_server();
    let mut c = server.connect().await;
    c.ok(&["SET", "key", "v"]).await;
    let err = c
        .err(&["MIGRATE", "127.0.0.1", "1", "key", "0", "1000"])
        .await;
    assert!(err.contains("not a node of this cluster"), "{err}");

    // and only in cluster mode
    let standalone = TestServer::start();
    let mut c = standalone.connect().await;
    let err = c
        .err(&["MIGRATE", "127.0.0.1", "1", "key", "0", "1000"])
        .await;
    assert!(err.contains("cluster support disabled"), "{err}");
}

#[tokio::test]
async fn cluster_setslot_importing() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // importing from self should fail
    let my_id = c
        .get_bulk(&["CLUSTER", "MYID"])
        .await
        .expect("MYID should return a string");

    let err = c
        .err(&["CLUSTER", "SETSLOT", "0", "IMPORTING", &my_id])
        .await;
    assert!(
        err.contains("can't import from myself") || err.contains("ERR"),
        "expected error for self-import, got: {err}"
    );
}

#[tokio::test]
async fn cluster_meet_invalid() {
    let server = cluster_server();
    let mut c = server.connect().await;

    // invalid port
    let err = c.err(&["CLUSTER", "MEET", "127.0.0.1", "99999"]).await;
    assert!(!err.is_empty(), "expected error for invalid meet address");
}

// -- CLUSTER ADDSLOTSRANGE --

#[tokio::test]
async fn cluster_addslotsrange() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    c.ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await;

    let info = c.cmd(&["CLUSTER", "INFO"]).await;
    let text = match &info {
        Frame::Bulk(data) => String::from_utf8_lossy(data).to_string(),
        other => panic!("expected Bulk, got {other:?}"),
    };
    assert!(
        text.contains("cluster_slots_assigned:5461"),
        "expected 5461 slots, got: {text}"
    );
}

#[tokio::test]
async fn cluster_addslotsrange_multiple_ranges() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    // two non-contiguous ranges: 0–100 (101 slots) + 200–299 (100 slots) = 201
    c.ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "100", "200", "299"])
        .await;

    let info = c.cmd(&["CLUSTER", "INFO"]).await;
    let text = match &info {
        Frame::Bulk(data) => String::from_utf8_lossy(data).to_string(),
        other => panic!("expected Bulk, got {other:?}"),
    };
    assert!(
        text.contains("cluster_slots_assigned:201"),
        "expected 201 slots, got: {text}"
    );
}

#[tokio::test]
async fn cluster_addslotsrange_wrong_arity() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    // a single slot arg — odd count, should fail
    let err = c.err(&["CLUSTER", "ADDSLOTSRANGE", "0"]).await;
    assert!(!err.is_empty(), "expected error for odd arg count");
}

#[tokio::test]
async fn cluster_addslotsrange_invalid_range() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    // start > end
    let err = c.err(&["CLUSTER", "ADDSLOTSRANGE", "100", "50"]).await;
    assert!(
        err.contains("ERR") || err.contains("invalid"),
        "expected error for start > end, got: {err}"
    );
}

#[tokio::test]
async fn cluster_addslotsrange_out_of_bounds() {
    let server = cluster_server_empty();
    let mut c = server.connect().await;

    // slot 16384 is one past the valid maximum (0–16383)
    let err = c.err(&["CLUSTER", "ADDSLOTSRANGE", "0", "16384"]).await;
    assert!(
        err.contains("ERR") || err.contains("invalid"),
        "expected error for out-of-bounds slot, got: {err}"
    );
}

// -- multi-node tests --

#[tokio::test]
async fn cluster_meet_adds_peer() {
    let a = TestServer::start_with(ServerOptions {
        cluster_enabled: true,
        ..Default::default()
    });
    let b = TestServer::start_with(ServerOptions {
        cluster_enabled: true,
        ..Default::default()
    });

    let mut ca = a.connect().await;

    // introduce b to a
    ca.ok(&["CLUSTER", "MEET", "127.0.0.1", &b.port.to_string()])
        .await;

    // node a should immediately see b in its local state
    let resp = ca.cmd(&["CLUSTER", "NODES"]).await;
    let text = match resp {
        Frame::Bulk(data) => String::from_utf8_lossy(&data).to_string(),
        other => panic!("expected Bulk, got {other:?}"),
    };
    assert_eq!(
        text.lines().count(),
        2,
        "expected 2 nodes after MEET, got:\n{text}"
    );
}

#[tokio::test]
async fn cluster_moved_redirect() {
    let cluster = TestCluster::start();
    cluster.init().await;

    // inspect what node 0 actually knows about the cluster
    let mut c0 = cluster.connect(0).await;
    let nodes_resp = c0.cmd(&["CLUSTER", "NODES"]).await;
    eprintln!("CLUSTER NODES on node 0:\n{nodes_resp:?}");
    let slots_resp = c0.cmd(&["CLUSTER", "SLOTS"]).await;
    eprintln!("CLUSTER SLOTS on node 0:\n{slots_resp:?}");

    // "foo" hashes to slot 12352, which is in node 2's range (10923–16383).
    // Sending SET to node 0 should yield a MOVED redirect.
    let resp = c0.cmd(&["SET", "foo", "bar"]).await;
    match resp {
        Frame::Error(msg) => {
            assert!(
                msg.starts_with("MOVED"),
                "expected MOVED redirect, got: {msg}"
            );
            // the redirect port must be one of our cluster nodes
            let redirected_port: u16 = msg
                .split(':')
                .next_back()
                .and_then(|p| p.parse().ok())
                .expect("MOVED should include a valid port");
            assert!(
                [cluster.port(0), cluster.port(1), cluster.port(2)].contains(&redirected_port),
                "MOVED points to unknown port {redirected_port}"
            );
        }
        other => panic!("expected MOVED error, got {other:?}"),
    }
}

#[tokio::test]
async fn cluster_redirect_followthrough() {
    let cluster = TestCluster::start();
    cluster.init().await;

    // use KEYSLOT to determine which node owns "testkey", then verify
    // that a non-owner returns MOVED and the owner accepts the write.
    let mut c0 = cluster.connect(0).await;
    let slot = c0.get_int(&["CLUSTER", "KEYSLOT", "testkey"]).await;

    let (owner_idx, other_idx) = if slot <= 5460 {
        (0usize, 1usize)
    } else if slot <= 10922 {
        (1, 0)
    } else {
        (2, 0)
    };

    // non-owner should refuse with MOVED
    let mut c_other = cluster.connect(other_idx).await;
    let resp = c_other.cmd(&["SET", "testkey", "value"]).await;
    assert!(
        matches!(resp, Frame::Error(ref msg) if msg.starts_with("MOVED")),
        "expected MOVED from non-owner (node {other_idx}), got {resp:?}"
    );

    // owner should accept and serve the key
    let mut c_owner = cluster.connect(owner_idx).await;
    c_owner.ok(&["SET", "testkey", "value"]).await;
    let val = c_owner.get_bulk(&["GET", "testkey"]).await;
    assert_eq!(val, Some("value".into()));
}

// -- slot migration --

/// Finds a hash tag whose slot node 0 owns (slots 0–5460).
async fn tag_on_node_0(cluster: &TestCluster) -> (String, i64) {
    let mut c = cluster.connect(0).await;
    for i in 0.. {
        let tag = format!("{{t{i}}}");
        let slot = c.get_int(&["CLUSTER", "KEYSLOT", &tag]).await;
        if slot <= 5460 {
            return (tag, slot);
        }
    }
    unreachable!()
}

/// Moves one slot from node 0 to node 1 the way a reshard does, with keys
/// in it, a key written during the move, and clients following ASK.
#[tokio::test]
async fn migrating_a_slot_moves_its_keys_and_routes_new_ones_to_the_target() {
    let cluster = TestCluster::start();
    cluster.init().await;
    let (tag, slot) = tag_on_node_0(&cluster).await;
    let (old, moved_later, created) = (
        format!("{tag}old"),
        format!("{tag}later"),
        format!("{tag}new"),
    );
    let slot = slot.to_string();

    let mut source = cluster.connect(0).await;
    let mut target = cluster.connect(1).await;
    let source_id = source.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    let target_id = target.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    source.ok(&["SET", &old, "1"]).await;
    source.ok(&["SET", &moved_later, "2"]).await;

    target
        .ok(&["CLUSTER", "SETSLOT", &slot, "IMPORTING", &source_id])
        .await;
    source
        .ok(&["CLUSTER", "SETSLOT", &slot, "MIGRATING", &target_id])
        .await;

    // MIGRATE must get past the target, which doesn't own the slot yet
    let target_port = cluster.port(1).to_string();
    source
        .ok(&["MIGRATE", "127.0.0.1", &target_port, &old, "0", "5000"])
        .await;

    // the moved key is asked for at the target; the one still here is
    // served here
    let ask = source.cmd(&["GET", &old]).await;
    assert!(
        matches!(&ask, Frame::Error(e) if e.starts_with(&format!("ASK {slot} "))),
        "{ask:?}"
    );
    assert_eq!(
        source.get_bulk(&["GET", &moved_later]).await,
        Some("2".into())
    );

    // a key created during the move must land on the target, or it would
    // be left behind on the source
    let ask = source.cmd(&["SET", &created, "3"]).await;
    assert!(
        matches!(&ask, Frame::Error(e) if e.starts_with("ASK")),
        "{ask:?}"
    );
    target.ok(&["ASKING"]).await;
    target.ok(&["SET", &created, "3"]).await;

    // ASKING covers the next command only, even one that fails to parse
    target.ok(&["ASKING"]).await;
    target.err(&["GET"]).await;
    let moved = target.cmd(&["GET", &created]).await;
    assert!(
        matches!(&moved, Frame::Error(e) if e.starts_with("MOVED")),
        "{moved:?}"
    );

    // keys on both sides: a multi-key command waits for the move
    let busy = source.cmd(&["MGET", &old, &moved_later]).await;
    assert!(
        matches!(&busy, Frame::Error(e) if e.starts_with("TRYAGAIN")),
        "{busy:?}"
    );

    source
        .ok(&[
            "MIGRATE",
            "127.0.0.1",
            &target_port,
            &moved_later,
            "0",
            "5000",
        ])
        .await;
    for c in [&mut source, &mut target] {
        c.ok(&["CLUSTER", "SETSLOT", &slot, "NODE", &target_id])
            .await;
    }

    for (key, value) in [(&old, "1"), (&moved_later, "2"), (&created, "3")] {
        assert_eq!(target.get_bulk(&["GET", key]).await, Some(value.into()));
    }
    assert_eq!(
        source.get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot]).await,
        0
    );
}

/// `ember-cli cluster reshard` moves slots with their keys.
#[tokio::test]
async fn cli_reshard_moves_slots_with_their_keys() {
    let cluster = TestCluster::start();
    cluster.init().await;
    let mut source = cluster.connect(0).await;
    let mut target = cluster.connect(1).await;
    let source_id = source.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    let target_id = target.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();

    // a few keys in each of node 0's first five slots, which reshard
    // moves first
    let mut keys = Vec::new();
    for i in 0.. {
        let key = format!("k{i}");
        if source.get_int(&["CLUSTER", "KEYSLOT", &key]).await < 5 {
            source.ok(&["SET", &key, &i.to_string()]).await;
            keys.push((key, i.to_string()));
            if keys.len() == 10 {
                break;
            }
        }
    }

    let node = format!("127.0.0.1:{}", cluster.port(0));
    let out = crate::helpers::run_cli(
        cluster.port(0),
        &[
            "cluster", "reshard", &node, "--slots", "5", "--from", &source_id, "--to", &target_id,
        ],
    );
    assert!(
        out.status.success(),
        "reshard failed: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    for (key, value) in &keys {
        assert_eq!(target.get_bulk(&["GET", key]).await, Some(value.clone()));
    }
    for slot in 0..5 {
        let count = source
            .get_int(&["CLUSTER", "COUNTKEYSINSLOT", &slot.to_string()])
            .await;
        assert_eq!(count, 0, "slot {slot} left keys behind");
    }
}

/// MIGRATE AUTH logs in to a target that has a password.
#[tokio::test]
async fn migrate_authenticates_with_the_target() {
    let start = || {
        TestServer::start_with(ServerOptions {
            cluster_enabled: true,
            requirepass: Some("pw".into()),
            ..Default::default()
        })
    };
    let (source_node, target_node) = (start(), start());
    let mut source = source_node.connect().await;
    let mut target = target_node.connect().await;
    for c in [&mut source, &mut target] {
        c.ok(&["AUTH", "pw"]).await;
    }
    let target_port = target_node.port.to_string();
    source
        .ok(&["CLUSTER", "MEET", "127.0.0.1", &target_port])
        .await;
    source.ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]).await;
    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;

    let source_id = source.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    let slot = source
        .get_int(&["CLUSTER", "KEYSLOT", "k"])
        .await
        .to_string();
    target
        .ok(&["CLUSTER", "SETSLOT", &slot, "IMPORTING", &source_id])
        .await;
    source.ok(&["SET", "k", "v"]).await;

    let without = source
        .cmd(&["MIGRATE", "127.0.0.1", &target_port, "k", "0", "5000"])
        .await;
    assert!(
        matches!(&without, Frame::Error(e) if e.contains("NOAUTH")),
        "{without:?}"
    );
    assert_eq!(source.get_bulk(&["GET", "k"]).await, Some("v".into()));

    source
        .ok(&[
            "MIGRATE",
            "127.0.0.1",
            &target_port,
            "k",
            "0",
            "5000",
            "AUTH",
            "pw",
        ])
        .await;
    target.ok(&["ASKING"]).await;
    assert_eq!(target.get_bulk(&["GET", "k"]).await, Some("v".into()));
}

/// MIGRATE COPY leaves the key on the source.
#[tokio::test]
async fn migrate_copy_keeps_the_local_key() {
    let cluster = TestCluster::start();
    cluster.init().await;
    let (tag, slot) = tag_on_node_0(&cluster).await;
    let key = format!("{tag}k");
    let slot = slot.to_string();

    let mut source = cluster.connect(0).await;
    let mut target = cluster.connect(1).await;
    let source_id = source.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    target
        .ok(&["CLUSTER", "SETSLOT", &slot, "IMPORTING", &source_id])
        .await;
    source.ok(&["SET", &key, "v"]).await;

    let port = cluster.port(1).to_string();
    source
        .ok(&["MIGRATE", "127.0.0.1", &port, &key, "0", "5000", "COPY"])
        .await;
    assert_eq!(source.get_bulk(&["GET", &key]).await, Some("v".into()));
    target.ok(&["ASKING"]).await;
    assert_eq!(target.get_bulk(&["GET", &key]).await, Some("v".into()));
}

/// A primary cut off from most of the primaries stops taking writes, so
/// the majority can replace it without writes landing on both sides.
#[tokio::test]
async fn a_primary_cut_off_from_the_majority_rejects_writes() {
    use std::time::{Duration, Instant};

    let mut cluster = TestCluster::start();
    cluster.init().await;
    let (tag, _) = tag_on_node_0(&cluster).await;
    let key = format!("{tag}k");
    let mut c = cluster.connect(0).await;
    c.ok(&["SET", &key, "before"]).await;

    cluster.nodes[1].kill();
    cluster.nodes[2].kill();

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match c.cmd(&["SET", &key, "after"]).await {
            Frame::Error(e) if e.starts_with("CLUSTERDOWN") => break,
            reply => assert!(
                Instant::now() <= deadline,
                "writes still accepted after 30s: {reply:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    // reads still work
    assert!(c.get_bulk(&["GET", &key]).await.is_some());
}

// -- automatic failover --

/// End-to-end automatic failover: a 4-node cluster where one primary owns
/// almost all slots, a replica follows it, and two primaries with one slot
/// each vote. As in Redis Cluster, only primaries serving slots vote. With
/// the failed primary there are 3 of them, so the quorum is 2 votes.
/// Killing the primary must promote the replica and restore write
/// availability.
///
/// Generously timed: failure confirmation + election + promotion involve
/// gossip rounds, so every step polls under a deadline instead of sleeping
/// a fixed amount.
#[tokio::test]
async fn cluster_automatic_failover_promotes_replica() {
    use std::time::{Duration, Instant};

    // Fast failure detection so the test converges quickly.
    let opts = || ServerOptions {
        cluster_enabled: true,
        cluster_node_timeout_ms: Some(1500),
        ..Default::default()
    };
    let mut primary = TestServer::start_with(ServerOptions {
        cluster_bootstrap: true,
        ..opts()
    });
    let voter = TestServer::start_with(opts());
    let voter2 = TestServer::start_with(opts());
    let replica = TestServer::start_with(opts());

    let mut c0 = primary.connect().await;
    let mut c2 = replica.connect().await;

    let primary_id = c0
        .get_bulk(&["CLUSTER", "MYID"])
        .await
        .expect("MYID on primary");

    // form an explicit full mesh. slotless nodes are not announced through
    // transitive gossip (slot claims are the propagation vehicle), so the
    // voter and the replica must also MEET each other directly — the
    // replica needs the voter in its primary count for the election quorum,
    // and the voter must know the candidate to grant it a vote.
    let mut cv = voter.connect().await;
    let mut cv2 = voter2.connect().await;
    for port in [voter.port, voter2.port, replica.port] {
        c0.ok(&["CLUSTER", "MEET", "127.0.0.1", &port.to_string()])
            .await;
    }
    for port in [voter2.port, replica.port] {
        cv.ok(&["CLUSTER", "MEET", "127.0.0.1", &port.to_string()])
            .await;
    }
    cv2.ok(&["CLUSTER", "MEET", "127.0.0.1", &replica.port.to_string()])
        .await;

    // wait until gossip has delivered the primary's identity to the
    // replica, then attach it (REPLICATE rejects unknown node ids)
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let resp = c2.cmd(&["CLUSTER", "REPLICATE", &primary_id]).await;
        match resp {
            Frame::Simple(_) => break,
            _ if Instant::now() > deadline => {
                panic!("replica never learned about the primary: {resp:?}")
            }
            _ => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }

    // move one slot to each voter, so they count among the primaries that
    // vote
    for (client, slot) in [(&mut cv, "16383"), (&mut cv2, "16382")] {
        c0.ok(&["CLUSTER", "DELSLOTS", slot]).await;
        // the voter takes the slot once gossip tells it the primary let go
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match client.cmd(&["CLUSTER", "ADDSLOTS", slot]).await {
                Frame::Simple(_) => break,
                reply => assert!(
                    Instant::now() <= deadline,
                    "the voter never got slot {slot}: {reply:?}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    // wait until the replica sees the voters' slots: otherwise it would
    // take them too when it replaces the primary
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ranges = match c2.cmd(&["CLUSTER", "SLOTS"]).await {
            Frame::Array(ranges) => ranges.len(),
            _ => 0,
        };
        if ranges >= 3 {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "the replica never saw the voters' slots"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // wait until gossip has fully converged from the replica's point of
    // view: it must know all 4 nodes and the ownership of all 16384 slots. killing the primary earlier leaves the replica without
    // a slot table to inherit and without the voter as a failure-detection
    // relay, so no election would ever start.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let resp = c2.cmd(&["CLUSTER", "INFO"]).await;
        if let Frame::Bulk(ref data) = resp {
            let text = String::from_utf8_lossy(data);
            if text.contains("cluster_known_nodes:4")
                && text.contains("cluster_slots_assigned:16384")
            {
                break;
            }
        }
        assert!(
            Instant::now() <= deadline,
            "gossip never converged on the replica; last CLUSTER INFO: {resp:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // a write accepted by the pre-failover primary. wait until the replica
    // can serve it before crashing the primary, so the check after the
    // failover is deterministic.
    c0.ok(&["SET", "failover:marker", "survives"]).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while c2.get_bulk(&["GET", "failover:marker"]).await.is_none() {
        assert!(
            Instant::now() <= deadline,
            "the marker never reached the replica"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // crash the primary
    drop(c0);
    primary.kill();

    // the replica must detect the failure, win the election (the voters
    // grant the quorum's votes), promote itself, and take over the
    // primary's slots. wait for ROLE to report master as well as for cluster_state:ok:
    // the state still reads ok right after the kill, before anyone has
    // noticed the failure, and a replica rightly refuses writes.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let is_master = matches!(
            c2.cmd(&["ROLE"]).await,
            Frame::Array(ref parts) if matches!(parts.first(), Some(Frame::Bulk(b)) if b == &b"master"[..])
        );
        let resp = c2.cmd(&["CLUSTER", "INFO"]).await;
        let state_ok = matches!(resp, Frame::Bulk(ref data)
            if String::from_utf8_lossy(data).contains("cluster_state:ok"));
        if is_master && state_ok {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "replica was not promoted within 60s; last CLUSTER INFO: {resp:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // the voter must learn about the promotion too, or it would keep
    // redirecting clients to the dead primary
    let replica_id = c2
        .get_bulk(&["CLUSTER", "MYID"])
        .await
        .expect("MYID on replica");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let nodes = match cv.cmd(&["CLUSTER", "NODES"]).await {
            Frame::Bulk(data) => String::from_utf8_lossy(&data).into_owned(),
            other => panic!("unexpected CLUSTER NODES reply: {other:?}"),
        };
        let promoted_seen = nodes
            .lines()
            .any(|line| line.starts_with(&replica_id) && line.contains("master"));
        if promoted_seen {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "voter never saw the promotion; CLUSTER NODES:\n{nodes}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // promoted node must accept writes for slots the dead primary owned
    c2.ok(&["SET", "failover:after", "accepted"]).await;
    assert_eq!(
        c2.get_bulk(&["GET", "failover:after"]).await,
        Some("accepted".into())
    );

    // a write the replica already held before the crash must survive
    // its promotion
    assert_eq!(
        c2.get_bulk(&["GET", "failover:marker"]).await,
        Some("survives".into()),
        "a replicated write was lost during promotion"
    );
}

#[tokio::test]
async fn replica_matches_primary_and_wait_confirms_writes() {
    use std::time::{Duration, Instant};

    // a shared secret, so the replica has to pass the replication
    // handshake's challenge before it gets any data
    let opts = || ServerOptions {
        cluster_enabled: true,
        cluster_auth_pass: Some("cluster-secret".into()),
        ..Default::default()
    };
    let primary = TestServer::start_with(ServerOptions {
        cluster_bootstrap: true,
        ..opts()
    });
    let replica = TestServer::start_with(opts());
    let mut c0 = primary.connect().await;
    let mut c1 = replica.connect().await;

    // data that exists before the replica attaches arrives in the snapshot
    c0.get_int(&["RPUSH", "list", "a", "b", "c"]).await;
    c0.ok(&["SET", "counter", "5"]).await;

    let primary_id = c0
        .get_bulk(&["CLUSTER", "MYID"])
        .await
        .expect("MYID on primary");
    c0.ok(&["CLUSTER", "MEET", "127.0.0.1", &replica.port.to_string()])
        .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !matches!(
        c1.cmd(&["CLUSTER", "REPLICATE", &primary_id]).await,
        Frame::Simple(_)
    ) {
        assert!(
            Instant::now() <= deadline,
            "replica never learned the primary"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // wait for the full sync, then write through the stream
    let deadline = Instant::now() + Duration::from_secs(30);
    while c1.get_bulk(&["GET", "counter"]).await.is_none() {
        assert!(Instant::now() <= deadline, "full sync never arrived");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    c0.get_int(&["INCR", "counter"]).await;
    c0.get_int(&["RPUSH", "list", "d"]).await;

    // once WAIT counts the replica, it must already serve both writes
    assert_eq!(c0.get_int(&["WAIT", "1", "5000"]).await, 1);
    assert_eq!(c1.get_bulk(&["GET", "counter"]).await, Some("6".into()));
    let list = c1.cmd(&["LRANGE", "list", "0", "-1"]).await;
    let expected: Vec<Frame> = ["a", "b", "c", "d"]
        .iter()
        .map(|v| Frame::Bulk(bytes::Bytes::from(*v)))
        .collect();
    assert_eq!(list, Frame::Array(expected));
}

#[test]
fn cluster_on_a_public_address_needs_a_cluster_secret() {
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(crate::helpers::server_binary())
        .args(["--host", "0.0.0.0", "--port", "16999", "--cluster-enabled"])
        .arg("--data-dir")
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("cluster-auth-pass"), "{stderr}");
}

/// Sends the commands `make(0)`, `make(1)`, … `make(count - 1)` in
/// pipelined chunks and checks that none fails.
async fn pipeline(
    c: &mut crate::helpers::TestClient,
    count: usize,
    make: impl Fn(usize) -> Vec<String>,
) {
    for start in (0..count).step_by(1000) {
        let end = (start + 1000).min(count);
        let mut out = Vec::new();
        for i in start..end {
            let args = make(i);
            out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
            for arg in args {
                out.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
            }
        }
        c.write_raw(&out).await;
        for _ in start..end {
            let reply = c.read_frame().await;
            assert!(!matches!(reply, Frame::Error(_)), "{reply:?}");
        }
    }
}

#[tokio::test]
async fn a_replica_keeps_up_with_writes_during_its_full_sync() {
    use std::time::{Duration, Instant};

    let opts = || ServerOptions {
        cluster_enabled: true,
        ..Default::default()
    };
    // a broadcast channel smaller than the writes made during the full
    // sync, which a replica that waited on it would miss
    let primary = TestServer::start_with(ServerOptions {
        cluster_bootstrap: true,
        replication_broadcast_capacity: Some(1024),
        ..opts()
    });
    let replica = TestServer::start_with(opts());
    let mut c0 = primary.connect().await;
    let mut c1 = replica.connect().await;

    // enough data that the full sync takes a while
    pipeline(&mut c0, 50_000, |i| {
        vec!["SET".into(), format!("key:{i}"), "x".repeat(64)]
    })
    .await;

    let primary_id = c0.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    c0.ok(&["CLUSTER", "MEET", "127.0.0.1", &replica.port.to_string()])
        .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !matches!(
        c1.cmd(&["CLUSTER", "REPLICATE", &primary_id]).await,
        Frame::Simple(_)
    ) {
        assert!(
            Instant::now() <= deadline,
            "replica never learned the primary"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // writes while the replica loads the full sync. they wait for it in
    // the replica's queue
    pipeline(&mut c0, 100_000, |_| vec!["INCR".into(), "counter".into()]).await;

    assert_eq!(c0.get_int(&["WAIT", "1", "30000"]).await, 1);
    assert_eq!(
        c1.get_bulk(&["GET", "counter"]).await,
        Some("100000".into())
    );
    assert_eq!(c1.get_int(&["DBSIZE"]).await, 50_001);
    let info = c0.get_bulk(&["INFO", "replication"]).await.unwrap();
    assert!(info.contains("connected_replicas:1"), "{info}");
    assert!(info.contains("sync_full:1"), "the replica resynced: {info}");
}

#[tokio::test]
async fn cluster_replicas_disabled_in_standalone_mode() {
    let server = TestServer::start();
    let mut c = server.connect().await;

    let err = c
        .err(&[
            "CLUSTER",
            "REPLICAS",
            "00000000-0000-0000-0000-000000000000",
        ])
        .await;
    assert!(err.contains("cluster support disabled"), "{err}");
}

#[tokio::test]
async fn cluster_replicas_lists_attached_replicas_and_validates_target() {
    use std::time::{Duration, Instant};

    let primary = cluster_server();
    let replica = cluster_server_empty();
    let mut c0 = primary.connect().await;
    let mut c1 = replica.connect().await;

    let primary_id = c0.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    let replica_id = c1.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();

    // Primary with no replicas returns an empty array.
    assert_eq!(
        c0.cmd(&["CLUSTER", "REPLICAS", &primary_id]).await,
        Frame::Array(vec![])
    );

    // Invalid and unknown node IDs return errors.
    let err = c0.err(&["CLUSTER", "REPLICAS", "not-a-node-id"]).await;
    assert!(err.contains("Invalid node ID"), "{err}");
    let err = c0
        .err(&[
            "CLUSTER",
            "REPLICAS",
            "00000000-0000-0000-0000-000000000000",
        ])
        .await;
    assert!(err.contains("Unknown node ID"), "{err}");

    // Attach replica to primary.
    c0.ok(&["CLUSTER", "MEET", "127.0.0.1", &replica.port.to_string()])
        .await;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !matches!(
        c1.cmd(&["CLUSTER", "REPLICATE", &primary_id]).await,
        Frame::Simple(_)
    ) {
        assert!(
            Instant::now() <= deadline,
            "replica never learned the primary"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Poll until gossip propagates the replica role back to the primary.
    let deadline = Instant::now() + Duration::from_secs(15);
    let replica_line = loop {
        if let Frame::Array(entries) = c0.cmd(&["CLUSTER", "REPLICAS", &primary_id]).await {
            if entries.len() == 1 {
                if let Frame::Bulk(b) = &entries[0] {
                    break String::from_utf8_lossy(b).into_owned();
                }
            }
        }
        assert!(
            Instant::now() <= deadline,
            "primary never reported replica in CLUSTER REPLICAS"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    };

    assert!(
        replica_line.starts_with(&replica_id),
        "expected replica id {replica_id}, got: {replica_line}"
    );
    assert!(
        replica_line.contains(&format!("127.0.0.1:{}", replica.port)),
        "expected replica addr in: {replica_line}"
    );
    assert!(
        replica_line.contains(" slave "),
        "expected slave flag in: {replica_line}"
    );
    assert!(
        replica_line.contains(&primary_id),
        "expected primary id {primary_id} in: {replica_line}"
    );
    assert!(
        replica_line.contains(" connected"),
        "expected connected link state in: {replica_line}"
    );

    // Asking for replicas of a replica returns an error.
    let err = c0.err(&["CLUSTER", "REPLICAS", &replica_id]).await;
    assert!(err.contains("not a master"), "{err}");
    let err = c1.err(&["CLUSTER", "REPLICAS", &replica_id]).await;
    assert!(err.contains("not a master"), "{err}");
}

#[tokio::test]
async fn replica_replicates_expired_key_reuse_without_corruption() {
    use std::time::{Duration, Instant};

    let primary = cluster_server();
    let replica = cluster_server_empty();
    let mut c0 = primary.connect().await;
    let mut c1 = replica.connect().await;

    let primary_id = c0.get_bulk(&["CLUSTER", "MYID"]).await.unwrap();
    c0.ok(&["CLUSTER", "MEET", "127.0.0.1", &replica.port.to_string()])
        .await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !matches!(
        c1.cmd(&["CLUSTER", "REPLICATE", &primary_id]).await,
        Frame::Simple(_)
    ) {
        assert!(
            Instant::now() <= deadline,
            "replica never learned the primary"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Confirm replication link is live and full sync has completed.
    c0.ok(&["SET", "sync_marker", "ready"]).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while c1.get_bulk(&["GET", "sync_marker"]).await.is_none() {
        assert!(Instant::now() <= deadline, "full sync never arrived");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(c0.get_int(&["WAIT", "1", "10000"]).await, 1);

    // Expire keys and immediately reuse with INCR and LPUSH.
    c0.ok(&["SET", "exp_ctr", "41", "PX", "120"]).await;
    c0.ok(&["SET", "exp_list", "not_a_list", "PX", "120"]).await;
    tokio::time::sleep(Duration::from_millis(220)).await;
    assert_eq!(c0.get_int(&["INCR", "exp_ctr"]).await, 1);
    assert_eq!(c0.get_int(&["LPUSH", "exp_list", "elem"]).await, 1);

    assert_eq!(c0.get_int(&["WAIT", "1", "10000"]).await, 1);
    assert_eq!(c1.get_bulk(&["GET", "exp_ctr"]).await, Some("1".into()));
    assert_eq!(
        c1.cmd(&["LRANGE", "exp_list", "0", "-1"]).await,
        Frame::Array(vec![Frame::Bulk(bytes::Bytes::from_static(b"elem"))])
    );
}
