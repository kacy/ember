use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use ember_cluster::{
    key_slot, ClusterNode, ClusterState, Election, GossipConfig, GossipEvent, GossipMessage,
    NodeId, NodeRole, PeerRole, SlotRange, DEFAULT_BUS_PORT_OFFSET, MAX_CONFIG_EPOCH,
};
use ember_protocol::{Command, Frame};

use super::failover::{FailoverMode, MAX_VOTE_EPOCH_AHEAD};
use super::gossip::PostAction;
use super::{ClusterCoordinator, ElectionAttempt, SlotCheck, FORGET_BAN_DURATION};

/// Creates a test coordinator with a single node that owns no slots.
fn test_coordinator() -> ClusterCoordinator {
    let local_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let config = GossipConfig::default();
    ClusterCoordinator::new(local_id, addr, config, false, None, None).unwrap()
}

/// Creates a test coordinator bootstrapped with all 16384 slots.
fn test_coordinator_bootstrapped() -> ClusterCoordinator {
    let local_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let config = GossipConfig::default();
    ClusterCoordinator::new(local_id, addr, config, true, None, None).unwrap()
}

fn get(key: &str) -> Command {
    Command::Get { key: key.into() }
}

fn set(key: &str) -> Command {
    Command::Set {
        key: key.into(),
        value: Bytes::from_static(b"v"),
        expire: None,
        nx: false,
        xx: false,
    }
}

#[test]
fn new_rejects_port_overflow() {
    // port 65000 + offset 2000 = 67000, which overflows u16 (max 65535)
    let local_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:65000".parse().unwrap();
    let config = GossipConfig {
        gossip_port_offset: 2000,
        ..GossipConfig::default()
    };
    let result = ClusterCoordinator::new(local_id, addr, config, false, None, None);
    assert!(result.is_err(), "expected port overflow error");
}

#[test]
fn setslot_importing_valid() {
    let coord = test_coordinator();
    let source = add_primary(&coord, false);
    let resp = coord.cluster_setslot_importing(100, &source.to_string());
    assert!(matches!(resp, Frame::Simple(_)));
}

#[test]
fn setslot_importing_invalid_slot() {
    let coord = test_coordinator();
    let source = add_primary(&coord, false);
    let resp = coord.cluster_setslot_importing(16384, &source.to_string());
    assert!(matches!(resp, Frame::Error(_)));
}

#[test]
fn setslot_importing_self_rejected() {
    let coord = test_coordinator();
    let resp = coord.cluster_setslot_importing(100, &coord.local_id.to_string());
    match resp {
        Frame::Error(msg) => assert!(msg.contains("can't import from myself")),
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn setslot_importing_idempotent_same_source_rejects_different_source() {
    let coord = test_coordinator();
    let source = add_primary(&coord, false);
    let other_source = add_primary(&coord, false);
    let id_str = source.to_string();

    assert_eq!(
        coord.cluster_setslot_importing(100, &id_str),
        Frame::Simple("OK".into())
    );
    // Same (slot, source) is idempotent.
    assert_eq!(
        coord.cluster_setslot_importing(100, &id_str),
        Frame::Simple("OK".into())
    );
    // Different source for the same slot must be rejected.
    let resp = coord.cluster_setslot_importing(100, &other_source.to_string());
    assert!(matches!(resp, Frame::Error(_)));
}

#[test]
fn setslot_migrating_valid() {
    let coord = test_coordinator_bootstrapped();
    let target = add_primary(&coord, false);
    let resp = coord.cluster_setslot_migrating(0, &target.to_string());
    assert!(matches!(resp, Frame::Simple(_)));
}

#[test]
fn setslot_migrating_not_owner() {
    let coord = test_coordinator(); // no slots owned
    let target = add_primary(&coord, false);
    let resp = coord.cluster_setslot_migrating(100, &target.to_string());
    match resp {
        Frame::Error(msg) => assert!(msg.contains("not the owner")),
        other => panic!("expected error, got {other:?}"),
    }
}

#[test]
fn setslot_migrating_self_rejected() {
    let coord = test_coordinator_bootstrapped();
    let resp = coord.cluster_setslot_migrating(0, &coord.local_id.to_string());
    match resp {
        Frame::Error(msg) => assert!(msg.contains("can't migrate to myself")),
        other => panic!("expected error, got {other:?}"),
    }
}

#[tokio::test]
async fn setslot_node_assigns_slot() {
    let coord = test_coordinator();
    let target = NodeId::new();

    // add the target node to cluster state
    {
        let mut state = coord.write_state();
        let node = ClusterNode::new_primary(target, "127.0.0.1:6380".parse().unwrap());
        state.add_node(node);
    }

    let resp = coord.cluster_setslot_node(100, &target.to_string()).await;
    assert!(matches!(resp, Frame::Simple(_)));

    // verify the slot is now owned by the target
    let state = coord.read_state();
    assert_eq!(state.slot_map.owner(100), Some(target));
}

#[tokio::test]
async fn setslot_node_completes_migration() {
    let coord = test_coordinator_bootstrapped();
    let target = NodeId::new();

    // add target to state first (required by SETSLOT MIGRATING)
    {
        let mut state = coord.write_state();
        let node = ClusterNode::new_primary(target, "127.0.0.1:6380".parse().unwrap());
        state.add_node(node);
    }

    // start a migration
    assert_eq!(
        coord.cluster_setslot_migrating(0, &target.to_string()),
        Frame::Simple("OK".into())
    );

    // complete with NODE — should clean up migration state
    let resp = coord.cluster_setslot_node(0, &target.to_string()).await;
    assert!(matches!(resp, Frame::Simple(_)));

    // migration should be cleaned up
    assert!(!coord.read_migration().is_migrating(0));
}

#[test]
fn setslot_stable_aborts_migration() {
    let coord = test_coordinator();
    let source = add_primary(&coord, false);
    assert_eq!(
        coord.cluster_setslot_importing(100, &source.to_string()),
        Frame::Simple("OK".into())
    );

    let resp = coord.cluster_setslot_stable(100);
    assert!(matches!(resp, Frame::Simple(_)));

    // migration should be cleaned up
    assert!(!coord.read_migration().is_importing(100));
}

#[test]
fn setslot_stable_noop_when_no_migration() {
    let coord = test_coordinator();
    // should succeed even with no active migration
    let resp = coord.cluster_setslot_stable(100);
    assert!(matches!(resp, Frame::Simple(_)));
}

#[tokio::test]
async fn addslots_queues_gossip_update() {
    let coord = test_coordinator();

    let resp = coord.cluster_addslots(&[0, 1, 2]).await;
    assert!(matches!(resp, Frame::Simple(_)));

    // verify state has the slots assigned
    let state = coord.read_state();
    assert_eq!(state.slot_map.owner(0), Some(coord.local_id));
    assert_eq!(state.slot_map.owner(1), Some(coord.local_id));
    assert_eq!(state.slot_map.owner(2), Some(coord.local_id));
    // slot 3 should still be unassigned
    assert_eq!(state.slot_map.owner(3), None);
}

#[tokio::test]
async fn delslots_queues_gossip_update() {
    let coord = test_coordinator_bootstrapped();

    let resp = coord.cluster_delslots(&[0, 1]).await;
    assert!(matches!(resp, Frame::Simple(_)));

    let state = coord.read_state();
    assert_eq!(state.slot_map.owner(0), None);
    assert_eq!(state.slot_map.owner(1), None);
    // slot 2 should still be owned
    assert_eq!(state.slot_map.owner(2), Some(coord.local_id));
}

// -- check_command tests --

#[test]
fn check_slot_owned_no_migration() {
    let coord = test_coordinator_bootstrapped();
    // "foo" hashes to some slot — we own all slots
    let result = coord.check_command(&get("foo"), false);
    assert_eq!(result, SlotCheck::Local);
}

#[test]
fn a_migrating_slot_asks_for_keys_that_are_gone() {
    let coord = test_coordinator_bootstrapped();
    let target = NodeId::new();

    // add target node
    {
        let mut state = coord.write_state();
        let node = ClusterNode::new_primary(target, "127.0.0.1:6380".parse().unwrap());
        state.add_node(node);
    }

    // "foo" hashes to slot 12182
    let slot = key_slot(b"foo");

    // start migrating the slot
    coord.cluster_setslot_migrating(slot, &target.to_string());

    // the connection serves the keys still here and sends the client to
    // the target for the rest
    let result = coord.check_command(&get("foo"), false);
    assert_eq!(
        result,
        SlotCheck::AskIfMissing {
            slot,
            addr: "127.0.0.1:6380".into()
        }
    );
}

#[test]
fn a_migrating_slot_with_an_unknown_target_is_served_here() {
    let coord = test_coordinator_bootstrapped();
    let target = add_primary(&coord, false);

    let slot = key_slot(b"foo");
    assert_eq!(
        coord.cluster_setslot_migrating(slot, &target.to_string()),
        Frame::Simple("OK".into())
    );
    // Simulate the target disappearing from cluster state after migration started.
    coord.write_state().remove_node(target);

    // there is nowhere to send the client anymore
    let result = coord.check_command(&get("foo"), false);
    assert_eq!(result, SlotCheck::Local);
}

#[test]
fn check_slot_importing_with_asking() {
    let coord = test_coordinator();
    let source = add_primary(&coord, false);

    let slot = key_slot(b"foo");
    assert_eq!(
        coord.cluster_setslot_importing(slot, &source.to_string()),
        Frame::Simple("OK".into())
    );

    // with asking=true, should allow local access
    let result = coord.check_command(&get("foo"), true);
    assert_eq!(result, SlotCheck::Local);
}

#[test]
fn check_slot_importing_without_asking() {
    let coord = test_coordinator();
    let source = NodeId::new();

    // add source node so MOVED has somewhere to point
    {
        let mut state = coord.write_state();
        let node = ClusterNode::new_primary(source, "127.0.0.1:6381".parse().unwrap());
        state.add_node(node);
    }

    let slot = key_slot(b"foo");

    // assign the slot to the source node first
    {
        let mut state = coord.write_state();
        state.slot_map.assign(slot, source);
    }

    coord.cluster_setslot_importing(slot, &source.to_string());

    // without asking, should return MOVED to the owner
    let result = coord.check_command(&get("foo"), false);
    match result {
        SlotCheck::Reply(Frame::Error(msg)) => {
            assert!(msg.starts_with("MOVED"), "expected MOVED, got: {msg}");
        }
        other => panic!("expected MOVED error, got {other:?}"),
    }
}

#[test]
fn check_slot_unassigned_returns_clusterdown() {
    let coord = test_coordinator(); // no slots assigned
    let result = coord.check_command(&get("foo"), false);
    match result {
        SlotCheck::Reply(Frame::Error(msg)) => {
            assert!(
                msg.contains("CLUSTERDOWN"),
                "expected CLUSTERDOWN, got: {msg}"
            );
        }
        other => panic!("expected CLUSTERDOWN error, got {other:?}"),
    }
}

#[tokio::test]
async fn save_config_writes_readable_file() {
    let dir = tempfile::tempdir().unwrap();
    let local_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let config = GossipConfig::default();
    let coord = ClusterCoordinator::new(
        local_id,
        addr,
        config,
        true,
        Some(dir.path().to_path_buf()),
        None,
    )
    .unwrap();

    coord.save_config().await.unwrap();

    let content = std::fs::read_to_string(dir.path().join("nodes.conf")).unwrap();
    let (restored, _) = ClusterState::from_nodes_conf(&content).unwrap();

    assert_eq!(restored.local_id, local_id);
    assert!(restored.owns_slot(0));
    assert!(restored.owns_slot(16383));
}

#[tokio::test]
async fn from_config_restores_coordinator() {
    let dir = tempfile::tempdir().unwrap();
    let local_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let config = GossipConfig::default();
    let coord = ClusterCoordinator::new(
        local_id,
        addr,
        config.clone(),
        true,
        Some(dir.path().to_path_buf()),
        None,
    )
    .unwrap();

    coord.save_config().await.unwrap();

    let content = std::fs::read_to_string(dir.path().join("nodes.conf")).unwrap();
    let restored_coord =
        ClusterCoordinator::from_config(&content, addr, config, dir.path().to_path_buf(), None)
            .unwrap();

    assert_eq!(restored_coord.local_id, local_id);

    // verify slots are intact
    let state = restored_coord.read_state();
    assert!(state.owns_slot(0));
    assert!(state.owns_slot(16383));
}

// -- cluster_replicate --

#[tokio::test]
async fn cluster_replicate_self_rejected() {
    let coord = test_coordinator();
    let resp = coord.cluster_replicate(&coord.local_id.to_string()).await;
    match resp {
        Frame::Error(msg) => assert!(msg.contains("Cannot replicate self")),
        other => panic!("expected error, got {other:?}"),
    }
}

#[tokio::test]
async fn cluster_replicate_invalid_id_rejected() {
    let coord = test_coordinator();
    let resp = coord.cluster_replicate("not-a-uuid").await;
    match resp {
        Frame::Error(msg) => assert!(msg.contains("Invalid node ID")),
        other => panic!("expected error, got {other:?}"),
    }
}

#[tokio::test]
async fn cluster_replicate_unknown_node_rejected() {
    let coord = test_coordinator();
    let unknown = NodeId::new();
    let resp = coord.cluster_replicate(&unknown.to_string()).await;
    match resp {
        Frame::Error(msg) => assert!(msg.contains("Unknown node ID")),
        other => panic!("expected error, got {other:?}"),
    }
}

#[tokio::test]
async fn cluster_replicate_updates_state() {
    let coord = test_coordinator();
    let primary_id = NodeId::new();

    // add a primary node to replicate from
    {
        let mut state = coord.write_state();
        let primary = ClusterNode::new_primary(primary_id, "127.0.0.1:6380".parse().unwrap());
        state.add_node(primary);
    }

    let resp = coord.cluster_replicate(&primary_id.to_string()).await;
    assert!(
        matches!(resp, Frame::Simple(_)),
        "expected OK, got {resp:?}"
    );

    // local node should now be a replica
    assert!(
        coord.is_replica(),
        "node should be a replica after REPLICATE"
    );
    assert_eq!(coord.replicates(), Some(primary_id));

    // local node's replicates field should point to primary and appear in replicas_of
    let state = coord.read_state();
    let local = state.nodes.get(&coord.local_id).unwrap();
    assert_eq!(local.replicates, Some(primary_id));
    assert!(state
        .replicas_of(primary_id)
        .any(|r| r.id == coord.local_id));
}

#[tokio::test]
async fn a_replica_sends_writes_to_its_primary_and_serves_reads() {
    let coord = test_coordinator();
    let primary_id = NodeId::new();
    {
        let mut state = coord.write_state();
        let primary = ClusterNode::new_primary(primary_id, "127.0.0.1:6380".parse().unwrap());
        state.add_node(primary);
        state.slot_map.assign(key_slot(b"foo"), primary_id);
    }
    coord.cluster_replicate(&primary_id.to_string()).await;

    let slot = key_slot(b"foo");
    assert_eq!(
        coord.check_command(&set("foo"), false),
        SlotCheck::Reply(Frame::Error(format!("MOVED {slot} 127.0.0.1:6380")))
    );
    assert_eq!(coord.check_command(&get("foo"), false), SlotCheck::Local);
}

#[tokio::test]
async fn a_replica_sends_reads_of_other_primaries_slots_to_them() {
    let coord = test_coordinator();
    let (mine, other) = (NodeId::new(), NodeId::new());
    {
        let mut state = coord.write_state();
        state.add_node(ClusterNode::new_primary(
            mine,
            "127.0.0.1:6380".parse().unwrap(),
        ));
        state.add_node(ClusterNode::new_primary(
            other,
            "127.0.0.1:6381".parse().unwrap(),
        ));
        state.slot_map.assign(key_slot(b"foo"), mine);
        state.slot_map.assign(key_slot(b"bar"), other);
    }
    coord.cluster_replicate(&mine.to_string()).await;

    assert_eq!(coord.check_command(&get("foo"), false), SlotCheck::Local);
    let slot = key_slot(b"bar");
    assert_eq!(
        coord.check_command(&get("bar"), false),
        SlotCheck::Reply(Frame::Error(format!("MOVED {slot} 127.0.0.1:6381")))
    );
}

#[tokio::test]
async fn a_node_with_slots_cannot_become_a_replica() {
    let coord = test_coordinator_bootstrapped();
    let primary = add_primary(&coord, false);
    let reply = coord.cluster_replicate(&primary.to_string()).await;
    assert!(matches!(reply, Frame::Error(ref e) if e.contains("without assigned slots")));
    assert!(!coord.is_replica());
}

#[tokio::test]
async fn forget_drops_the_node_its_slots_and_its_gossip_entry() {
    let coord = test_coordinator_bootstrapped();
    let other = add_primary(&coord, false);
    coord
        .lock_gossip()
        .add_seed(other, "127.0.0.1:17000".parse().unwrap());

    assert_eq!(
        coord.cluster_forget(&other.to_string()).await,
        Frame::Simple("OK".into())
    );
    let state = coord.read_state();
    assert!(!state.nodes.contains_key(&other));
    assert!(state.slot_map.slots_for_node(other).is_empty());
    drop(state);
    assert!(coord.lock_gossip().members().all(|m| m.id != other));
}

#[tokio::test]
async fn setslot_node_needs_a_known_primary() {
    let coord = test_coordinator_bootstrapped();
    let reply = coord
        .cluster_setslot_node(0, &NodeId::new().to_string())
        .await;
    assert!(matches!(reply, Frame::Error(ref e) if e.contains("don't know")));
    let primary = add_primary(&coord, false);
    let replica = add_replica(&coord, primary);
    let reply = coord.cluster_setslot_node(0, &replica.to_string()).await;
    assert!(matches!(reply, Frame::Error(ref e) if e.contains("not a master")));
}

#[test]
fn is_replica_returns_false_initially() {
    let coord = test_coordinator();
    assert!(!coord.is_replica(), "new coordinator should be a primary");
    assert_eq!(coord.get_role(), NodeRole::Primary);
    assert_eq!(coord.replicates(), None);
}

#[tokio::test]
async fn failover_rejected_on_primary() {
    let coord = test_coordinator_bootstrapped();
    let result = coord.cluster_failover(FailoverMode::Default).await;
    match result {
        Frame::Error(msg) => assert!(
            msg.contains("replica"),
            "expected replica error, got: {msg}"
        ),
        other => panic!("expected error frame, got {other:?}"),
    }
}

#[tokio::test]
async fn failover_takeover_promotes_replica() {
    let primary_id = NodeId::new();
    let replica_id = NodeId::new();
    let replica_addr: SocketAddr = "127.0.0.1:6380".parse().unwrap();
    let replica_coord = ClusterCoordinator::new(
        replica_id,
        replica_addr,
        GossipConfig::default(),
        false,
        None,
        None,
    )
    .unwrap();

    // Set up replica's topology: primary owns all 16384 slots, local node replicates it.
    {
        let mut state = replica_coord.write_state();
        let mut primary = ClusterNode::new_primary(primary_id, "127.0.0.1:6379".parse().unwrap());
        primary.slots = vec![SlotRange::new(0, 16383)];
        state.add_node(primary);
        if let Some(local) = state.nodes.get_mut(&replica_id) {
            local.role = NodeRole::Replica;
            local.replicates = Some(primary_id);
        }
        state
            .slot_map
            .assign_range(SlotRange::new(0, 16383), primary_id);
    }

    let result = replica_coord.cluster_failover(FailoverMode::Takeover).await;
    assert!(
        matches!(result, Frame::Simple(_)),
        "expected OK, got {result:?}"
    );

    assert!(
        !replica_coord.is_replica(),
        "after TAKEOVER, node should be primary"
    );

    let state = replica_coord.read_state();
    for slot in 0..16384u16 {
        assert_eq!(state.slot_map.owner(slot), Some(replica_id));
    }
}

// -- automatic failover --

/// Adds a primary to `coord`'s view, marked failed or healthy. It gets a
/// slot of its own, since only primaries serving slots vote and count
/// toward a quorum.
fn add_primary(coord: &ClusterCoordinator, failed: bool) -> NodeId {
    let id = NodeId::new();
    let mut state = coord.write_state();
    let mut node = ClusterNode::new_primary(id, "127.0.0.1:7000".parse().unwrap());
    node.flags.fail = failed;
    state.add_node(node);
    let slot = 16383 - state.nodes.len() as u16;
    state.slot_map.assign(slot, id);
    state.rebuild_slot_lists();
    id
}

/// Adds a replica of `primary` to `coord`'s view.
fn add_replica(coord: &ClusterCoordinator, primary: NodeId) -> NodeId {
    let id = NodeId::new();
    let node = ClusterNode::new_replica(
        id,
        "127.0.0.1:7100".parse().unwrap(),
        primary,
        DEFAULT_BUS_PORT_OFFSET,
    );
    coord.write_state().add_node(node);
    id
}

fn takes_writes(coord: &ClusterCoordinator) -> bool {
    coord.check_command(&set("foo"), false) == SlotCheck::Local
}

#[test]
fn a_primary_takes_writes_only_while_it_reaches_a_majority() {
    let coord = test_coordinator_bootstrapped();
    assert!(takes_writes(&coord), "alone");

    let a = add_primary(&coord, false);
    let b = add_primary(&coord, false);
    assert!(takes_writes(&coord));

    // cut off from both others: 1 of 3 is no majority
    for id in [a, b] {
        coord.write_state().nodes.get_mut(&id).unwrap().flags.pfail = true;
    }
    assert!(!takes_writes(&coord));

    // one back: 2 of 3
    coord.write_state().nodes.get_mut(&a).unwrap().flags.pfail = false;
    assert!(takes_writes(&coord));
}

#[tokio::test]
async fn a_primary_votes_for_one_replica_of_a_failed_primary() {
    // two replicas of the same failed primary ask in different epochs. the
    // second must not win too, or both would serve the slots
    let coord = test_coordinator_bootstrapped();
    let failed = add_primary(&coord, true);
    let first = add_replica(&coord, failed);
    let second = add_replica(&coord, failed);

    coord.handle_vote_request(first, failed, 1, 100).await;
    assert_eq!(coord.read_state().last_vote_epoch, 1);
    coord.handle_vote_request(second, failed, 2, 100).await;
    assert_eq!(coord.read_state().last_vote_epoch, 1);

    // the first replica can ask again after a round without a quorum
    coord.handle_vote_request(first, failed, 3, 100).await;
    assert_eq!(coord.read_state().last_vote_epoch, 3);

    // another failed primary is a separate failover
    let other = add_primary(&coord, true);
    let replica = add_replica(&coord, other);
    coord.handle_vote_request(replica, other, 4, 100).await;
    assert_eq!(coord.read_state().last_vote_epoch, 4);
}

#[tokio::test]
async fn primary_grants_vote_once_per_epoch() {
    // A primary should grant a vote for a given epoch exactly once.
    let coord = test_coordinator_bootstrapped();
    let failed = add_primary(&coord, true);
    let candidate = add_replica(&coord, failed);

    // first request for epoch 5 should be granted
    coord.handle_vote_request(candidate, failed, 5, 100).await;
    assert_eq!(
        coord.read_state().last_vote_epoch,
        5,
        "last_vote_epoch should be 5 after granting"
    );

    // second request for epoch 5 should be ignored
    let prev_epoch = coord.read_state().last_vote_epoch;
    coord.handle_vote_request(candidate, failed, 5, 100).await;
    assert_eq!(
        coord.read_state().last_vote_epoch,
        prev_epoch,
        "epoch should not change on duplicate request"
    );
}

#[tokio::test]
async fn primary_does_not_vote_far_past_the_current_epoch() {
    let coord = test_coordinator_bootstrapped();
    let failed = add_primary(&coord, true);
    let candidate = add_replica(&coord, failed);

    coord
        .handle_vote_request(candidate, failed, 1 + MAX_VOTE_EPOCH_AHEAD + 1, 100)
        .await;
    assert_eq!(coord.read_state().last_vote_epoch, 0);
}

#[tokio::test]
async fn only_known_replicas_of_a_failed_primary_get_votes() {
    let coord = test_coordinator_bootstrapped();
    let failed = add_primary(&coord, true);
    let other = add_primary(&coord, false);

    // an unknown node, and a replica of another primary
    coord
        .handle_vote_request(NodeId::new(), failed, 1, 100)
        .await;
    let wrong = add_replica(&coord, other);
    coord.handle_vote_request(wrong, failed, 2, 100).await;
    assert_eq!(coord.read_state().last_vote_epoch, 0);

    // a suspected primary isn't failed yet
    let suspect = add_primary(&coord, false);
    coord
        .write_state()
        .nodes
        .get_mut(&suspect)
        .unwrap()
        .flags
        .pfail = true;
    let candidate = add_replica(&coord, suspect);
    coord.handle_vote_request(candidate, suspect, 3, 100).await;
    assert_eq!(coord.read_state().last_vote_epoch, 0);
}

#[test]
fn a_replaced_primary_without_slots_does_not_count_toward_the_quorum() {
    // three primaries, then one fails and its replica takes its slots
    let coord = test_coordinator_bootstrapped();
    let failed = add_primary(&coord, true);
    let other = add_primary(&coord, false);
    let replica = add_replica(&coord, failed);

    // as a peer sees it: the replica becomes a primary and claims the
    // failed primary's slots at a newer epoch, while nothing tells this
    // node that the failed primary was demoted
    {
        let mut state = coord.write_state();
        let slots = state.slot_map.slots_for_node(failed);
        let node = state.nodes.get_mut(&replica).unwrap();
        node.role = NodeRole::Primary;
        node.replicates = None;
        state.apply_slot_claim(replica, &slots, 10);
    }

    // 3 slot-owning primaries remain. losing one more still leaves 2 of 3
    coord
        .write_state()
        .nodes
        .get_mut(&other)
        .unwrap()
        .flags
        .pfail = true;
    assert!(takes_writes(&coord));
}

#[tokio::test]
async fn primary_does_not_vote_to_replace_a_healthy_primary() {
    let coord = test_coordinator_bootstrapped();
    let healthy = add_primary(&coord, false);
    let candidate = add_replica(&coord, healthy);

    coord.handle_vote_request(candidate, healthy, 4, 100).await;
    assert_eq!(
        coord.read_state().last_vote_epoch,
        0,
        "a primary that looks healthy here must not be voted out"
    );
}

#[tokio::test]
async fn replica_does_not_grant_vote() {
    // Replicas must not vote in elections.
    let primary_id = NodeId::new();
    let replica_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6380".parse().unwrap();
    let coord =
        ClusterCoordinator::new(replica_id, addr, GossipConfig::default(), false, None, None)
            .unwrap();

    // set up coord as a replica
    {
        let mut state = coord.write_state();
        state.add_node(ClusterNode::new_primary(
            primary_id,
            "127.0.0.1:6379".parse().unwrap(),
        ));
        if let Some(n) = state.nodes.get_mut(&replica_id) {
            n.role = NodeRole::Replica;
            n.replicates = Some(primary_id);
        }
    }

    // replica should not update last_vote_epoch
    coord
        .handle_vote_request(NodeId::new(), primary_id, 3, 100)
        .await;
    assert_eq!(
        coord.read_state().last_vote_epoch,
        0,
        "replica must not grant votes"
    );
}

#[tokio::test]
async fn vote_granted_reaches_quorum_and_promotes() {
    // A replica that receives enough votes should promote itself.
    let primary_id = NodeId::new();
    let voter1 = NodeId::new();
    let voter2 = NodeId::new();
    let replica_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6381".parse().unwrap();
    let coord = Arc::new(
        ClusterCoordinator::new(replica_id, addr, GossipConfig::default(), false, None, None)
            .unwrap(),
    );

    // set up coord as a replica with two peers owning all slots
    {
        let mut state = coord.write_state();
        let mut primary_node =
            ClusterNode::new_primary(primary_id, "127.0.0.1:6379".parse().unwrap());
        primary_node.slots = vec![SlotRange::new(0, 16383)];
        primary_node.flags.fail = true; // mark as failed
        state.add_node(primary_node);
        state.add_node(ClusterNode::new_primary(
            voter1,
            "127.0.0.1:6382".parse().unwrap(),
        ));
        state.add_node(ClusterNode::new_primary(
            voter2,
            "127.0.0.1:6383".parse().unwrap(),
        ));
        state
            .slot_map
            .assign_range(SlotRange::new(0, 16383), primary_id);
        if let Some(n) = state.nodes.get_mut(&replica_id) {
            n.role = NodeRole::Replica;
            n.replicates = Some(primary_id);
        }
    }

    // seed election: epoch=1, 2 alive primaries (voter1, voter2), need 2 votes
    {
        let mut guard = coord.lock_election();
        *guard = Some(ElectionAttempt {
            inner: Election::new(1),
            voters: HashSet::from([voter1, voter2]),
        });
    }

    // first vote: not yet promoted (quorum of 3 primaries is 2)
    coord.handle_vote_granted(voter1, replica_id, 1).await;
    assert!(coord.is_replica(), "one vote must not reach quorum");
    assert!(
        !coord.lock_election().as_ref().unwrap().inner.is_promoted(),
        "election must not be marked promoted after one vote"
    );

    // second vote: quorum reached
    coord.handle_vote_granted(voter2, replica_id, 1).await;

    // after quorum the node should be primary
    assert!(
        !coord.is_replica(),
        "node should be primary after winning election"
    );
}

#[tokio::test]
async fn vote_granted_wrong_candidate_ignored() {
    let replica_id = NodeId::new();
    let other_candidate = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6384".parse().unwrap();
    let coord =
        ClusterCoordinator::new(replica_id, addr, GossipConfig::default(), false, None, None)
            .unwrap();

    {
        let mut guard = coord.lock_election();
        *guard = Some(ElectionAttempt {
            inner: Election::new(1),
            voters: HashSet::from([NodeId::new()]),
        });
    }

    // vote granted to a different candidate — should be ignored
    coord
        .handle_vote_granted(NodeId::new(), other_candidate, 1)
        .await;

    let guard = coord.lock_election();
    assert!(
        !guard.as_ref().unwrap().inner.is_promoted(),
        "vote for wrong candidate should not trigger promotion"
    );
}

// -- apply_gossip_event tests --

#[test]
fn member_joined_clamps_forged_epoch_and_still_applies_slots() {
    let coord = test_coordinator();
    let peer = NodeId::new();
    let peer_gossip_addr: SocketAddr = "127.0.0.1:16380".parse().unwrap();

    let outcome = coord.apply_gossip_event(GossipEvent::MemberJoined {
        node: peer,
        addr: peer_gossip_addr,
        slots: vec![SlotRange::new(0, 99)],
        config_epoch: u64::MAX,
    });
    assert!(outcome.needs_save);

    let state = coord.read_state();
    assert_eq!(state.slot_map.owner(0), Some(peer));
    assert_eq!(state.slot_map.owner(99), Some(peer));
    assert_eq!(state.nodes[&peer].config_epoch, MAX_CONFIG_EPOCH);
    assert_eq!(state.config_epoch, MAX_CONFIG_EPOCH);
}

#[test]
fn losing_last_slots_emits_follow_new_owner() {
    let coord = test_coordinator_bootstrapped();
    let replacement = NodeId::new();
    {
        let mut state = coord.write_state();
        state.add_node(ClusterNode::new_primary(
            replacement,
            "127.0.0.1:6380".parse().unwrap(),
        ));
    }

    let outcome = coord.apply_gossip_event(GossipEvent::SlotsChanged {
        node: replacement,
        slots: vec![SlotRange::new(0, 16383)],
        config_epoch: 10,
        authoritative_refutation: false,
    });
    assert!(outcome.needs_save);
    assert_eq!(outcome.post_action, PostAction::FollowNewOwner(replacement));
}

#[tokio::test]
async fn handle_vote_request_withholds_vote_when_save_fails() {
    // Point data_dir at a regular file so atomic writes to `nodes.conf` fail.
    let dir = tempfile::tempdir().unwrap();
    let not_a_dir = dir.path().join("blocked");
    std::fs::write(&not_a_dir, b"not a directory").unwrap();

    let local_id = NodeId::new();
    let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let coord = ClusterCoordinator::new(
        local_id,
        addr,
        GossipConfig::default(),
        true,
        Some(not_a_dir),
        None,
    )
    .unwrap();

    let failed = add_primary(&coord, true);
    let candidate = add_replica(&coord, failed);

    // Bind a local listener socket so we can verify no VoteGranted packet is sent.
    let candidate_sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let candidate_addr = candidate_sock.local_addr().unwrap();
    let local_sock = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let _ = coord.udp_socket.set(local_sock);
    coord.lock_gossip().add_seed(candidate, candidate_addr);

    coord.handle_vote_request(candidate, failed, 5, 100).await;

    let mut buf = [0u8; 256];
    let recv = tokio::time::timeout(
        std::time::Duration::from_millis(50),
        candidate_sock.recv_from(&mut buf),
    )
    .await;
    assert!(
        recv.is_err(),
        "vote must not be sent over UDP when persisting nodes.conf fails"
    );
}

// -- hardening tests (C-10, C-11, H-20, M-8, M-14) --

#[tokio::test]
async fn start_election_is_refused_while_syncing() {
    let coord = test_coordinator();
    let primary = add_primary(&coord, true);
    coord.cluster_replicate(&primary.to_string()).await;
    coord.repl_syncing.store(true, Ordering::Release);

    coord.start_election(primary).await;
    assert!(
        coord.lock_election().is_none(),
        "must not start an election while full resync is in progress"
    );
}

#[tokio::test]
async fn voter_declines_zero_offset_replica_when_live_sibling_has_higher_offset() {
    let coord = test_coordinator_bootstrapped();
    let failed = add_primary(&coord, true);
    let zero_replica = add_replica(&coord, failed);
    let caught_up = add_replica(&coord, failed);

    // Seed gossip with the caught-up sibling and feed a Ping advertising offset=500.
    let sibling_addr: SocketAddr = "127.0.0.1:17101".parse().unwrap();
    {
        let mut gossip = coord.lock_gossip();
        gossip.add_known_node(
            caught_up,
            sibling_addr,
            PeerRole::Replica(Some(failed)),
            Vec::new(),
            0,
        );
        gossip.handle_message(
            GossipMessage::Ping {
                seq: 1,
                sender: caught_up,
                repl_offset: 500,
                updates: Vec::new(),
            },
            sibling_addr,
        );
    }

    // Zero-offset candidate is declined while caught-up sibling is alive.
    coord.handle_vote_request(zero_replica, failed, 1, 0).await;
    assert_eq!(coord.read_state().last_vote_epoch, 0);

    // Caught-up candidate receives the vote.
    coord.handle_vote_request(caught_up, failed, 1, 500).await;
    assert_eq!(coord.read_state().last_vote_epoch, 1);
}

#[tokio::test]
async fn voter_rejects_vote_after_failed_primary_loses_all_slots() {
    let coord = test_coordinator_bootstrapped();
    let failed = add_primary(&coord, true);
    let first = add_replica(&coord, failed);
    let second = add_replica(&coord, failed);

    // First replica claims all slots of the failed primary at a newer epoch.
    {
        let mut state = coord.write_state();
        let slots = state.slot_map.slots_for_node(failed);
        state.apply_slot_claim(first, &slots, 10);
    }

    // Even if this voter never voted for `first`, `failed` now owns zero slots
    // so `second` must not receive a vote.
    coord.handle_vote_request(second, failed, 11, 200).await;
    assert_eq!(coord.read_state().last_vote_epoch, 0);
}

#[test]
fn sibling_replica_follows_new_primary_when_old_primary_loses_all_slots() {
    let coord = test_coordinator();
    let old_primary = NodeId::new();
    let winner = NodeId::new();
    {
        let mut state = coord.write_state();
        let mut old_node = ClusterNode::new_primary(old_primary, "127.0.0.1:6380".parse().unwrap());
        old_node.slots = vec![SlotRange::new(0, 16383)];
        state.add_node(old_node);
        state
            .slot_map
            .assign_range(SlotRange::new(0, 16383), old_primary);
        state.add_node(ClusterNode::new_replica(
            winner,
            "127.0.0.1:6381".parse().unwrap(),
            old_primary,
            DEFAULT_BUS_PORT_OFFSET,
        ));
        if let Some(local) = state.nodes.get_mut(&coord.local_id) {
            local.role = NodeRole::Replica;
            local.replicates = Some(old_primary);
        }
    }

    let outcome = coord.apply_gossip_event(GossipEvent::SlotsChanged {
        node: winner,
        slots: vec![SlotRange::new(0, 16383)],
        config_epoch: 10,
        authoritative_refutation: false,
    });
    assert!(outcome.needs_save);
    assert_eq!(outcome.post_action, PostAction::FollowNewOwner(winner));
    assert_eq!(coord.replicates(), Some(winner));
}

#[test]
fn sibling_replica_does_not_repoint_on_partial_slot_migration() {
    let coord = test_coordinator();
    let old_primary = NodeId::new();
    let other_primary = NodeId::new();
    {
        let mut state = coord.write_state();
        let mut old_node = ClusterNode::new_primary(old_primary, "127.0.0.1:6380".parse().unwrap());
        old_node.slots = vec![SlotRange::new(0, 100)];
        state.add_node(old_node);
        state
            .slot_map
            .assign_range(SlotRange::new(0, 100), old_primary);
        state.add_node(ClusterNode::new_primary(
            other_primary,
            "127.0.0.1:6381".parse().unwrap(),
        ));
        if let Some(local) = state.nodes.get_mut(&coord.local_id) {
            local.role = NodeRole::Replica;
            local.replicates = Some(old_primary);
        }
    }

    // Only slot 0 moves; old_primary still owns 1..=100.
    let outcome = coord.apply_gossip_event(GossipEvent::SlotsChanged {
        node: other_primary,
        slots: vec![SlotRange::single(0)],
        config_epoch: 5,
        authoritative_refutation: false,
    });
    assert!(outcome.needs_save);
    assert_eq!(outcome.post_action, PostAction::None);
    assert_eq!(coord.replicates(), Some(old_primary));
}

#[tokio::test]
async fn promotion_aborts_on_stale_epoch_and_awaits_replication_stop() {
    let primary_id = NodeId::new();
    let voter1 = NodeId::new();
    let voter2 = NodeId::new();
    let replica_id = NodeId::new();
    let coord = ClusterCoordinator::new(
        replica_id,
        "127.0.0.1:6381".parse().unwrap(),
        GossipConfig::default(),
        false,
        None,
        None,
    )
    .unwrap();

    {
        let mut state = coord.write_state();
        let mut primary = ClusterNode::new_primary(primary_id, "127.0.0.1:6379".parse().unwrap());
        primary.slots = vec![SlotRange::new(0, 16383)];
        primary.flags.fail = true;
        state.add_node(primary);
        state.add_node(ClusterNode::new_primary(
            voter1,
            "127.0.0.1:6382".parse().unwrap(),
        ));
        state.add_node(ClusterNode::new_primary(
            voter2,
            "127.0.0.1:6383".parse().unwrap(),
        ));
        state
            .slot_map
            .assign_range(SlotRange::new(0, 16383), primary_id);
        state.config_epoch = 10;
        if let Some(local) = state.nodes.get_mut(&replica_id) {
            local.role = NodeRole::Replica;
            local.replicates = Some(primary_id);
        }
    }

    // Election at stale epoch 5 must fail promotion rather than inventing a new epoch.
    {
        let mut guard = coord.lock_election();
        *guard = Some(ElectionAttempt {
            inner: Election::new(5),
            voters: HashSet::from([voter1, voter2]),
        });
    }
    coord.handle_vote_granted(voter1, replica_id, 5).await;
    coord.handle_vote_granted(voter2, replica_id, 5).await;
    assert!(
        coord.is_replica(),
        "stale election epoch must not promote replica"
    );
    assert_eq!(coord.read_state().config_epoch, 10);

    // Attach a dummy replication task and verify promotion stops and awaits it.
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let flag = DropFlag(Arc::clone(&dropped));
    let task = tokio::spawn(async move {
        let _flag = flag;
        std::future::pending::<()>().await;
    });
    *coord.lock_replication_task() = Some(task);

    {
        let mut guard = coord.lock_election();
        *guard = Some(ElectionAttempt {
            inner: Election::new(11),
            voters: HashSet::from([voter1, voter2]),
        });
    }
    coord.handle_vote_granted(voter1, replica_id, 11).await;
    coord.handle_vote_granted(voter2, replica_id, 11).await;
    assert!(!coord.is_replica(), "fresh election epoch should promote");
    assert!(
        dropped.load(Ordering::Acquire),
        "replication task must have been aborted and awaited before promotion finished"
    );
}

#[tokio::test]
async fn replica_cannot_addslots_or_delslots() {
    let coord = test_coordinator();
    let primary = add_primary(&coord, false);
    assert_eq!(
        coord.cluster_replicate(&primary.to_string()).await,
        Frame::Simple("OK".into())
    );

    assert_eq!(
        coord.cluster_addslots(&[0]).await,
        Frame::Error("ERR Can't change slots on a replica".into())
    );
    assert_eq!(
        coord.cluster_delslots(&[0]).await,
        Frame::Error("ERR Can't change slots on a replica".into())
    );
}

#[test]
fn setslot_importing_and_migrating_validate_peers_and_ownership() {
    let coord = test_coordinator_bootstrapped();
    let unknown = NodeId::new();
    let primary = add_primary(&coord, false);
    let replica = add_replica(&coord, primary);

    // IMPORTING: rejects unknown source
    assert!(matches!(
        coord.cluster_setslot_importing(0, &unknown.to_string()),
        Frame::Error(msg) if msg.contains("don't know")
    ));
    // IMPORTING: rejects slot already owned locally
    assert!(matches!(
        coord.cluster_setslot_importing(0, &primary.to_string()),
        Frame::Error(msg) if msg.contains("already the owner")
    ));

    // MIGRATING: rejects unknown target
    assert!(matches!(
        coord.cluster_setslot_migrating(0, &unknown.to_string()),
        Frame::Error(msg) if msg.contains("don't know")
    ));
    // MIGRATING: rejects replica target
    assert!(matches!(
        coord.cluster_setslot_migrating(0, &replica.to_string()),
        Frame::Error(msg) if msg.contains("not a master")
    ));
}

#[test]
fn migrate_command_exempt_from_ask_if_missing_and_all_keys_checked_in_flight() {
    let coord = test_coordinator_bootstrapped();
    let target = add_primary(&coord, false);

    // Both keys share hash tag `{tag}` so they hash to the same slot.
    let slot = key_slot(b"{tag}a");
    assert_eq!(slot, key_slot(b"{tag}b"));
    assert_eq!(
        coord.cluster_setslot_migrating(slot, &target.to_string()),
        Frame::Simple("OK".into())
    );

    // Normal command on a migrating slot gets AskIfMissing.
    assert!(matches!(
        coord.check_command(&get("{tag}a"), false),
        SlotCheck::AskIfMissing { slot: s, .. } if s == slot
    ));

    // MIGRATE on a migrating slot is exempt from AskIfMissing so missing/expired
    // keys reach the handler and return +NOKEY instead of -ASK.
    let migrate_cmd = Command::Migrate {
        host: "127.0.0.1".into(),
        port: 7000,
        key: "{tag}a".into(),
        db: 0,
        timeout_ms: 5000,
        copy: false,
        replace: false,
        auth: None,
    };
    assert_eq!(coord.check_command(&migrate_cmd, false), SlotCheck::Local);

    // Marking the SECOND key in a multi-key command as in-flight triggers TRYAGAIN.
    assert!(coord.begin_key_transfer(b"{tag}b"));
    let mget = Command::MGet {
        keys: vec!["{tag}a".into(), "{tag}b".into()],
    };
    assert!(matches!(
        coord.check_command(&mget, false),
        SlotCheck::Reply(Frame::Error(msg)) if msg.starts_with("TRYAGAIN")
    ));
    coord.end_key_transfer(b"{tag}b");
}

#[tokio::test]
async fn cluster_meet_accepts_ipv6_and_rolls_back_on_send_error() {
    // 1. Send failure (IPv4 socket trying to send to IPv6 address) rolls back
    //    both ClusterState and GossipEngine placeholders.
    let coord = test_coordinator();
    let v4_sock = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let _ = coord.udp_socket.set(v4_sock);

    let reply = coord.cluster_meet("::1", 6380).await;
    assert!(
        matches!(reply, Frame::Error(ref msg) if msg.contains("failed to send join")),
        "expected send failure error, got {reply:?}"
    );
    assert_eq!(
        coord.read_state().nodes.len(),
        1,
        "failed MEET must roll back handshake node from state"
    );
    assert_eq!(
        coord.lock_gossip().members().count(),
        0,
        "failed MEET must roll back seed member from gossip"
    );

    // 2. Bare IPv6 address (`::1`) parses cleanly and succeeds on an IPv6 socket.
    if let Ok(v6_sock) = tokio::net::UdpSocket::bind("[::1]:0").await {
        let local_id = NodeId::new();
        let coord_v6 = ClusterCoordinator::new(
            local_id,
            "[::1]:6379".parse().unwrap(),
            GossipConfig::default(),
            false,
            None,
            None,
        )
        .unwrap();
        let _ = coord_v6.udp_socket.set(Arc::new(v6_sock));

        let reply = coord_v6.cluster_meet("::1", 6380).await;
        assert_eq!(reply, Frame::Simple("OK".into()));
        let state = coord_v6.read_state();
        assert!(
            state
                .nodes
                .values()
                .any(|n| n.flags.handshake && n.addr == "[::1]:6380".parse().unwrap()),
            "expected IPv6 handshake node in cluster state"
        );
    }
}

#[tokio::test]
async fn cluster_forget_bans_rejoin_until_expiry() {
    let coord = test_coordinator_bootstrapped();
    let peer = add_primary(&coord, false);
    let peer_gossip_addr: SocketAddr = "127.0.0.1:17000".parse().unwrap();

    assert_eq!(
        coord.cluster_forget(&peer.to_string()).await,
        Frame::Simple("OK".into())
    );
    assert!(!coord.read_state().nodes.contains_key(&peer));

    // Re-announcement during the 60s ban window must be ignored and flagged for
    // removal from gossip.
    let outcome = coord.apply_gossip_event(GossipEvent::MemberJoined {
        node: peer,
        addr: peer_gossip_addr,
        slots: Vec::new(),
        config_epoch: 1,
    });
    assert!(!outcome.needs_save);
    assert_eq!(outcome.gossip_remove, Some(peer));
    assert!(!coord.read_state().nodes.contains_key(&peer));

    // Once the 60s ban expires, the peer may join again and stale entries are pruned.
    if let Some(expired) = Instant::now().checked_sub(FORGET_BAN_DURATION + Duration::from_secs(1))
    {
        coord.lock_forgotten().insert(peer, expired);
        let outcome = coord.apply_gossip_event(GossipEvent::MemberJoined {
            node: peer,
            addr: peer_gossip_addr,
            slots: Vec::new(),
            config_epoch: 1,
        });
        assert!(outcome.needs_save);
        assert!(coord.read_state().nodes.contains_key(&peer));
        assert!(coord.lock_forgotten().is_empty());
    }
}

#[test]
fn cluster_replicas_lists_replicas_and_validates_target() {
    let coord = test_coordinator_bootstrapped();
    let local_id = coord.local_id;

    // Primary with no replicas returns an empty array.
    assert_eq!(
        coord.cluster_replicas(&local_id.to_string()),
        Frame::Array(vec![])
    );

    // Invalid and unknown node IDs return errors.
    assert!(matches!(
        coord.cluster_replicas("not-a-uuid"),
        Frame::Error(msg) if msg.contains("Invalid node ID")
    ));
    assert!(matches!(
        coord.cluster_replicas(&NodeId::new().to_string()),
        Frame::Error(msg) if msg.contains("Unknown node ID")
    ));

    let r1 = add_replica(&coord, local_id);
    let r2 = add_replica(&coord, local_id);
    let other_primary = add_primary(&coord, false);
    let _other_replica = add_replica(&coord, other_primary);

    // Asking for replicas of a replica returns an error.
    assert!(matches!(
        coord.cluster_replicas(&r1.to_string()),
        Frame::Error(msg) if msg.contains("not a master")
    ));

    // Asking for replicas of the primary returns CLUSTER NODES lines for r1 and r2 only.
    let Frame::Array(entries) = coord.cluster_replicas(&local_id.to_string()) else {
        panic!("expected array frame");
    };
    assert_eq!(entries.len(), 2);
    let lines: Vec<String> = entries
        .into_iter()
        .map(|f| match f {
            Frame::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
            other => panic!("expected bulk frame, got {other:?}"),
        })
        .collect();
    assert!(lines.iter().any(|l| l.starts_with(&r1.to_string())
        && l.contains(" slave ")
        && l.contains(&local_id.to_string())));
    assert!(lines.iter().any(|l| l.starts_with(&r2.to_string())
        && l.contains(" slave ")
        && l.contains(&local_id.to_string())));
}

#[test]
fn slots_changed_authoritative_refutation_resets_forged_epoch_and_poisoned_slots() {
    let coord = test_coordinator();
    let peer = NodeId::new();
    {
        let mut state = coord.write_state();
        state.add_node(ClusterNode::new_primary(
            peer,
            "127.0.0.1:6380".parse().unwrap(),
        ));
    }

    // Forged claim gives `peer` slots 0..=99 at inflated epoch 500.
    let poisoned = coord.apply_gossip_event(GossipEvent::SlotsChanged {
        node: peer,
        slots: vec![SlotRange::new(0, 99)],
        config_epoch: 500,
        authoritative_refutation: false,
    });
    assert!(poisoned.needs_save);
    assert_eq!(coord.read_state().nodes[&peer].config_epoch, 500);
    assert_eq!(coord.read_state().slot_map.owner(0), Some(peer));

    // Peer's authoritative higher-incarnation refutation with lower true epoch 2 and empty slots.
    let refuted = coord.apply_gossip_event(GossipEvent::SlotsChanged {
        node: peer,
        slots: Vec::new(),
        config_epoch: 2,
        authoritative_refutation: true,
    });
    assert!(refuted.needs_save);
    let state = coord.read_state();
    assert_eq!(state.nodes[&peer].config_epoch, 2);
    assert_eq!(state.config_epoch, 2);
    assert_eq!(state.slot_map.owner(0), None);
    assert!(state.nodes[&peer].slots.is_empty());
}

#[test]
fn role_changed_to_replica_unassigns_slots_so_routing_never_moves_to_demoted_node() {
    let coord = test_coordinator();
    let peer = NodeId::new();
    let new_primary = NodeId::new();
    {
        let mut state = coord.write_state();
        let mut peer_node = ClusterNode::new_primary(peer, "127.0.0.1:6380".parse().unwrap());
        peer_node.slots = vec![SlotRange::new(0, 100)];
        state.add_node(peer_node);
        state.slot_map.assign_range(SlotRange::new(0, 100), peer);
        state.add_node(ClusterNode::new_primary(
            new_primary,
            "127.0.0.1:6381".parse().unwrap(),
        ));
    }

    let outcome = coord.apply_gossip_event(GossipEvent::RoleChanged {
        node: peer,
        role: PeerRole::Replica(Some(new_primary)),
    });
    assert!(outcome.needs_save);
    let state = coord.read_state();
    assert_eq!(state.nodes[&peer].role, NodeRole::Replica);
    assert_eq!(state.nodes[&peer].replicates, Some(new_primary));
    assert!(state.nodes[&peer].slots.is_empty());
    assert_eq!(state.slot_map.owner(0), None);
    assert_eq!(state.slot_map.owner(100), None);
}

#[tokio::test]
async fn cluster_failover_rejects_default_and_force_while_syncing_but_allows_takeover() {
    let primary_id = NodeId::new();
    let replica_id = NodeId::new();
    let coord = ClusterCoordinator::new(
        replica_id,
        "127.0.0.1:6380".parse().unwrap(),
        GossipConfig::default(),
        false,
        None,
        None,
    )
    .unwrap();
    {
        let mut state = coord.write_state();
        let mut primary = ClusterNode::new_primary(primary_id, "127.0.0.1:6379".parse().unwrap());
        primary.slots = vec![SlotRange::new(0, 16383)];
        state.add_node(primary);
        if let Some(local) = state.nodes.get_mut(&replica_id) {
            local.role = NodeRole::Replica;
            local.replicates = Some(primary_id);
        }
        state
            .slot_map
            .assign_range(SlotRange::new(0, 16383), primary_id);
    }
    coord.repl_syncing.store(true, Ordering::Release);

    for mode in [FailoverMode::Default, FailoverMode::Force] {
        let resp = coord.cluster_failover(mode).await;
        assert!(
            matches!(resp, Frame::Error(ref msg) if msg.contains("syncing")),
            "expected syncing rejection for {mode:?}, got {resp:?}"
        );
        assert!(coord.is_replica());
    }

    // Explicit TAKEOVER override still promotes.
    let resp = coord.cluster_failover(FailoverMode::Takeover).await;
    assert_eq!(resp, Frame::Simple("OK".into()));
    assert!(!coord.is_replica());
}
