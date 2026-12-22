use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use crate::message::{ElectionMessage, GossipMessage, MemberInfo, NodeUpdate, PeerRole};
use crate::{NodeId, SlotRange};

use super::dissemination::MAX_PIGGYBACK_BYTES;
use super::failure_detector::{PendingProbe, ProbeMode, RelayEntry, MAX_RELAYS};
use super::{
    GossipConfig, GossipEngine, GossipEvent, MemberState, MemberStatus, MAX_ACKS_PER_SEC,
    MAX_ELECTIONS_PER_SEC, MAX_INCARNATION, MAX_INCARNATION_JUMP, MAX_JOINS_PER_SEC,
    MAX_PINGS_PER_SEC, MAX_PING_REQS_PER_SEC, MAX_SLOTS_ANNOUNCE_PER_SEC,
};
use crate::{
    ClusterNode, ClusterState, NodeRole, DEFAULT_BUS_PORT_OFFSET, MAX_CLUSTER_NODES,
    MAX_CONFIG_EPOCH,
};

fn test_addr(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::new(127, 0, 0, 1), port))
}

fn engine(port: u16) -> GossipEngine {
    GossipEngine::new(NodeId::new(), test_addr(port), GossipConfig::default())
}

fn engine_with_config(port: u16, config: GossipConfig) -> GossipEngine {
    GossipEngine::new(NodeId::new(), test_addr(port), config)
}

fn register_direct_probe(g: &mut GossipEngine, seq: u64, target: NodeId, target_addr: SocketAddr) {
    g.pending_probes.insert(
        seq,
        PendingProbe {
            target,
            sent_at: Instant::now(),
            mode: ProbeMode::Direct { target_addr },
        },
    );
}

#[test]
fn engine_creation_and_add_seed() {
    let mut g = engine(6379);
    assert_eq!(g.alive_count(), 0);

    g.add_seed(NodeId::new(), test_addr(6380));
    assert_eq!(g.alive_count(), 1);
}

#[test]
fn handle_ping() {
    let mut g = engine(6379);
    let sender = NodeId::new();
    let msg = GossipMessage::Ping {
        seq: 1,
        repl_offset: 0,
        sender,
        updates: vec![],
    };

    let responses = g.handle_message(msg, test_addr(6380));
    assert_eq!(responses.len(), 1);
    assert!(matches!(responses[0].1, GossipMessage::Ack { .. }));
    assert_eq!(responses[0].0.port(), 6380);
    assert_eq!(g.alive_count(), 1);
}

#[test]
fn replica_rank_follows_reported_offsets() {
    let mut g = engine(7000);
    let primary = NodeId::new();
    for (port, repl_offset) in [(7001, 500), (7002, 100)] {
        let sender = NodeId::new();
        let ping = GossipMessage::Ping {
            seq: 1,
            sender,
            repl_offset,
            updates: vec![],
        };
        g.handle_message(ping, test_addr(port));
        g.members.get_mut(&sender).unwrap().role = PeerRole::Replica(Some(primary));
    }

    g.set_repl_offset(600);
    assert_eq!(g.replica_rank(primary), 0);
    g.set_repl_offset(300);
    assert_eq!(g.replica_rank(primary), 1);
    g.set_repl_offset(50);
    assert_eq!(g.replica_rank(primary), 2);
    // Replicas of another primary do not affect rank.
    assert_eq!(g.replica_rank(NodeId::new()), 0);
}

#[test]
fn ping_and_ack_carry_the_local_offset() {
    let mut g = engine(7000);
    g.set_repl_offset(42);
    g.add_seed(NodeId::new(), test_addr(7001));
    let pings = g.tick();
    assert!(matches!(
        pings[0].1,
        GossipMessage::Ping {
            repl_offset: 42,
            ..
        }
    ));

    let ping = GossipMessage::Ping {
        seq: 9,
        sender: NodeId::new(),
        repl_offset: 0,
        updates: vec![],
    };
    let acks = g.handle_message(ping, test_addr(7002));
    assert!(matches!(
        acks[0].1,
        GossipMessage::Ack {
            repl_offset: 42,
            ..
        }
    ));
}

#[test]
fn queued_update_rides_on_several_messages() {
    let mut a = engine(7000);
    let (b, c) = (NodeId::new(), NodeId::new());
    a.add_seed(b, test_addr(7001));
    a.add_seed(c, test_addr(7002));
    a.queue_update(NodeUpdate::Suspect {
        node: c,
        incarnation: 0,
    });

    // Three members: 2 bits of cluster size, so 6 messages carry the update.
    let carried = (0..10)
        .filter(|_| {
            a.collect_updates()
                .iter()
                .any(|u| matches!(u, NodeUpdate::Suspect { node, .. } if *node == c))
        })
        .count();
    assert_eq!(carried, 6);
}

#[test]
fn newer_update_replaces_a_queued_one_about_the_same_node() {
    let mut a = engine(7000);
    let b = NodeId::new();
    a.add_seed(b, test_addr(7001));
    a.queue_update(NodeUpdate::Suspect {
        node: b,
        incarnation: 0,
    });
    a.queue_update(NodeUpdate::Dead {
        node: b,
        incarnation: 0,
    });
    let updates = a.collect_updates();
    assert_eq!(updates.len(), 1);
    assert!(matches!(updates[0], NodeUpdate::Dead { .. }));
}

#[test]
fn ack_carries_the_responders_slot_claim() {
    let mut a = engine(7000);
    a.set_local_slots(vec![SlotRange::new(0, 99)], 3);
    let ping = GossipMessage::Ping {
        seq: 1,
        repl_offset: 0,
        sender: NodeId::new(),
        updates: vec![],
    };
    let replies = a.handle_message(ping, test_addr(7001));
    let GossipMessage::Ack { updates, .. } = &replies[0].1 else {
        panic!("expected an ack");
    };
    assert!(updates.iter().any(|u| matches!(
        u,
        NodeUpdate::SlotsChanged {
            config_epoch: 3,
            ..
        }
    )));
}

#[test]
fn a_node_declared_dead_refutes_it_once_reachable() {
    let mut a = engine(7000);
    let mut b = engine(7001);
    let (a_id, b_id) = (a.local_id(), b.local_id());
    a.add_seed(b_id, test_addr(7001));
    b.add_seed(a_id, test_addr(7000));
    a.members.get_mut(&b_id).unwrap().state = MemberStatus::Dead;

    // A still probes B and tells it that it is considered Dead.
    let probes = a.tick();
    let (to, ping) = probes
        .into_iter()
        .find(|(to, _)| *to == test_addr(7001))
        .expect("dead members are still probed");
    assert_eq!(to, test_addr(7001));
    let GossipMessage::Ping { updates, .. } = &ping else {
        panic!("expected a ping");
    };
    assert!(updates
        .iter()
        .any(|u| matches!(u, NodeUpdate::Dead { node, .. } if *node == b_id)));

    // B refutes with a higher incarnation in its Ack.
    let replies = b.handle_message(ping, test_addr(7000));
    assert_eq!(b.local_incarnation(), 1);
    for (_, reply) in replies {
        a.handle_message(reply, test_addr(7001));
    }
    assert_eq!(a.members[&b_id].state, MemberStatus::Alive);
    assert!(a
        .take_events()
        .contains(&GossipEvent::MemberAlive { node: b_id }));
}

#[test]
fn handle_join() {
    let mut g = engine(6379);
    let joiner = NodeId::new();
    let msg = GossipMessage::Join {
        sender: joiner,
        sender_addr: test_addr(6380),
    };

    let responses = g.handle_message(msg, test_addr(6380));
    assert_eq!(responses.len(), 1);
    assert!(matches!(responses[0].1, GossipMessage::Welcome { .. }));
    assert_eq!(g.alive_count(), 1);
}

#[test]
fn a_joiner_learns_peer_primaries_as_primaries() {
    let mut a = engine(7000);
    let mut c = engine(7002);
    let b_id = NodeId::new();
    a.handle_message(
        GossipMessage::Ping {
            seq: 1,
            repl_offset: 0,
            sender: b_id,
            updates: vec![],
        },
        test_addr(7001),
    );
    let welcomes = a.handle_message(c.create_join_message(), test_addr(7002));
    c.add_seed(NodeId::new(), test_addr(7000));
    for (_, welcome) in welcomes {
        c.handle_message(welcome, test_addr(7000));
    }
    assert!(c.members[&b_id].role.is_primary());
    assert!(!c.take_events().iter().any(|e| matches!(
        e,
        GossipEvent::RoleChanged { node, role } if *node == b_id && !role.is_primary()
    )));
}

#[test]
fn a_welcome_updates_a_known_member_with_newer_role_and_slots() {
    let mut c = engine(7002);
    let (a_id, b_id, p_id) = (NodeId::new(), NodeId::new(), NodeId::new());
    c.add_seed(a_id, test_addr(7000));
    c.add_seed(b_id, test_addr(7001));
    let b = MemberInfo {
        id: b_id,
        addr: test_addr(7001),
        incarnation: 3,
        role: PeerRole::Replica(Some(p_id)),
        config_epoch: 5,
        slots: vec![SlotRange::new(0, 9)],
    };
    c.handle_message(
        GossipMessage::Welcome {
            sender: a_id,
            members: vec![b],
        },
        test_addr(7000),
    );
    let member = &c.members[&b_id];
    assert_eq!(member.role, PeerRole::Replica(Some(p_id)));
    assert_eq!(member.config_epoch, 5);

    let events = c.take_events();
    assert!(events.contains(&GossipEvent::RoleChanged {
        node: b_id,
        role: PeerRole::Replica(Some(p_id)),
    }));
    assert!(events.contains(&GossipEvent::SlotsChanged {
        node: b_id,
        slots: vec![SlotRange::new(0, 9)],
        config_epoch: 5,
        authoritative_refutation: false,
    }));
}

#[test]
fn ping_reqs_past_the_relay_cap_are_dropped() {
    let mut a = engine(7000);
    let requester = NodeId::new();
    let target = NodeId::new();
    a.add_seed(target, test_addr(7009));

    // Pre-populate relay_pending to MAX_RELAYS - 1 so this test exercises the
    // in-flight relay cap independently of MAX_PING_REQS_PER_SEC.
    let now = Instant::now();
    for seq in 0..(MAX_RELAYS as u64 - 1) {
        a.relay_pending.insert(
            seq + 10_000,
            RelayEntry {
                requester: test_addr(7001),
                target,
                target_addr: test_addr(7009),
                original_seq: seq,
                sent_at: now,
            },
        );
    }

    let ping_req = |seq| GossipMessage::PingReq {
        seq,
        sender: requester,
        target,
        target_addr: test_addr(7009),
    };
    assert_eq!(a.handle_message(ping_req(1), test_addr(7001)).len(), 1);
    assert_eq!(a.relay_pending.len(), MAX_RELAYS);
    assert!(a.handle_message(ping_req(9999), test_addr(7001)).is_empty());
}

#[test]
fn joins_past_the_rate_limit_get_no_welcome() {
    let mut a = engine(7000);
    let join = || GossipMessage::Join {
        sender: NodeId::new(),
        sender_addr: test_addr(7001),
    };
    for _ in 0..MAX_JOINS_PER_SEC {
        assert!(!a.handle_message(join(), test_addr(7001)).is_empty());
    }
    assert!(a.handle_message(join(), test_addr(7001)).is_empty());
}

#[test]
fn piggybacked_updates_fit_the_byte_budget() {
    let mut a = engine(7000);
    let ranges: Vec<SlotRange> = (0..8192).map(|i| SlotRange::single(i * 2)).collect();
    for _ in 0..4 {
        a.queue_slots_update(NodeId::new(), 1, 1, ranges.clone());
    }
    let picked = a.collect_updates();
    let bytes: usize = picked.iter().map(NodeUpdate::encoded_len).sum();
    assert!(!picked.is_empty());
    assert!(bytes <= MAX_PIGGYBACK_BYTES, "{bytes} bytes");
}

#[test]
fn an_older_slot_claim_does_not_roll_back_a_newer_one() {
    let mut a = engine(7000);
    let b = NodeId::new();
    a.add_seed(b, test_addr(7001));
    let claim = |epoch, slots| NodeUpdate::SlotsChanged {
        node: b,
        incarnation: 1,
        config_epoch: epoch,
        slots,
    };
    a.apply_updates(vec![claim(5, vec![SlotRange::new(0, 99)])]);
    a.apply_updates(vec![claim(4, vec![SlotRange::new(0, 9)])]);
    assert_eq!(a.members[&b].slots, [SlotRange::new(0, 99)]);
    assert_eq!(a.members[&b].config_epoch, 5);
}

#[test]
fn an_alive_update_does_not_move_a_known_member() {
    let mut a = engine(7000);
    let b = NodeId::new();
    a.add_seed(b, test_addr(7001));
    a.apply_updates(vec![NodeUpdate::Alive {
        node: b,
        addr: test_addr(9999),
        incarnation: 5,
    }]);
    assert_eq!(a.members[&b].addr, test_addr(7001));
    assert_eq!(a.members[&b].incarnation, 5);
}

#[test]
fn a_known_node_keeps_its_saved_role() {
    let mut a = engine(7000);
    let (b_id, p_id) = (NodeId::new(), NodeId::new());
    a.add_known_node(
        b_id,
        test_addr(7001),
        PeerRole::Replica(Some(p_id)),
        vec![],
        2,
    );
    assert_eq!(a.members[&b_id].role, PeerRole::Replica(Some(p_id)));
}

#[test]
fn tick_with_and_without_members() {
    let mut g = engine(6379);
    assert!(g.tick().is_empty());

    g.add_seed(NodeId::new(), test_addr(6380));
    let messages = g.tick();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].0.port(), 6380);
    assert!(matches!(messages[0].1, GossipMessage::Ping { .. }));
}

#[test]
fn create_join_message() {
    let g = engine(6379);
    let id = g.local_id();
    assert_eq!(
        g.create_join_message(),
        GossipMessage::Join {
            sender: id,
            sender_addr: test_addr(6379),
        }
    );
}

#[test]
fn apply_slots_changed_updates_member() {
    let mut g = engine(6379);
    let remote = NodeId::new();
    g.add_seed(remote, test_addr(6380));

    let slots = vec![SlotRange::new(0, 5460)];
    let msg = GossipMessage::Ping {
        seq: 1,
        repl_offset: 0,
        sender: remote,
        updates: vec![NodeUpdate::SlotsChanged {
            node: remote,
            incarnation: 1,
            config_epoch: 1,
            slots: slots.clone(),
        }],
    };
    g.handle_message(msg, test_addr(6380));

    assert_eq!(g.members[&remote].slots, slots);
    assert_eq!(
        g.take_events(),
        vec![GossipEvent::SlotsChanged {
            node: remote,
            slots,
            config_epoch: 1,
            authoritative_refutation: false,
        }]
    );
}

#[test]
fn stale_slots_changed_ignored() {
    let mut g = engine(6379);
    let remote = NodeId::new();
    g.members.insert(
        remote,
        MemberState {
            id: remote,
            addr: test_addr(6380),
            incarnation: 5,
            state: MemberStatus::Alive,
            state_change: Instant::now(),
            role: PeerRole::Primary,
            slots: vec![SlotRange::new(0, 5460)],
            config_epoch: 0,
            repl_offset: 0,
        },
    );

    let msg = GossipMessage::Ping {
        seq: 1,
        repl_offset: 0,
        sender: remote,
        updates: vec![NodeUpdate::SlotsChanged {
            node: remote,
            incarnation: 3,
            config_epoch: 1,
            slots: vec![],
        }],
    };
    g.handle_message(msg, test_addr(6380));

    assert_eq!(g.members[&remote].slots.len(), 1);
    assert!(g.take_events().is_empty());
}

#[test]
fn welcome_includes_local_slots_and_role() {
    let mut g = engine(6379);
    let local = g.local_id();
    let primary = NodeId::new();
    g.set_local_slots(vec![SlotRange::new(0, 16383)], 1);
    g.queue_role_update(local, 1, PeerRole::Replica(Some(primary)));

    let msg = GossipMessage::Join {
        sender: NodeId::new(),
        sender_addr: test_addr(6380),
    };
    let responses = g.handle_message(msg, test_addr(6380));
    let GossipMessage::Welcome { members, .. } = &responses[0].1 else {
        panic!("expected Welcome");
    };
    let me = members.iter().find(|m| m.id == local).unwrap();
    assert_eq!(me.slots, vec![SlotRange::new(0, 16383)]);
    assert_eq!(me.role, PeerRole::Replica(Some(primary)));
}

#[test]
fn a_joiner_learns_replica_roles_from_the_welcome() {
    let mut g = engine(6379);
    let (sender, primary) = (NodeId::new(), NodeId::new());
    g.add_seed(NodeId::new(), test_addr(6380));
    let msg = GossipMessage::Welcome {
        sender,
        members: vec![MemberInfo {
            id: sender,
            addr: test_addr(6380),
            incarnation: 1,
            role: PeerRole::Replica(Some(primary)),
            config_epoch: 0,
            slots: vec![],
        }],
    };
    g.handle_message(msg, test_addr(6380));

    assert_eq!(g.members[&sender].role, PeerRole::Replica(Some(primary)));
    assert!(g.take_events().contains(&GossipEvent::RoleChanged {
        node: sender,
        role: PeerRole::Replica(Some(primary)),
    }));
}

#[test]
fn refuting_a_stale_death_claim_never_lowers_the_incarnation() {
    let mut g = engine(6379);
    let local = g.local_id();
    g.set_incarnation(10);

    let msg = GossipMessage::Ping {
        seq: 1,
        repl_offset: 0,
        sender: NodeId::new(),
        updates: vec![NodeUpdate::Dead {
            node: local,
            incarnation: 3,
        }],
    };
    g.handle_message(msg, test_addr(6380));
    assert!(g.local_incarnation() >= 10);
}

#[test]
fn bump_incarnation_is_capped_at_max_incarnation() {
    let mut g = engine(6379);
    g.set_incarnation(MAX_INCARNATION);
    assert_eq!(g.bump_incarnation(), MAX_INCARNATION);
}

#[test]
fn welcome_propagates_member_slots() {
    let mut g = engine(6379);
    let sender = NodeId::new();
    let member_id = NodeId::new();
    let slots = vec![SlotRange::new(0, 5460)];
    g.add_seed(NodeId::new(), test_addr(6380));

    let msg = GossipMessage::Welcome {
        sender,
        members: vec![MemberInfo {
            id: member_id,
            addr: test_addr(6381),
            incarnation: 1,
            role: PeerRole::Primary,
            config_epoch: 1,
            slots: slots.clone(),
        }],
    };
    g.handle_message(msg, test_addr(6380));

    assert_eq!(g.members[&member_id].slots, slots);
    assert!(g.take_events().contains(&GossipEvent::MemberJoined {
        node: member_id,
        addr: test_addr(6381),
        slots,
        config_epoch: 1,
    }));
}

#[test]
fn direct_ping_timeout_sends_pingreq_then_marks_suspect() {
    let config = GossipConfig {
        probe_timeout: Duration::from_millis(0),
        indirect_probes: 1,
        ..GossipConfig::default()
    };
    let mut g = engine_with_config(6379, config);
    g.add_seed(NodeId::new(), test_addr(6380));
    g.add_seed(NodeId::new(), test_addr(6381));

    // Tick 1: sends a direct Ping.
    assert!(!g.tick().is_empty());

    // Tick 2: direct probe times out -> sends PingReq and registers indirect probe.
    let messages = g.tick();
    assert!(
        messages
            .iter()
            .any(|(_, msg)| matches!(msg, GossipMessage::PingReq { .. })),
        "expected PingReq after direct probe timeout"
    );

    // Tick 3: indirect probe times out -> marks target Suspect.
    g.tick();
    assert!(
        g.members.values().any(|m| m.state == MemberStatus::Suspect),
        "expected at least one Suspect member"
    );
}

#[test]
fn pingreq_handler_forwards_and_relays_ack() {
    let mut g = engine(6379);
    let requester = NodeId::new();
    let requester_addr = test_addr(6380);
    let target = NodeId::new();
    let target_addr = test_addr(6381);
    g.add_seed(target, target_addr);

    let req = GossipMessage::PingReq {
        seq: 42,
        sender: requester,
        target,
        target_addr,
    };
    let responses = g.handle_message(req, requester_addr);
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].0, target_addr);
    let GossipMessage::Ping { seq: relay_seq, .. } = responses[0].1 else {
        panic!("expected Ping, got {:?}", responses[0].1);
    };
    assert_eq!(g.relay_pending.len(), 1);

    let ack = GossipMessage::Ack {
        seq: relay_seq,
        repl_offset: 0,
        sender: target,
        updates: vec![],
    };
    let forwarded = g.handle_message(ack, target_addr);
    assert_eq!(forwarded.len(), 1);
    assert_eq!(forwarded[0].0, requester_addr);
    assert!(matches!(forwarded[0].1, GossipMessage::Ack { seq: 42, .. }));
    assert!(g.relay_pending.is_empty());
}

#[test]
fn stale_relay_entries_cleaned_up() {
    let config = GossipConfig {
        probe_timeout: Duration::from_millis(0),
        ..GossipConfig::default()
    };
    let mut g = engine_with_config(6379, config);
    g.relay_pending.insert(
        999,
        RelayEntry {
            requester: test_addr(6380),
            target: NodeId::new(),
            target_addr: test_addr(6381),
            original_seq: 1,
            sent_at: Instant::now() - Duration::from_secs(10),
        },
    );

    g.tick();
    assert!(g.relay_pending.is_empty());
}

#[test]
fn apply_role_changed_updates_member() {
    let mut g = engine(6379);
    let remote = NodeId::new();
    let primary = NodeId::new();
    g.add_seed(remote, test_addr(6380));

    let msg = GossipMessage::Ping {
        seq: 1,
        repl_offset: 0,
        sender: remote,
        updates: vec![NodeUpdate::RoleChanged {
            node: remote,
            incarnation: 2,
            role: PeerRole::Replica(Some(primary)),
        }],
    };
    g.handle_message(msg, test_addr(6380));

    let member = &g.members[&remote];
    assert_eq!(member.role, PeerRole::Replica(Some(primary)));
    assert_eq!(member.incarnation, 2);
    assert!(g.take_events().contains(&GossipEvent::RoleChanged {
        node: remote,
        role: PeerRole::Replica(Some(primary)),
    }));
}

#[test]
fn stale_role_changed_ignored() {
    let mut g = engine(6379);
    let remote = NodeId::new();
    g.members.insert(
        remote,
        MemberState {
            id: remote,
            addr: test_addr(6380),
            incarnation: 10,
            state: MemberStatus::Alive,
            state_change: Instant::now(),
            role: PeerRole::Primary,
            slots: vec![],
            config_epoch: 0,
            repl_offset: 0,
        },
    );
    g.role_incarnations.insert(remote, 10);

    let msg = GossipMessage::Ping {
        seq: 1,
        repl_offset: 0,
        sender: remote,
        updates: vec![NodeUpdate::RoleChanged {
            node: remote,
            incarnation: 5,
            role: PeerRole::Replica(None),
        }],
    };
    g.handle_message(msg, test_addr(6380));

    assert_eq!(g.members[&remote].role, PeerRole::Primary);
    assert!(!g
        .take_events()
        .iter()
        .any(|e| matches!(e, GossipEvent::RoleChanged { .. })));
}

#[test]
fn incarnation_jump_bounds_enforced() {
    let mut g = engine(6379);
    let remote = NodeId::new();
    g.add_seed(remote, test_addr(6380));

    // Jump exceeding MAX_INCARNATION_JUMP is rejected.
    g.handle_message(
        GossipMessage::Ping {
            seq: 1,
            repl_offset: 0,
            sender: remote,
            updates: vec![NodeUpdate::Alive {
                node: remote,
                addr: test_addr(6380),
                incarnation: MAX_INCARNATION_JUMP + 1,
            }],
        },
        test_addr(6380),
    );
    assert_eq!(g.members[&remote].incarnation, 0);

    // Dead update far ahead is rejected.
    g.handle_message(
        GossipMessage::Ping {
            seq: 2,
            repl_offset: 0,
            sender: NodeId::new(),
            updates: vec![NodeUpdate::Dead {
                node: remote,
                incarnation: MAX_INCARNATION_JUMP + 1,
            }],
        },
        test_addr(6381),
    );
    assert_ne!(g.members[&remote].state, MemberStatus::Dead);

    // Jump exactly at MAX_INCARNATION_JUMP is accepted.
    g.handle_message(
        GossipMessage::Ping {
            seq: 3,
            repl_offset: 0,
            sender: remote,
            updates: vec![NodeUpdate::Alive {
                node: remote,
                addr: test_addr(6380),
                incarnation: MAX_INCARNATION_JUMP,
            }],
        },
        test_addr(6380),
    );
    assert_eq!(g.members[&remote].incarnation, MAX_INCARNATION_JUMP);
}

#[test]
fn suspicion_of_self_far_ahead_does_not_raise_incarnation() {
    let mut g = engine(6379);
    let local = g.local_id();
    let before = g.local_incarnation();

    g.handle_message(
        GossipMessage::Ping {
            seq: 1,
            repl_offset: 0,
            sender: NodeId::new(),
            updates: vec![NodeUpdate::Suspect {
                node: local,
                incarnation: MAX_INCARNATION / 2,
            }],
        },
        test_addr(6381),
    );
    assert_eq!(g.local_incarnation(), before);
}

fn deliver_vote(msg: GossipMessage, voter: NodeId, from: SocketAddr) -> Vec<GossipEvent> {
    let mut g = engine(6379);
    g.add_seed(voter, test_addr(6380));
    g.handle_message(msg, from);
    g.take_events()
}

fn grant(voter: NodeId) -> ElectionMessage {
    ElectionMessage::VoteGranted {
        voter,
        candidate: NodeId::new(),
        epoch: 2,
    }
}

#[test]
fn vote_validation_checks_sender_address_and_identity() {
    let voter = NodeId::new();
    let valid_msg = GossipMessage::Election {
        sender: voter,
        message: grant(voter),
    };

    // From voter's known address -> accepted.
    let events = deliver_vote(valid_msg.clone(), voter, test_addr(6380));
    assert!(matches!(
        events[..],
        [GossipEvent::VoteGranted { voter: v, .. }] if v == voter
    ));

    // From a different address -> ignored.
    assert!(deliver_vote(valid_msg, voter, test_addr(6390)).is_empty());

    // Sender is known, but vote names a different voter -> ignored.
    let mismatched = GossipMessage::Election {
        sender: voter,
        message: grant(NodeId::new()),
    };
    assert!(deliver_vote(mismatched, voter, test_addr(6380)).is_empty());
}

#[test]
fn ensure_member_emits_member_joined_across_all_handlers_without_duplicates() {
    // 1. Ping from an unknown sender emits MemberJoined once.
    let mut g = engine(7000);
    let p1 = NodeId::new();
    g.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: p1,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7001),
    );
    assert_eq!(
        g.take_events(),
        vec![GossipEvent::MemberJoined {
            node: p1,
            addr: test_addr(7001),
            slots: vec![],
            config_epoch: 0,
        }]
    );
    // Second ping from same sender must not emit MemberJoined again.
    g.handle_message(
        GossipMessage::Ping {
            seq: 2,
            sender: p1,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7001),
    );
    assert!(g.take_events().is_empty());

    // 2. Unsolicited Ack from an unknown sender is ignored, while a solicited
    //    Ack answering a pending probe to a handshake-placeholder seed emits
    //    MemberJoined once.
    let p2 = NodeId::new();
    g.handle_message(
        GossipMessage::Ack {
            seq: 99,
            sender: p2,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7002),
    );
    assert!(g.take_events().is_empty());
    assert!(!g.members.contains_key(&p2));

    let placeholder = NodeId::new();
    g.add_seed(placeholder, test_addr(7002));
    register_direct_probe(&mut g, 1, placeholder, test_addr(7002));
    g.handle_message(
        GossipMessage::Ack {
            seq: 1,
            sender: p2,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7002),
    );
    assert_eq!(
        g.take_events(),
        vec![GossipEvent::MemberJoined {
            node: p2,
            addr: test_addr(7002),
            slots: vec![],
            config_epoch: 0,
        }]
    );

    // 3. SlotsAnnounce from an unknown sender is rejected (does not insert or emit).
    let p3 = NodeId::new();
    let slots = vec![SlotRange::new(0, 99)];
    g.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: p3,
            incarnation: 1,
            config_epoch: 2,
            slots,
        },
        test_addr(7003),
    );
    assert!(g.take_events().is_empty());
    assert!(!g.members.contains_key(&p3));

    // 4. PingReq from an unknown sender targeting a known member emits MemberJoined.
    let p4 = NodeId::new();
    g.handle_message(
        GossipMessage::PingReq {
            seq: 5,
            sender: p4,
            target: p1,
            target_addr: test_addr(7001),
        },
        test_addr(7004),
    );
    assert_eq!(
        g.take_events(),
        vec![GossipEvent::MemberJoined {
            node: p4,
            addr: test_addr(7004),
            slots: vec![],
            config_epoch: 0,
        }]
    );

    // 5. Join emits MemberJoined exactly once.
    let p5 = NodeId::new();
    g.handle_message(
        GossipMessage::Join {
            sender: p5,
            sender_addr: test_addr(7005),
        },
        test_addr(7005),
    );
    assert_eq!(
        g.take_events(),
        vec![GossipEvent::MemberJoined {
            node: p5,
            addr: test_addr(7005),
            slots: vec![],
            config_epoch: 0,
        }]
    );

    // 6. Welcome carrying sender in members emits MemberJoined for sender once with full metadata.
    let mut w = engine(8000);
    let seed = NodeId::new();
    let seed_slots = vec![SlotRange::new(0, 100)];
    w.add_seed(NodeId::new(), test_addr(8001));
    w.handle_message(
        GossipMessage::Welcome {
            sender: seed,
            members: vec![MemberInfo {
                id: seed,
                addr: test_addr(8001),
                incarnation: 2,
                role: PeerRole::Primary,
                config_epoch: 3,
                slots: seed_slots.clone(),
            }],
        },
        test_addr(8001),
    );
    assert_eq!(
        w.take_events(),
        vec![GossipEvent::MemberJoined {
            node: seed,
            addr: test_addr(8001),
            slots: seed_slots,
            config_epoch: 3,
        }]
    );
}

#[test]
fn pings_past_the_rate_limit_get_no_ack() {
    let mut g = engine(7000);
    let sender = NodeId::new();
    g.add_seed(sender, test_addr(7001));

    for seq in 0..MAX_PINGS_PER_SEC as u64 {
        let ping = GossipMessage::Ping {
            seq,
            sender,
            repl_offset: 0,
            updates: vec![],
        };
        assert_eq!(g.handle_message(ping, test_addr(7001)).len(), 1);
    }

    let extra = GossipMessage::Ping {
        seq: 99999,
        sender,
        repl_offset: 0,
        updates: vec![],
    };
    assert!(g.handle_message(extra, test_addr(7001)).is_empty());
}

#[test]
fn elections_past_the_rate_limit_are_dropped() {
    let mut g = engine(7000);
    let voter = NodeId::new();
    g.add_seed(voter, test_addr(7001));

    for _ in 0..MAX_ELECTIONS_PER_SEC {
        g.handle_message(
            GossipMessage::Election {
                sender: voter,
                message: grant(voter),
            },
            test_addr(7001),
        );
    }
    assert_eq!(g.take_events().len(), MAX_ELECTIONS_PER_SEC as usize);

    g.handle_message(
        GossipMessage::Election {
            sender: voter,
            message: grant(voter),
        },
        test_addr(7001),
    );
    assert!(g.take_events().is_empty());
}

#[test]
fn unsolicited_welcome_is_rejected_while_expected_or_known_alive_is_accepted() {
    let mut g = engine(7000);
    let rogue = NodeId::new();
    let injected = NodeId::new();
    let welcome = |sender| GossipMessage::Welcome {
        sender,
        members: vec![MemberInfo {
            id: injected,
            addr: test_addr(7099),
            incarnation: 1,
            role: PeerRole::Primary,
            config_epoch: 1,
            slots: vec![SlotRange::new(0, 9)],
        }],
    };

    // Unsolicited Welcome from unknown sender / non-pending address is dropped.
    g.handle_message(welcome(rogue), test_addr(7001));
    assert!(!g.members.contains_key(&rogue));
    assert!(!g.members.contains_key(&injected));
    assert!(g.take_events().is_empty());

    // Known Alive peer at mismatched source address is still rejected.
    let known = NodeId::new();
    g.add_known_node(known, test_addr(7002), PeerRole::Primary, vec![], 0);
    g.handle_message(welcome(known), test_addr(7999));
    assert!(!g.members.contains_key(&injected));

    // Known Dead peer without pending join is rejected.
    g.members.get_mut(&known).unwrap().state = MemberStatus::Dead;
    g.handle_message(welcome(known), test_addr(7002));
    assert!(!g.members.contains_key(&injected));

    // Known Alive peer from its matching address is accepted.
    g.members.get_mut(&known).unwrap().state = MemberStatus::Alive;
    g.handle_message(welcome(known), test_addr(7002));
    assert!(g.members.contains_key(&injected));
}

#[test]
fn welcome_and_slots_changed_enforce_incarnation_and_clamp_epochs() {
    let mut g = engine(7000);
    let seed = NodeId::new();
    let existing = NodeId::new();
    let bogus_new = NodeId::new();
    let clamped_new = NodeId::new();
    g.add_seed(seed, test_addr(7001));
    g.add_seed(existing, test_addr(7002));

    g.handle_message(
        GossipMessage::Welcome {
            sender: seed,
            members: vec![
                // Vacant member with implausible incarnation > MAX_INCARNATION is rejected.
                MemberInfo {
                    id: bogus_new,
                    addr: test_addr(7003),
                    incarnation: u64::MAX,
                    role: PeerRole::Primary,
                    config_epoch: 1,
                    slots: vec![],
                },
                // Known member with huge incarnation jump is rejected.
                MemberInfo {
                    id: existing,
                    addr: test_addr(7002),
                    incarnation: MAX_INCARNATION_JUMP + 10,
                    role: PeerRole::Replica(None),
                    config_epoch: 99,
                    slots: vec![SlotRange::new(0, 9)],
                },
                // Vacant member with valid incarnation and huge config_epoch is clamped.
                MemberInfo {
                    id: clamped_new,
                    addr: test_addr(7004),
                    incarnation: 2,
                    role: PeerRole::Primary,
                    config_epoch: u64::MAX,
                    slots: vec![SlotRange::new(10, 19)],
                },
            ],
        },
        test_addr(7001),
    );

    assert!(!g.members.contains_key(&bogus_new));
    assert_eq!(g.members[&existing].incarnation, 0);
    assert_eq!(g.members[&existing].role, PeerRole::Primary);
    assert_eq!(g.members[&existing].config_epoch, 0);
    assert_eq!(g.members[&clamped_new].config_epoch, MAX_CONFIG_EPOCH);

    let events = g.take_events();
    assert!(events.contains(&GossipEvent::MemberJoined {
        node: clamped_new,
        addr: test_addr(7004),
        slots: vec![SlotRange::new(10, 19)],
        config_epoch: MAX_CONFIG_EPOCH,
    }));

    // SlotsChanged also clamps config_epoch to MAX_CONFIG_EPOCH.
    g.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: existing,
        incarnation: 1,
        config_epoch: u64::MAX,
        slots: vec![SlotRange::new(0, 5)],
    }]);
    assert_eq!(g.members[&existing].config_epoch, MAX_CONFIG_EPOCH);
    assert_eq!(
        g.take_events(),
        vec![GossipEvent::SlotsChanged {
            node: existing,
            slots: vec![SlotRange::new(0, 5)],
            config_epoch: MAX_CONFIG_EPOCH,
            authoritative_refutation: false,
        }]
    );
}

#[test]
fn gossip_members_are_capped_at_max_cluster_nodes() {
    let mut g = engine(7000);
    let first_seed = NodeId::new();
    g.add_seed(first_seed, test_addr(8000));
    for i in 1..MAX_CLUSTER_NODES {
        g.add_seed(NodeId::new(), test_addr(8000 + (i as u16)));
    }
    assert_eq!(g.members.len(), MAX_CLUSTER_NODES);
    g.take_events();

    // Additional unknown nodes via add_seed, Ping, Join, Welcome, and Alive are ignored.
    let extra1 = NodeId::new();
    g.add_seed(extra1, test_addr(9500));
    assert!(!g.members.contains_key(&extra1));

    let extra2 = NodeId::new();
    g.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: extra2,
            repl_offset: 0,
            updates: vec![NodeUpdate::Alive {
                node: NodeId::new(),
                addr: test_addr(9502),
                incarnation: 1,
            }],
        },
        test_addr(9501),
    );
    assert_eq!(g.members.len(), MAX_CLUSTER_NODES);
    assert!(g.take_events().is_empty());

    let extra3 = NodeId::new();
    let join_replies = g.handle_message(
        GossipMessage::Join {
            sender: extra3,
            sender_addr: test_addr(9503),
        },
        test_addr(9503),
    );
    assert!(join_replies.is_empty());
    assert_eq!(g.members.len(), MAX_CLUSTER_NODES);

    let extra4 = NodeId::new();
    g.handle_message(
        GossipMessage::Welcome {
            sender: first_seed,
            members: vec![MemberInfo {
                id: extra4,
                addr: test_addr(9504),
                incarnation: 1,
                role: PeerRole::Primary,
                config_epoch: 1,
                slots: vec![],
            }],
        },
        test_addr(8000),
    );
    assert_eq!(g.members.len(), MAX_CLUSTER_NODES);
    assert!(!g.members.contains_key(&extra4));
}

#[test]
fn pingreq_rejects_unknown_target_and_mismatched_addr() {
    let mut g = engine(7000);
    let known_target = NodeId::new();
    g.add_seed(known_target, test_addr(7002));
    let attacker = NodeId::new();

    // Unknown target is dropped and does not even insert the sender.
    let res = g.handle_message(
        GossipMessage::PingReq {
            seq: 1,
            sender: attacker,
            target: NodeId::new(),
            target_addr: test_addr(9999),
        },
        test_addr(7001),
    );
    assert!(res.is_empty());
    assert!(g.relay_pending.is_empty());
    assert!(!g.members.contains_key(&attacker));

    // Known target with forged address is dropped.
    let res = g.handle_message(
        GossipMessage::PingReq {
            seq: 2,
            sender: attacker,
            target: known_target,
            target_addr: test_addr(9999),
        },
        test_addr(7001),
    );
    assert!(res.is_empty());
    assert!(g.relay_pending.is_empty());
}

#[test]
fn stale_dead_claim_does_not_queue_alive_refutation() {
    let mut g = engine(7000);
    let local = g.local_id();
    let peer = NodeId::new();
    g.add_seed(peer, test_addr(7001));
    g.set_incarnation(10);

    // Stale Dead claim (incarnation 3 < 10) must not queue an Alive refutation.
    let replies = g.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: peer,
            repl_offset: 0,
            updates: vec![NodeUpdate::Dead {
                node: local,
                incarnation: 3,
            }],
        },
        test_addr(7001),
    );
    assert_eq!(g.local_incarnation(), 10);
    assert!(g.collect_updates().is_empty());
    let GossipMessage::Ack { updates, .. } = &replies[0].1 else {
        panic!("expected Ack");
    };
    assert!(!updates
        .iter()
        .any(|u| matches!(u, NodeUpdate::Alive { node, .. } if *node == local)));

    // Current Dead claim (incarnation 10 >= 10) refutes and raises incarnation to 11.
    let replies = g.handle_message(
        GossipMessage::Ping {
            seq: 2,
            sender: peer,
            repl_offset: 0,
            updates: vec![NodeUpdate::Dead {
                node: local,
                incarnation: 10,
            }],
        },
        test_addr(7001),
    );
    assert_eq!(g.local_incarnation(), 11);
    let GossipMessage::Ack { updates, .. } = &replies[0].1 else {
        panic!("expected Ack");
    };
    assert!(updates.iter().any(|u| matches!(
        u,
        NodeUpdate::Alive {
            node,
            incarnation: 11,
            ..
        } if *node == local
    )));
}

#[test]
fn stale_role_changed_cannot_demote_after_slots_changed() {
    let mut g = engine(7000);
    let primary = NodeId::new();
    let promoted = NodeId::new();
    g.add_known_node(
        promoted,
        test_addr(7001),
        PeerRole::Replica(Some(primary)),
        vec![],
        1,
    );

    // Promoted replica claims slots at incarnation 5, config_epoch 4.
    g.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: promoted,
            incarnation: 5,
            config_epoch: 4,
            slots: vec![SlotRange::new(0, 99)],
        },
        test_addr(7001),
    );
    assert_eq!(g.members[&promoted].role, PeerRole::Primary);
    assert_eq!(g.members[&promoted].incarnation, 5);
    g.take_events();

    // Delayed/out-of-order RoleChanged(Replica) at lower incarnation 3 must be ignored.
    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: promoted,
        incarnation: 3,
        role: PeerRole::Replica(Some(primary)),
    }]);
    assert_eq!(g.members[&promoted].role, PeerRole::Primary);
    assert_eq!(g.members[&promoted].incarnation, 5);
    assert!(g.take_events().is_empty());
}

#[test]
fn role_changed_is_relayed_multi_hop_and_terminates_without_storm() {
    let mut a = engine(7000);
    let mut b = engine(7001);
    let mut c = engine(7002);
    let (a_id, b_id, c_id) = (a.local_id(), b.local_id(), c.local_id());

    // Form a fully meshed 3-node cluster where all nodes initially see each other as primaries.
    a.add_seed(b_id, test_addr(7001));
    a.add_seed(c_id, test_addr(7002));
    b.add_seed(a_id, test_addr(7000));
    b.add_seed(c_id, test_addr(7002));
    c.add_seed(a_id, test_addr(7000));
    c.add_seed(b_id, test_addr(7001));

    // C transitions to replica of A and only communicates with A (never directly with B).
    let inc = c.bump_incarnation();
    assert_eq!(inc, 2);
    c.queue_role_update(c_id, inc, PeerRole::Replica(Some(a_id)));

    let c_to_a_updates = c.updates_for(a_id);
    assert!(c_to_a_updates.contains(&NodeUpdate::RoleChanged {
        node: c_id,
        incarnation: inc,
        role: PeerRole::Replica(Some(a_id)),
    }));
    a.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: c_id,
            repl_offset: 0,
            updates: c_to_a_updates,
        },
        test_addr(7002),
    );

    assert_eq!(a.members[&c_id].role, PeerRole::Replica(Some(a_id)));
    assert_eq!(a.members[&c_id].incarnation, inc);
    assert!(a.take_events().contains(&GossipEvent::RoleChanged {
        node: c_id,
        role: PeerRole::Replica(Some(a_id)),
    }));

    // A relays C's RoleChanged to B on a subsequent Ping/Ack exchange.
    register_direct_probe(&mut b, 2, a_id, test_addr(7000));
    let replies = a.handle_message(
        GossipMessage::Ping {
            seq: 2,
            sender: b_id,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7001),
    );
    let GossipMessage::Ack {
        updates: ref a_to_b_updates,
        ..
    } = replies[0].1
    else {
        panic!("expected Ack from A to B");
    };
    assert!(a_to_b_updates.contains(&NodeUpdate::RoleChanged {
        node: c_id,
        incarnation: inc,
        role: PeerRole::Replica(Some(a_id)),
    }));

    b.handle_message(replies[0].1.clone(), test_addr(7000));
    assert_eq!(b.members[&c_id].role, PeerRole::Replica(Some(a_id)));
    assert_eq!(b.members[&c_id].incarnation, inc);
    assert!(b.take_events().contains(&GossipEvent::RoleChanged {
        node: c_id,
        role: PeerRole::Replica(Some(a_id)),
    }));

    // Drain A's dissemination queue, then feed B's relayed RoleChanged back to A:
    // A must not emit a duplicate event or re-queue the already-applied update.
    while !a.collect_updates().is_empty() {}
    let b_relay = b.updates_for(a_id);
    assert!(b_relay.contains(&NodeUpdate::RoleChanged {
        node: c_id,
        incarnation: inc,
        role: PeerRole::Replica(Some(a_id)),
    }));
    a.handle_message(
        GossipMessage::Ping {
            seq: 3,
            sender: b_id,
            repl_offset: 0,
            updates: b_relay,
        },
        test_addr(7001),
    );
    assert!(a.take_events().is_empty());
    assert!(
        a.collect_updates().is_empty(),
        "duplicate RoleChanged must not re-seed the dissemination queue"
    );
}

#[test]
fn slots_changed_is_relayed_multi_hop_without_anti_entropy_storm() {
    let mut a = engine(7000);
    let mut b = engine(7001);
    let mut c = engine(7002);
    let (a_id, b_id, c_id) = (a.local_id(), b.local_id(), c.local_id());

    a.add_seed(b_id, test_addr(7001));
    a.add_seed(c_id, test_addr(7002));
    b.add_seed(a_id, test_addr(7000));
    b.add_seed(c_id, test_addr(7002));
    c.add_seed(a_id, test_addr(7000));
    c.add_seed(b_id, test_addr(7001));

    let slots = vec![SlotRange::new(0, 5460)];
    c.set_local_slots(slots.clone(), 1);
    let c_updates = c.updates_for(a_id);

    // A learns C's slot claim and relays it to B.
    a.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: c_id,
            repl_offset: 0,
            updates: c_updates.clone(),
        },
        test_addr(7002),
    );
    assert_eq!(a.members[&c_id].slots, slots);
    assert!(a.take_events().contains(&GossipEvent::SlotsChanged {
        node: c_id,
        slots: slots.clone(),
        config_epoch: 1,
        authoritative_refutation: false,
    }));

    let a_to_b = a.updates_for(b_id);
    assert!(a_to_b.iter().any(|u| matches!(
        u,
        NodeUpdate::SlotsChanged {
            node,
            config_epoch: 1,
            ..
        } if *node == c_id
    )));
    b.handle_message(
        GossipMessage::Ping {
            seq: 2,
            sender: a_id,
            repl_offset: 0,
            updates: a_to_b,
        },
        test_addr(7000),
    );
    assert_eq!(b.members[&c_id].slots, slots);
    assert!(b.take_events().contains(&GossipEvent::SlotsChanged {
        node: c_id,
        slots,
        config_epoch: 1,
        authoritative_refutation: false,
    }));

    // Repeated identical anti-entropy from C must not re-emit or re-queue on A.
    while !a.collect_updates().is_empty() {}
    a.handle_message(
        GossipMessage::Ping {
            seq: 3,
            sender: c_id,
            repl_offset: 0,
            updates: c_updates,
        },
        test_addr(7002),
    );
    assert!(a.take_events().is_empty());
    assert!(
        a.collect_updates().is_empty(),
        "identical SlotsChanged anti-entropy must not re-queue"
    );
}

#[test]
fn membership_updates_are_relayed_multi_hop_and_terminate() {
    let mut a = engine(7000);
    let mut b = engine(7001);
    let (a_id, b_id, c_id) = (a.local_id(), b.local_id(), NodeId::new());
    a.add_seed(b_id, test_addr(7001));
    a.add_seed(c_id, test_addr(7002));
    b.add_seed(a_id, test_addr(7000));
    b.add_seed(c_id, test_addr(7002));

    // A learns C is Suspect at inc=1 -> relays to B.
    a.apply_updates(vec![NodeUpdate::Suspect {
        node: c_id,
        incarnation: 1,
    }]);
    assert_eq!(a.members[&c_id].state, MemberStatus::Suspect);
    let a_updates = a.collect_updates();
    assert!(a_updates.contains(&NodeUpdate::Suspect {
        node: c_id,
        incarnation: 1,
    }));
    b.apply_updates(a_updates.clone());
    assert_eq!(b.members[&c_id].state, MemberStatus::Suspect);

    // Repeating Suspect(1) does not re-queue.
    while !a.collect_updates().is_empty() {}
    a.apply_updates(a_updates);
    assert!(a.collect_updates().is_empty());

    // A learns C is Dead at inc=1 -> relays to B.
    a.apply_updates(vec![NodeUpdate::Dead {
        node: c_id,
        incarnation: 1,
    }]);
    let dead_updates = a.collect_updates();
    assert!(dead_updates.contains(&NodeUpdate::Dead {
        node: c_id,
        incarnation: 1,
    }));
    b.apply_updates(dead_updates);
    assert_eq!(b.members[&c_id].state, MemberStatus::Dead);

    // A learns C refuted with Alive at inc=2 -> relays using trusted addr (never spoofed addr).
    a.apply_updates(vec![NodeUpdate::Alive {
        node: c_id,
        addr: test_addr(9999),
        incarnation: 2,
    }]);
    let alive_updates = a.collect_updates();
    assert!(alive_updates.contains(&NodeUpdate::Alive {
        node: c_id,
        addr: test_addr(7002),
        incarnation: 2,
    }));
    b.apply_updates(alive_updates);
    assert_eq!(b.members[&c_id].state, MemberStatus::Alive);
    assert_eq!(b.members[&c_id].addr, test_addr(7002));
}

#[test]
fn role_changed_converges_after_packet_loss_without_stale_rollback() {
    let mut a = engine(7000);
    let mut b = engine(7001);
    let mut r = engine(7002);
    let (a_id, b_id, r_id) = (a.local_id(), b.local_id(), r.local_id());

    a.add_seed(r_id, test_addr(7002));
    b.add_seed(r_id, test_addr(7002));
    r.add_seed(a_id, test_addr(7000));
    r.add_seed(b_id, test_addr(7001));

    // R becomes a replica of A at incarnation 2.
    let rep_inc = r.bump_incarnation();
    assert_eq!(rep_inc, 2);
    r.queue_role_update(r_id, rep_inc, PeerRole::Replica(Some(a_id)));

    // Simulate total UDP loss of R's entire initial dissemination burst.
    while !r.collect_updates().is_empty() {}
    assert_eq!(a.members[&r_id].role, PeerRole::Primary);

    // 1. Subsequent Ping/Ack anti-entropy from R still delivers its replica role to A.
    register_direct_probe(&mut a, 1, r_id, test_addr(7002));
    let replies = r.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: a_id,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7000),
    );
    a.handle_message(replies[0].1.clone(), test_addr(7002));
    assert_eq!(a.members[&r_id].role, PeerRole::Replica(Some(a_id)));
    assert_eq!(a.members[&r_id].incarnation, rep_inc);
    assert!(a.take_events().contains(&GossipEvent::RoleChanged {
        node: r_id,
        role: PeerRole::Replica(Some(a_id)),
    }));

    // 2. Packet loss + intervening Alive refutation on B:
    //    B misses inc=2 completely, then receives Alive(R, inc=3) after R refutes
    //    a suspicion. Anti-entropy RoleChanged(R, inc=3, Replica) must still converge B.
    r.handle_message(
        GossipMessage::Ping {
            seq: 2,
            sender: b_id,
            repl_offset: 0,
            updates: vec![NodeUpdate::Dead {
                node: r_id,
                incarnation: rep_inc,
            }],
        },
        test_addr(7001),
    );
    let refuted_inc = r.local_incarnation();
    assert_eq!(refuted_inc, 3);
    // Drop R's queued updates and deliver ONLY Alive(R, inc=3) to B.
    while !r.collect_updates().is_empty() {}
    b.apply_updates(vec![NodeUpdate::Alive {
        node: r_id,
        addr: test_addr(7002),
        incarnation: refuted_inc,
    }]);
    assert_eq!(b.members[&r_id].incarnation, refuted_inc);
    assert_eq!(b.members[&r_id].role, PeerRole::Primary);

    register_direct_probe(&mut b, 3, r_id, test_addr(7002));
    let replies = r.handle_message(
        GossipMessage::Ping {
            seq: 3,
            sender: b_id,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7001),
    );
    b.handle_message(replies[0].1.clone(), test_addr(7002));
    assert_eq!(b.members[&r_id].role, PeerRole::Replica(Some(a_id)));
    assert!(b.take_events().contains(&GossipEvent::RoleChanged {
        node: r_id,
        role: PeerRole::Replica(Some(a_id)),
    }));

    // 3. After R promotes to Primary at incarnation 4, neither older incarnations
    //    nor a conflicting role at equal incarnation 4 can roll A back to Replica.
    let promo_inc = r.bump_incarnation();
    assert_eq!(promo_inc, 4);
    r.queue_role_update(r_id, promo_inc, PeerRole::Primary);
    let promo_updates = r.updates_for(a_id);
    a.apply_updates(promo_updates);
    assert_eq!(a.members[&r_id].role, PeerRole::Primary);
    assert_eq!(a.members[&r_id].incarnation, promo_inc);
    assert!(a.take_events().contains(&GossipEvent::RoleChanged {
        node: r_id,
        role: PeerRole::Primary,
    }));
    while !a.collect_updates().is_empty() {}

    for stale_inc in [rep_inc, refuted_inc, promo_inc] {
        a.apply_updates(vec![NodeUpdate::RoleChanged {
            node: r_id,
            incarnation: stale_inc,
            role: PeerRole::Replica(Some(a_id)),
        }]);
        assert_eq!(
            a.members[&r_id].role,
            PeerRole::Primary,
            "incarnation {stale_inc} must not revert newer Primary role at {promo_inc}"
        );
        assert!(a.take_events().is_empty());
        assert!(a.collect_updates().is_empty());
    }
}

#[test]
fn role_changed_rejects_self_stale_and_implausible_incarnations() {
    let mut g = engine(7000);
    let local = g.local_id();
    let remote = NodeId::new();
    let primary = NodeId::new();
    g.add_seed(remote, test_addr(7001));

    // Forged self-addressed RoleChanged must never modify local_role, emit
    // events, or relay the forged role; instead it refutes by bumping
    // incarnation past the claim and queueing authoritative local updates.
    let before_inc = g.local_incarnation();
    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: local,
        incarnation: before_inc + 1,
        role: PeerRole::Replica(Some(primary)),
    }]);
    assert_eq!(g.local_role, PeerRole::Primary);
    assert_eq!(g.local_incarnation(), before_inc + 2);
    assert!(g.take_events().is_empty());
    let refutation = g.collect_updates();
    assert!(refutation.contains(&NodeUpdate::Alive {
        node: local,
        addr: test_addr(7000),
        incarnation: before_inc + 2,
    }));
    assert!(refutation.contains(&NodeUpdate::RoleChanged {
        node: local,
        incarnation: before_inc + 2,
        role: PeerRole::Primary,
    }));
    assert!(!refutation
        .iter()
        .any(|u| matches!(u, NodeUpdate::RoleChanged { role, .. } if !role.is_primary())));
    while !g.collect_updates().is_empty() {}

    // A matching self-addressed RoleChanged at <= local_incarnation is a no-op.
    let current_inc = g.local_incarnation();
    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: local,
        incarnation: current_inc,
        role: PeerRole::Primary,
    }]);
    assert_eq!(g.local_incarnation(), current_inc);
    assert!(g.take_events().is_empty());
    assert!(g.collect_updates().is_empty());

    // Implausible jump beyond MAX_INCARNATION_JUMP is rejected.
    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: remote,
        incarnation: MAX_INCARNATION_JUMP + 1,
        role: PeerRole::Replica(Some(primary)),
    }]);
    assert_eq!(g.members[&remote].role, PeerRole::Primary);
    assert_eq!(g.members[&remote].incarnation, 0);
    assert!(g.take_events().is_empty());
    assert!(g.collect_updates().is_empty());

    // Value past MAX_INCARNATION is rejected.
    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: remote,
        incarnation: MAX_INCARNATION + 1,
        role: PeerRole::Replica(Some(primary)),
    }]);
    assert_eq!(g.members[&remote].role, PeerRole::Primary);
    assert!(g.take_events().is_empty());
    assert!(g.collect_updates().is_empty());

    // Valid update advances remote to Replica at inc=5; stale inc=4 is then rejected.
    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: remote,
        incarnation: 5,
        role: PeerRole::Replica(Some(primary)),
    }]);
    assert_eq!(g.members[&remote].role, PeerRole::Replica(Some(primary)));
    g.take_events();
    while !g.collect_updates().is_empty() {}

    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: remote,
        incarnation: 4,
        role: PeerRole::Primary,
    }]);
    assert_eq!(g.members[&remote].role, PeerRole::Replica(Some(primary)));
    assert_eq!(g.members[&remote].incarnation, 5);
    assert!(g.take_events().is_empty());
    assert!(g.collect_updates().is_empty());
}

#[test]
fn updates_for_includes_local_role_and_respects_byte_budget() {
    let mut g = engine(7000);
    let peer = NodeId::new();
    let primary = NodeId::new();
    g.add_seed(peer, test_addr(7001));
    g.members.get_mut(&peer).unwrap().state = MemberStatus::Dead;

    let ranges: Vec<SlotRange> = (0..8192).map(|i| SlotRange::single(i * 2)).collect();
    g.set_local_slots(ranges.clone(), 2);
    g.set_local_role(PeerRole::Replica(Some(primary)));
    for _ in 0..4 {
        g.queue_slots_update(NodeId::new(), 1, 1, ranges.clone());
    }

    let updates = g.updates_for(peer);
    let bytes: usize = updates.iter().map(NodeUpdate::encoded_len).sum();
    assert!(
        bytes <= MAX_PIGGYBACK_BYTES,
        "updates_for exceeded budget: {bytes} > {MAX_PIGGYBACK_BYTES}"
    );
    assert!(updates.contains(&NodeUpdate::RoleChanged {
        node: g.local_id(),
        incarnation: g.local_incarnation(),
        role: PeerRole::Replica(Some(primary)),
    }));
    assert!(updates.iter().any(|u| matches!(
        u,
        NodeUpdate::SlotsChanged { node, .. } if *node == g.local_id()
    )));
    assert!(updates
        .iter()
        .any(|u| matches!(u, NodeUpdate::Dead { node, .. } if *node == peer)));
}

#[test]
fn welcome_does_not_certify_stale_role_at_liveness_incarnation() {
    let mut c = engine(7000);
    let mut d = engine(7001);
    let mut e = engine(7002);
    let mut f = engine(7003);
    let (c_id, d_id, e_id) = (c.local_id(), d.local_id(), e.local_id());
    let primary_id = NodeId::new();

    // C and E both know D as Primary at incarnation 1 initially.
    c.add_seed(d_id, test_addr(7001));
    c.add_seed(e_id, test_addr(7002));
    e.add_seed(c_id, test_addr(7000));
    e.add_seed(d_id, test_addr(7001));
    d.add_seed(c_id, test_addr(7000));
    d.add_seed(e_id, test_addr(7002));
    let initial_role = NodeUpdate::RoleChanged {
        node: d_id,
        incarnation: 1,
        role: PeerRole::Primary,
    };
    c.apply_updates(vec![initial_role.clone()]);
    e.apply_updates(vec![initial_role]);

    // D becomes Replica at inc=2; E learns it, while C misses RoleChanged(2).
    let rep_inc = d.bump_incarnation();
    assert_eq!(rep_inc, 2);
    d.queue_role_update(d_id, rep_inc, PeerRole::Replica(Some(primary_id)));
    e.apply_updates(vec![NodeUpdate::RoleChanged {
        node: d_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(primary_id)),
    }]);
    assert_eq!(e.members[&d_id].role, PeerRole::Replica(Some(primary_id)));
    e.take_events();
    while !e.collect_updates().is_empty() {}

    // D refutes a suspicion -> Alive(D, inc=3) reaches C BEFORE RoleChanged(D, 3, Replica).
    d.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: c_id,
            repl_offset: 0,
            updates: vec![NodeUpdate::Dead {
                node: d_id,
                incarnation: rep_inc,
            }],
        },
        test_addr(7000),
    );
    let refuted_inc = d.local_incarnation();
    assert_eq!(refuted_inc, 3);
    c.apply_updates(vec![NodeUpdate::Alive {
        node: d_id,
        addr: test_addr(7001),
        incarnation: refuted_inc,
    }]);
    assert_eq!(c.members[&d_id].incarnation, refuted_inc);
    assert_eq!(c.members[&d_id].role, PeerRole::Primary);

    // When E joins C, C's Welcome must advertise D at its last certified role
    // incarnation (1), NOT its liveness incarnation (3), so E must NOT revert D
    // to Primary or relay a bogus RoleChanged(D, 3, Primary).
    let welcomes_for_e = c.handle_message(e.create_join_message(), test_addr(7002));
    let GossipMessage::Welcome { members, .. } = &welcomes_for_e[0].1 else {
        panic!("expected Welcome");
    };
    let d_info = members.iter().find(|m| m.id == d_id).expect("D in Welcome");
    assert_eq!(d_info.incarnation, 1);
    assert_eq!(d_info.role, PeerRole::Primary);

    for (_, welcome) in welcomes_for_e {
        e.handle_message(welcome, test_addr(7000));
    }
    assert_eq!(e.members[&d_id].role, PeerRole::Replica(Some(primary_id)));
    assert_eq!(e.members[&d_id].incarnation, rep_inc);
    assert!(e.take_events().is_empty());
    assert!(e.collect_updates().is_empty());

    // New joiner F receives C's Welcome (with D at inc=1) and then converges
    // cleanly when D's real anti-entropy RoleChanged(D, 3, Replica) arrives.
    let welcomes_for_f = c.handle_message(f.create_join_message(), test_addr(7003));
    f.add_seed(c_id, test_addr(7000));
    for (_, welcome) in welcomes_for_f {
        f.handle_message(welcome, test_addr(7000));
    }
    assert_eq!(f.members[&d_id].incarnation, 1);
    while !d.collect_updates().is_empty() {}
    let d_anti_entropy = d.updates_for(f.local_id());
    f.apply_updates(d_anti_entropy);
    assert_eq!(f.members[&d_id].role, PeerRole::Replica(Some(primary_id)));
    assert_eq!(f.members[&d_id].incarnation, refuted_inc);
}

#[test]
fn empty_or_equal_incarnation_slots_changed_cannot_flip_replica_to_primary() {
    let mut g = engine(7000);
    let replica = NodeId::new();
    let primary = NodeId::new();
    g.add_seed(replica, test_addr(7001));

    // Advance replica to Replica(Some(primary)) at inc=2, role_inc=2.
    g.apply_updates(vec![NodeUpdate::RoleChanged {
        node: replica,
        incarnation: 2,
        role: PeerRole::Replica(Some(primary)),
    }]);
    assert_eq!(g.members[&replica].role, PeerRole::Replica(Some(primary)));
    g.take_events();
    while !g.collect_updates().is_empty() {}

    // 1. Empty SlotsChanged at equal incarnation/epoch must be ignored.
    g.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: replica,
        incarnation: 2,
        config_epoch: 0,
        slots: vec![],
    }]);
    assert_eq!(g.members[&replica].role, PeerRole::Replica(Some(primary)));
    assert!(g.take_events().is_empty());
    assert!(g.collect_updates().is_empty());

    // 2. Non-empty SlotsChanged at equal role_inc AND equal config_epoch must be ignored.
    g.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: replica,
        incarnation: 2,
        config_epoch: 0,
        slots: vec![SlotRange::new(0, 99)],
    }]);
    assert_eq!(g.members[&replica].role, PeerRole::Replica(Some(primary)));
    assert!(g.members[&replica].slots.is_empty());
    assert!(g.take_events().is_empty());
    assert!(g.collect_updates().is_empty());

    // 3. Empty SlotsChanged even at higher incarnation/epoch must not flip a replica.
    g.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: replica,
        incarnation: 3,
        config_epoch: 1,
        slots: vec![],
    }]);
    assert_eq!(g.members[&replica].role, PeerRole::Replica(Some(primary)));
    assert_eq!(g.members[&replica].incarnation, 2);
    assert!(g.take_events().is_empty());
    assert!(g.collect_updates().is_empty());

    // 4. Genuine failover promotion with non-empty slots at higher incarnation/epoch succeeds.
    g.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: replica,
        incarnation: 3,
        config_epoch: 2,
        slots: vec![SlotRange::new(0, 99)],
    }]);
    assert_eq!(g.members[&replica].role, PeerRole::Primary);
    assert_eq!(g.members[&replica].incarnation, 3);
    assert_eq!(g.members[&replica].config_epoch, 2);
    assert_eq!(g.members[&replica].slots, vec![SlotRange::new(0, 99)]);

    // 5. Welcome carrying a Replica with higher config_epoch and empty slots (former
    //    primary after DELSLOTS + CLUSTER REPLICATE) must relay RoleChanged, NOT SlotsChanged.
    let mut w = engine(7010);
    let seed = NodeId::new();
    let former_primary = NodeId::new();
    w.add_seed(seed, test_addr(7011));
    w.add_seed(former_primary, test_addr(7012));
    w.handle_message(
        GossipMessage::Welcome {
            sender: seed,
            members: vec![MemberInfo {
                id: former_primary,
                addr: test_addr(7012),
                incarnation: 2,
                role: PeerRole::Replica(Some(primary)),
                config_epoch: 5,
                slots: vec![],
            }],
        },
        test_addr(7011),
    );
    assert_eq!(
        w.members[&former_primary].role,
        PeerRole::Replica(Some(primary))
    );
    assert_eq!(w.members[&former_primary].config_epoch, 5);
    let queued = w.collect_updates();
    assert!(queued.contains(&NodeUpdate::RoleChanged {
        node: former_primary,
        incarnation: 2,
        role: PeerRole::Replica(Some(primary)),
    }));
    assert!(!queued
        .iter()
        .any(|u| matches!(u, NodeUpdate::SlotsChanged { node, .. } if *node == former_primary)));

    // 6. Empty SlotsChanged for a Primary with unchanged empty slots must not bump
    //    role_inc and lock out a RoleChanged(Replica) at that same incarnation.
    let mut p = engine(7020);
    let node = NodeId::new();
    p.add_seed(node, test_addr(7021));
    p.apply_updates(vec![NodeUpdate::SlotsChanged {
        node,
        incarnation: 2,
        config_epoch: 0,
        slots: vec![],
    }]);
    p.apply_updates(vec![NodeUpdate::RoleChanged {
        node,
        incarnation: 2,
        role: PeerRole::Replica(Some(primary)),
    }]);
    assert_eq!(p.members[&node].role, PeerRole::Replica(Some(primary)));
}

#[test]
fn honest_stale_welcome_and_slots_changed_cannot_flip_replica_to_primary() {
    let mut p = engine(7000);
    let mut b = engine(7001);
    let mut c = engine(7002);
    let mut d = engine(7003);
    let (p_id, b_id, c_id, d_id) = (p.local_id(), b.local_id(), c.local_id(), d.local_id());
    let other_primary = NodeId::new();
    let old_slots = vec![SlotRange::new(0, 5460)];

    // 1. P starts as Primary owning [0..=5460] at inc=1, epoch=2; B learns it.
    b.add_seed(p_id, test_addr(7000));
    b.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: p_id,
        incarnation: 1,
        config_epoch: 2,
        slots: old_slots.clone(),
    }]);
    assert_eq!(b.members[&p_id].role, PeerRole::Primary);
    assert_eq!(b.members[&p_id].config_epoch, 2);
    assert_eq!(b.role_incarnations.get(&p_id).copied(), Some(1));

    // 2. P relinquishes its slots and becomes Replica(other_primary) at inc=2.
    //    D learns P's replica role while still having config_epoch=0 for P;
    //    B misses this transition and remains stale.
    let rep_inc = p.bump_incarnation();
    assert_eq!(rep_inc, 2);
    p.queue_role_update(p_id, rep_inc, PeerRole::Replica(Some(other_primary)));

    d.add_seed(p_id, test_addr(7000));
    d.add_seed(b_id, test_addr(7001));
    d.add_seed(c_id, test_addr(7002));
    d.apply_updates(vec![NodeUpdate::RoleChanged {
        node: p_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(other_primary)),
    }]);
    assert_eq!(
        d.members[&p_id].role,
        PeerRole::Replica(Some(other_primary))
    );
    assert_eq!(d.members[&p_id].config_epoch, 0);
    d.take_events();
    while !d.collect_updates().is_empty() {}

    // 3. P refutes a suspicion -> Alive(P, inc=3). C receives Alive(P, 3) first,
    //    then joins stale B and processes B's Welcome advertising P as Primary at
    //    inc=1, epoch=2, slots=[0..=5460].
    p.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: c_id,
            repl_offset: 0,
            updates: vec![NodeUpdate::Dead {
                node: p_id,
                incarnation: rep_inc,
            }],
        },
        test_addr(7002),
    );
    let alive_inc = p.local_incarnation();
    assert_eq!(alive_inc, 3);

    c.add_seed(p_id, test_addr(7000));
    c.add_seed(b_id, test_addr(7001));
    c.apply_updates(vec![NodeUpdate::Alive {
        node: p_id,
        addr: test_addr(7000),
        incarnation: alive_inc,
    }]);
    while !c.collect_updates().is_empty() {}

    let welcomes_for_c = b.handle_message(c.create_join_message(), test_addr(7002));
    for (_, welcome) in welcomes_for_c {
        c.handle_message(welcome, test_addr(7001));
    }

    // C must NEVER stamp a relayed SlotsChanged for P with member.incarnation (3),
    // and when info.incarnation (1) < member.incarnation (3) must not relay it.
    let c_queued = c.collect_updates();
    assert!(
        !c_queued
            .iter()
            .any(|u| matches!(u, NodeUpdate::SlotsChanged { node, .. } if *node == p_id)),
        "stale Welcome behind liveness incarnation must not relay SlotsChanged: {c_queued:?}"
    );
    d.apply_updates(c_queued);
    assert_eq!(
        d.members[&p_id].role,
        PeerRole::Replica(Some(other_primary))
    );
    assert!(d.members[&p_id].slots.is_empty());
    assert!(d.take_events().is_empty());

    // 4. Even when a fresh peer C2 has NOT seen Alive(P, 3) and relays SlotsChanged
    //    from B's Welcome, it must stamp info.incarnation (1), so D rejects it.
    let mut c2 = engine(7004);
    c2.add_seed(p_id, test_addr(7000));
    c2.add_seed(b_id, test_addr(7001));
    let welcomes_for_c2 = b.handle_message(c2.create_join_message(), test_addr(7004));
    for (_, welcome) in welcomes_for_c2 {
        c2.handle_message(welcome, test_addr(7001));
    }
    let c2_queued = c2.collect_updates();
    assert!(c2_queued.contains(&NodeUpdate::SlotsChanged {
        node: p_id,
        incarnation: 1,
        config_epoch: 2,
        slots: old_slots.clone(),
    }));
    d.apply_updates(c2_queued);
    assert_eq!(
        d.members[&p_id].role,
        PeerRole::Replica(Some(other_primary))
    );
    assert!(d.members[&p_id].slots.is_empty());
    assert!(d.take_events().is_empty());

    // 5. Direct SlotsChanged at equal role_inc (2) with a strictly higher stale
    //    config_epoch (5 > 0) must NOT flip D's known replica back to Primary.
    d.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: p_id,
        incarnation: rep_inc,
        config_epoch: 5,
        slots: old_slots.clone(),
    }]);
    assert_eq!(
        d.members[&p_id].role,
        PeerRole::Replica(Some(other_primary))
    );
    assert!(d.members[&p_id].slots.is_empty());
    assert_eq!(d.members[&p_id].config_epoch, 0);
    assert!(d.take_events().is_empty());
    assert!(d.collect_updates().is_empty());

    // 6. Stale Welcome delivered directly from B to D must not emit SlotsChanged
    //    or RoleChanged for P (which would flip P to Primary in ClusterState) or
    //    mutate D's slots.
    let welcomes_for_d = b.handle_message(d.create_join_message(), test_addr(7003));
    for (_, welcome) in welcomes_for_d {
        d.handle_message(welcome, test_addr(7001));
    }
    assert_eq!(
        d.members[&p_id].role,
        PeerRole::Replica(Some(other_primary))
    );
    assert!(d.members[&p_id].slots.is_empty());
    assert_eq!(d.members[&p_id].config_epoch, 0);
    let d_events = d.take_events();
    assert!(
        !d_events.iter().any(|e| matches!(
            e,
            GossipEvent::SlotsChanged { node, .. } | GossipEvent::RoleChanged { node, .. }
                if *node == p_id
        )),
        "stale Welcome must not emit SlotsChanged or RoleChanged for P: {d_events:?}"
    );
    let d_queued = d.collect_updates();
    assert!(
        !d_queued.iter().any(|u| matches!(
            u,
            NodeUpdate::SlotsChanged { node, .. } | NodeUpdate::RoleChanged { node, .. }
                if *node == p_id
        )),
        "stale Welcome must not relay SlotsChanged or RoleChanged for P: {d_queued:?}"
    );

    // Suppress unused variable warning for d_id.
    let _ = d_id;
}

#[test]
fn alive_refutation_before_role_changed_or_welcome_still_converges_to_replica() {
    let mut r = engine(7000);
    let mut seed = engine(7001);
    let mut peer_a = engine(7002);
    let mut peer_b = engine(7003);
    let (r_id, seed_id, a_id, b_id) = (
        r.local_id(),
        seed.local_id(),
        peer_a.local_id(),
        peer_b.local_id(),
    );
    let primary_id = NodeId::new();

    seed.add_seed(r_id, test_addr(7000));
    peer_a.add_seed(r_id, test_addr(7000));
    peer_b.add_seed(r_id, test_addr(7000));
    peer_b.add_seed(seed_id, test_addr(7001));

    // R transitions to Replica at inc=2; seed learns it.
    let rep_inc = r.bump_incarnation();
    assert_eq!(rep_inc, 2);
    r.queue_role_update(r_id, rep_inc, PeerRole::Replica(Some(primary_id)));
    seed.apply_updates(vec![NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(primary_id)),
    }]);
    assert_eq!(seed.role_incarnations.get(&r_id).copied(), Some(2));

    // R refutes a suspicion -> Alive(R, inc=3) arrives at seed, peer_a, and peer_b
    // BEFORE peer_a or peer_b learns RoleChanged(R, inc=2, Replica).
    r.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: a_id,
            repl_offset: 0,
            updates: vec![NodeUpdate::Suspect {
                node: r_id,
                incarnation: rep_inc,
            }],
        },
        test_addr(7002),
    );
    let alive_inc = r.local_incarnation();
    assert_eq!(alive_inc, 3);

    let alive = NodeUpdate::Alive {
        node: r_id,
        addr: test_addr(7000),
        incarnation: alive_inc,
    };
    seed.apply_updates(vec![alive.clone()]);
    peer_a.apply_updates(vec![alive.clone()]);
    peer_b.apply_updates(vec![alive]);
    assert_eq!(peer_a.members[&r_id].incarnation, 3);
    assert_eq!(peer_b.members[&r_id].incarnation, 3);
    while !peer_a.collect_updates().is_empty() {}
    while !peer_b.collect_updates().is_empty() {}

    // 1. RoleChanged(R, inc=2, Replica) arriving after Alive(R, inc=3) converges peer_a
    //    to Replica without lowering liveness incarnation.
    peer_a.apply_updates(vec![NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(primary_id)),
    }]);
    assert_eq!(
        peer_a.members[&r_id].role,
        PeerRole::Replica(Some(primary_id))
    );
    assert_eq!(peer_a.members[&r_id].incarnation, 3);
    assert_eq!(peer_a.role_incarnations.get(&r_id).copied(), Some(2));
    assert!(peer_a.take_events().contains(&GossipEvent::RoleChanged {
        node: r_id,
        role: PeerRole::Replica(Some(primary_id)),
    }));
    assert!(peer_a.collect_updates().contains(&NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(primary_id)),
    }));

    // 2. Welcome from seed (which advertises R's role_inc=2 despite liveness inc=3)
    //    arriving after Alive(R, inc=3) converges peer_b to Replica without lowering
    //    liveness incarnation.
    let welcomes = seed.handle_message(peer_b.create_join_message(), test_addr(7003));
    for (_, welcome) in welcomes {
        peer_b.handle_message(welcome, test_addr(7001));
    }
    assert_eq!(
        peer_b.members[&r_id].role,
        PeerRole::Replica(Some(primary_id))
    );
    assert_eq!(peer_b.members[&r_id].incarnation, 3);
    assert_eq!(peer_b.role_incarnations.get(&r_id).copied(), Some(2));
    assert!(peer_b.take_events().contains(&GossipEvent::RoleChanged {
        node: r_id,
        role: PeerRole::Replica(Some(primary_id)),
    }));
    assert!(peer_b.collect_updates().contains(&NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(primary_id)),
    }));

    // 3. Stale or equal-role_inc conflicting RoleChanged cannot revert either peer.
    peer_a.take_events();
    while !peer_a.collect_updates().is_empty() {}
    for stale_inc in [1, rep_inc] {
        peer_a.apply_updates(vec![NodeUpdate::RoleChanged {
            node: r_id,
            incarnation: stale_inc,
            role: PeerRole::Primary,
        }]);
        assert_eq!(
            peer_a.members[&r_id].role,
            PeerRole::Replica(Some(primary_id))
        );
        assert!(peer_a.take_events().is_empty());
        assert!(peer_a.collect_updates().is_empty());
    }

    let _ = b_id;
}

#[test]
fn add_known_node_after_restart_advertises_and_relays_persisted_roles() {
    let mut restarted = engine(7000);
    let mut joiner = engine(7001);
    let mut peer = engine(7002);
    let mut existing = engine(7003);

    let restarted_id = restarted.local_id();
    let primary_id = NodeId::new();
    let replica_id = NodeId::new();

    // Simulate restart restoring persisted primary and replica via add_known_node.
    restarted.add_known_node(
        primary_id,
        test_addr(7010),
        PeerRole::Primary,
        vec![SlotRange::new(0, 5460)],
        2,
    );
    restarted.add_known_node(
        replica_id,
        test_addr(7011),
        PeerRole::Replica(Some(primary_id)),
        vec![],
        0,
    );
    assert!(
        restarted
            .role_incarnations
            .get(&replica_id)
            .copied()
            .unwrap_or(0)
            >= 1
    );
    assert!(
        restarted
            .role_incarnations
            .get(&primary_id)
            .copied()
            .unwrap_or(0)
            >= 1
    );

    // 1. Fresh joiner receives Welcome with non-zero incarnation for the persisted
    //    replica and relays RoleChanged to other peers.
    joiner.add_seed(restarted_id, test_addr(7000));
    let welcomes = restarted.handle_message(joiner.create_join_message(), test_addr(7001));
    let GossipMessage::Welcome { members, .. } = &welcomes[0].1 else {
        panic!("expected Welcome");
    };
    let replica_info = members
        .iter()
        .find(|m| m.id == replica_id)
        .expect("persisted replica must be present in Welcome");
    let replica_welcome_inc = replica_info.incarnation;
    assert!(replica_welcome_inc >= 1);
    assert_eq!(replica_info.role, PeerRole::Replica(Some(primary_id)));

    for (_, welcome) in welcomes {
        joiner.handle_message(welcome, test_addr(7000));
    }
    assert_eq!(
        joiner.members[&replica_id].role,
        PeerRole::Replica(Some(primary_id))
    );
    assert!(
        joiner
            .role_incarnations
            .get(&replica_id)
            .copied()
            .unwrap_or(0)
            >= 1
    );
    let relayed = joiner.collect_updates();
    assert!(relayed.contains(&NodeUpdate::RoleChanged {
        node: replica_id,
        incarnation: replica_welcome_inc,
        role: PeerRole::Replica(Some(primary_id)),
    }));

    // 2. Peer that already saw Alive(replica, inc=3) converges from joiner's relay.
    peer.add_seed(replica_id, test_addr(7011));
    peer.apply_updates(vec![NodeUpdate::Alive {
        node: replica_id,
        addr: test_addr(7011),
        incarnation: 3,
    }]);
    peer.apply_updates(relayed);
    assert_eq!(
        peer.members[&replica_id].role,
        PeerRole::Replica(Some(primary_id))
    );
    assert_eq!(peer.members[&replica_id].incarnation, 3);

    // 3. Peer that already had replica_id as default Primary (role_inc=0) converges
    //    directly from restarted's Welcome and relays RoleChanged.
    existing.add_seed(restarted_id, test_addr(7000));
    existing.add_seed(replica_id, test_addr(7011));
    let welcomes = restarted.handle_message(existing.create_join_message(), test_addr(7003));
    for (_, welcome) in welcomes {
        existing.handle_message(welcome, test_addr(7000));
    }
    assert_eq!(
        existing.members[&replica_id].role,
        PeerRole::Replica(Some(primary_id))
    );
    assert!(existing.collect_updates().iter().any(|u| matches!(
        u,
        NodeUpdate::RoleChanged { node, role, .. }
            if *node == replica_id && *role == PeerRole::Replica(Some(primary_id))
    )));

    // 4. A subsequent legitimate promotion of replica_id at inc=2 overrides the
    //    restored role_inc=1 cleanly on restarted and joiner.
    let promo = NodeUpdate::SlotsChanged {
        node: replica_id,
        incarnation: 2,
        config_epoch: 3,
        slots: vec![SlotRange::new(0, 5460)],
    };
    restarted.apply_updates(vec![promo.clone()]);
    joiner.apply_updates(vec![promo]);
    assert_eq!(restarted.members[&replica_id].role, PeerRole::Primary);
    assert_eq!(joiner.members[&replica_id].role, PeerRole::Primary);
}

#[test]
fn forged_self_role_alive_and_slots_updates_trigger_refutation_and_heal_peers() {
    let mut victim = engine(7000);
    let mut peer = engine(7001);
    let (victim_id, peer_id) = (victim.local_id(), peer.local_id());
    let slots = vec![SlotRange::new(0, 5460)];

    victim.set_local_slots(slots.clone(), 2);
    victim.add_seed(peer_id, test_addr(7001));
    peer.add_seed(victim_id, test_addr(7000));
    peer.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: victim_id,
        incarnation: 1,
        config_epoch: 2,
        slots: slots.clone(),
    }]);
    peer.take_events();
    while !peer.collect_updates().is_empty() {}

    // 1. Forged RoleChanged at the MAX_INCARNATION_JUMP boundary demotes victim
    //    on honest peer; victim refutes and restores peer to Primary + slots.
    let forged_role_inc = victim.local_incarnation() + MAX_INCARNATION_JUMP;
    let forged_role = NodeUpdate::RoleChanged {
        node: victim_id,
        incarnation: forged_role_inc,
        role: PeerRole::Replica(None),
    };
    peer.apply_updates(vec![forged_role.clone()]);
    assert_eq!(peer.members[&victim_id].role, PeerRole::Replica(None));
    assert_eq!(peer.members[&victim_id].incarnation, forged_role_inc);
    peer.take_events();
    while !peer.collect_updates().is_empty() {}

    victim.apply_updates(vec![forged_role]);
    let expected_inc = forged_role_inc + 1;
    assert_eq!(victim.local_role, PeerRole::Primary);
    assert_eq!(victim.local_incarnation(), expected_inc);
    assert!(victim.take_events().is_empty());
    let refutation = victim.collect_updates();
    assert!(refutation.contains(&NodeUpdate::Alive {
        node: victim_id,
        addr: test_addr(7000),
        incarnation: expected_inc,
    }));
    assert!(refutation.contains(&NodeUpdate::RoleChanged {
        node: victim_id,
        incarnation: expected_inc,
        role: PeerRole::Primary,
    }));
    assert!(refutation.contains(&NodeUpdate::SlotsChanged {
        node: victim_id,
        incarnation: expected_inc,
        config_epoch: 2,
        slots: slots.clone(),
    }));

    peer.apply_updates(refutation);
    assert_eq!(peer.members[&victim_id].role, PeerRole::Primary);
    assert_eq!(peer.members[&victim_id].incarnation, expected_inc);
    assert_eq!(peer.members[&victim_id].slots, slots);
    assert_eq!(peer.members[&victim_id].config_epoch, 2);

    // 2. Forged Alive targeting victim with higher incarnation and spoofed addr
    //    triggers refutation with victim's true address and role.
    while !victim.collect_updates().is_empty() {}
    let forged_alive_inc = victim.local_incarnation() + 50;
    let forged_alive = NodeUpdate::Alive {
        node: victim_id,
        addr: test_addr(9999),
        incarnation: forged_alive_inc,
    };
    peer.apply_updates(vec![forged_alive.clone()]);
    assert_eq!(peer.members[&victim_id].incarnation, forged_alive_inc);
    assert_eq!(peer.members[&victim_id].addr, test_addr(7000));

    victim.apply_updates(vec![forged_alive]);
    let after_alive_inc = forged_alive_inc + 1;
    assert_eq!(victim.local_incarnation(), after_alive_inc);
    let alive_refutation = victim.collect_updates();
    assert!(alive_refutation.contains(&NodeUpdate::Alive {
        node: victim_id,
        addr: test_addr(7000),
        incarnation: after_alive_inc,
    }));
    assert!(alive_refutation.contains(&NodeUpdate::RoleChanged {
        node: victim_id,
        incarnation: after_alive_inc,
        role: PeerRole::Primary,
    }));
    peer.apply_updates(alive_refutation);
    assert_eq!(peer.members[&victim_id].incarnation, after_alive_inc);
    assert_eq!(peer.members[&victim_id].addr, test_addr(7000));
    assert_eq!(peer.members[&victim_id].role, PeerRole::Primary);

    // 3. Forged SlotsChanged with higher incarnation, inflated config_epoch, and
    //    empty slots wipes victim's slots on peer; victim refutes WITHOUT
    //    corrupting its local_config_epoch and restores peer even if Alive
    //    arrives before SlotsChanged.
    while !victim.collect_updates().is_empty() {}
    let forged_slots_inc = victim.local_incarnation() + 25;
    let forged_slots = NodeUpdate::SlotsChanged {
        node: victim_id,
        incarnation: forged_slots_inc,
        config_epoch: 500,
        slots: vec![],
    };
    peer.apply_updates(vec![forged_slots.clone()]);
    assert!(peer.members[&victim_id].slots.is_empty());
    assert_eq!(peer.members[&victim_id].config_epoch, 500);

    victim.apply_updates(vec![forged_slots]);
    let after_slots_inc = forged_slots_inc + 1;
    assert_eq!(victim.local_incarnation(), after_slots_inc);
    assert_eq!(
        victim.local_config_epoch, 2,
        "forged SlotsChanged must not corrupt local_config_epoch"
    );
    let slots_refutation = victim.collect_updates();
    // Deliver Alive and RoleChanged BEFORE SlotsChanged to verify ordering independence.
    let mut ordered = Vec::new();
    for u in &slots_refutation {
        if matches!(u, NodeUpdate::Alive { .. } | NodeUpdate::RoleChanged { .. }) {
            ordered.push(u.clone());
        }
    }
    for u in &slots_refutation {
        if matches!(u, NodeUpdate::SlotsChanged { .. }) {
            ordered.push(u.clone());
        }
    }
    peer.apply_updates(ordered);
    assert_eq!(peer.members[&victim_id].role, PeerRole::Primary);
    assert_eq!(peer.members[&victim_id].incarnation, after_slots_inc);
    assert_eq!(peer.members[&victim_id].slots, slots);
    assert_eq!(peer.members[&victim_id].config_epoch, 2);

    // 4. Forged SlotsChanged claiming non-empty slots for a Replica victim
    //    refutes with Alive + RoleChanged(Replica) and NEVER queues SlotsChanged.
    let mut rep_victim = engine(7010);
    let mut rep_peer = engine(7011);
    let rep_id = rep_victim.local_id();
    let master_id = NodeId::new();
    let rep_inc = rep_victim.bump_incarnation();
    rep_victim.queue_role_update(rep_id, rep_inc, PeerRole::Replica(Some(master_id)));
    while !rep_victim.collect_updates().is_empty() {}
    rep_peer.add_seed(rep_id, test_addr(7010));
    rep_peer.apply_updates(vec![NodeUpdate::RoleChanged {
        node: rep_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(master_id)),
    }]);

    let forged_promo = NodeUpdate::SlotsChanged {
        node: rep_id,
        incarnation: rep_inc + 10,
        config_epoch: 10,
        slots: slots.clone(),
    };
    rep_peer.apply_updates(vec![forged_promo.clone()]);
    assert_eq!(rep_peer.members[&rep_id].role, PeerRole::Primary);

    rep_victim.apply_updates(vec![forged_promo]);
    assert_eq!(rep_victim.local_role, PeerRole::Replica(Some(master_id)));
    assert_eq!(rep_victim.local_incarnation(), rep_inc + 11);
    let rep_refute = rep_victim.collect_updates();
    assert!(!rep_refute
        .iter()
        .any(|u| matches!(u, NodeUpdate::SlotsChanged { node, .. } if *node == rep_id)));
    rep_peer.apply_updates(rep_refute);
    assert_eq!(
        rep_peer.members[&rep_id].role,
        PeerRole::Replica(Some(master_id))
    );
    assert!(rep_peer.members[&rep_id].slots.is_empty());

    // 5. Post-packet-loss recovery: if forged RoleChanged only reached peer2 and
    //    its dissemination burst was dropped, victim's next routine Ping gets a
    //    refutation hint in Ack and heals peer2 on the following exchange.
    let mut peer2 = engine(7012);
    // Register a CLUSTER MEET placeholder seed so Welcome introduces victim_id fresh.
    peer2.add_seed(NodeId::new(), test_addr(7000));
    let welcomes = victim.handle_message(peer2.create_join_message(), test_addr(7012));
    for (_, welcome) in welcomes {
        peer2.handle_message(welcome, test_addr(7000));
    }
    assert_eq!(peer2.members[&victim_id].role, PeerRole::Primary);
    assert_eq!(peer2.members[&victim_id].slots, slots);
    let silent_forged_inc = victim.local_incarnation() + 20;
    peer2.apply_updates(vec![NodeUpdate::RoleChanged {
        node: victim_id,
        incarnation: silent_forged_inc,
        role: PeerRole::Replica(None),
    }]);
    while !peer2.collect_updates().is_empty() {}
    while !victim.collect_updates().is_empty() {}
    assert_eq!(peer2.members[&victim_id].role, PeerRole::Replica(None));

    register_direct_probe(&mut victim, 10, peer2.local_id(), test_addr(7012));
    let ping_updates = victim.updates_for(peer2.local_id());
    let acks = peer2.handle_message(
        GossipMessage::Ping {
            seq: 10,
            sender: victim_id,
            repl_offset: 0,
            updates: ping_updates,
        },
        test_addr(7000),
    );
    for (_, ack) in acks {
        victim.handle_message(ack, test_addr(7012));
    }
    assert_eq!(victim.local_incarnation(), silent_forged_inc + 1);
    let heal_updates = victim.updates_for(peer2.local_id());
    peer2.handle_message(
        GossipMessage::Ping {
            seq: 11,
            sender: victim_id,
            repl_offset: 0,
            updates: heal_updates,
        },
        test_addr(7000),
    );
    assert_eq!(peer2.members[&victim_id].role, PeerRole::Primary);
    assert_eq!(peer2.members[&victim_id].slots, slots);
    assert_eq!(peer2.members[&victim_id].incarnation, silent_forged_inc + 1);

    // 6. Implausible self-targeted forged updates past MAX_INCARNATION_JUMP are
    //    rejected without raising local_incarnation.
    while !victim.collect_updates().is_empty() {}
    let before = victim.local_incarnation();
    let too_far = before + MAX_INCARNATION_JUMP + 1;
    victim.apply_updates(vec![
        NodeUpdate::RoleChanged {
            node: victim_id,
            incarnation: too_far,
            role: PeerRole::Replica(None),
        },
        NodeUpdate::Alive {
            node: victim_id,
            addr: test_addr(9999),
            incarnation: too_far,
        },
        NodeUpdate::SlotsChanged {
            node: victim_id,
            incarnation: too_far,
            config_epoch: 999,
            slots: vec![],
        },
    ]);
    assert_eq!(victim.local_incarnation(), before);
    assert!(victim.collect_updates().is_empty());
}

#[test]
fn legitimate_failover_promotion_converges_across_cluster_and_resists_stale_updates() {
    let mut replica = engine(7000);
    let mut voter1 = engine(7001);
    let mut voter2 = engine(7002);
    let replica_id = replica.local_id();
    let primary_id = NodeId::new();
    let promoted_slots = vec![SlotRange::new(0, 5460)];

    voter1.add_seed(replica_id, test_addr(7000));
    voter2.add_seed(replica_id, test_addr(7000));

    // Replica starts as Replica(primary_id) at inc=2 on both voters.
    let rep_inc = replica.bump_incarnation();
    assert_eq!(rep_inc, 2);
    replica.queue_role_update(replica_id, rep_inc, PeerRole::Replica(Some(primary_id)));
    let rep_update = NodeUpdate::RoleChanged {
        node: replica_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(primary_id)),
    };
    voter1.apply_updates(vec![rep_update.clone()]);
    voter2.apply_updates(vec![rep_update.clone()]);

    // Intervening Alive refutation raises replica to inc=3 on voter1.
    replica.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: voter1.local_id(),
            repl_offset: 0,
            updates: vec![NodeUpdate::Suspect {
                node: replica_id,
                incarnation: rep_inc,
            }],
        },
        test_addr(7001),
    );
    let alive_inc = replica.local_incarnation();
    assert_eq!(alive_inc, 3);
    voter1.apply_updates(vec![NodeUpdate::Alive {
        node: replica_id,
        addr: test_addr(7000),
        incarnation: alive_inc,
    }]);
    voter1.take_events();
    voter2.take_events();

    // Legitimate failover promotion (mirrors failover.rs::announce_promotion):
    // bump incarnation first, queue RoleChanged(Primary), then set_local_slots
    // and send SlotsAnnounce at the bumped incarnation.
    let promo_inc = replica.bump_incarnation();
    assert_eq!(promo_inc, 4);
    replica.queue_role_update(replica_id, promo_inc, PeerRole::Primary);
    replica.set_local_slots(promoted_slots.clone(), 3);

    let slots_announce = GossipMessage::SlotsAnnounce {
        sender: replica_id,
        incarnation: promo_inc,
        config_epoch: 3,
        slots: promoted_slots.clone(),
    };
    let role_promo = NodeUpdate::RoleChanged {
        node: replica_id,
        incarnation: promo_inc,
        role: PeerRole::Primary,
    };

    // Voter 1 receives SlotsAnnounce BEFORE RoleChanged (even after Alive(3)).
    voter1.handle_message(slots_announce.clone(), test_addr(7000));
    assert_eq!(voter1.members[&replica_id].role, PeerRole::Primary);
    assert_eq!(voter1.members[&replica_id].slots, promoted_slots);
    assert_eq!(voter1.members[&replica_id].config_epoch, 3);
    assert_eq!(voter1.members[&replica_id].incarnation, promo_inc);
    let voter1_events = voter1.take_events();
    assert!(voter1_events.contains(&GossipEvent::RoleChanged {
        node: replica_id,
        role: PeerRole::Primary,
    }));
    assert!(voter1_events.contains(&GossipEvent::SlotsChanged {
        node: replica_id,
        slots: promoted_slots.clone(),
        config_epoch: 3,
        authoritative_refutation: false,
    }));
    voter1.apply_updates(vec![role_promo.clone()]);
    assert_eq!(voter1.members[&replica_id].role, PeerRole::Primary);

    // Voter 2 receives RoleChanged BEFORE SlotsAnnounce.
    voter2.apply_updates(vec![role_promo]);
    assert_eq!(voter2.members[&replica_id].role, PeerRole::Primary);
    voter2.handle_message(slots_announce, test_addr(7000));
    assert_eq!(voter2.members[&replica_id].role, PeerRole::Primary);
    assert_eq!(voter2.members[&replica_id].slots, promoted_slots);
    assert_eq!(voter2.members[&replica_id].config_epoch, 3);

    // Delayed old RoleChanged(Replica, inc=2) cannot demote either voter.
    voter1.take_events();
    voter2.take_events();
    voter1.apply_updates(vec![rep_update.clone()]);
    voter2.apply_updates(vec![rep_update]);
    assert_eq!(voter1.members[&replica_id].role, PeerRole::Primary);
    assert_eq!(voter2.members[&replica_id].role, PeerRole::Primary);
    assert!(voter1.take_events().is_empty());
    assert!(voter2.take_events().is_empty());
}

#[test]
fn unsolicited_and_mismatched_acks_are_rejected_while_indirect_relays_succeed() {
    let mut g = engine(7000);
    let known = NodeId::new();
    let known_addr = test_addr(7001);
    g.add_known_node(known, known_addr, PeerRole::Primary, vec![], 0);
    g.take_events();

    // 1. Unsolicited Ack from an unknown sender must not insert the sender,
    //    apply piggybacked updates, or emit events.
    let rogue = NodeId::new();
    let injected = NodeId::new();
    let res = g.handle_message(
        GossipMessage::Ack {
            seq: 42,
            sender: rogue,
            repl_offset: 999,
            updates: vec![NodeUpdate::Alive {
                node: injected,
                addr: test_addr(7099),
                incarnation: 1,
            }],
        },
        test_addr(7098),
    );
    assert!(res.is_empty());
    assert!(!g.members.contains_key(&rogue));
    assert!(!g.members.contains_key(&injected));
    assert!(g.take_events().is_empty());

    // 2. Unsolicited Ack from a known member with no pending probe must not
    //    apply updates or overwrite repl_offset.
    g.handle_message(
        GossipMessage::Ack {
            seq: 42,
            sender: known,
            repl_offset: 777,
            updates: vec![NodeUpdate::Alive {
                node: injected,
                addr: test_addr(7099),
                incarnation: 1,
            }],
        },
        known_addr,
    );
    assert_eq!(g.members[&known].repl_offset, 0);
    assert!(!g.members.contains_key(&injected));
    assert!(g.take_events().is_empty());

    // 3. Direct pending probe rejects wrong source addr AND wrong sender ID
    //    for an established (non-pending-join) member without consuming the probe.
    register_direct_probe(&mut g, 7, known, known_addr);
    g.handle_message(
        GossipMessage::Ack {
            seq: 7,
            sender: known,
            repl_offset: 111,
            updates: vec![],
        },
        test_addr(7999),
    );
    assert!(g.pending_probes.contains_key(&7));
    assert_eq!(g.members[&known].repl_offset, 0);

    g.handle_message(
        GossipMessage::Ack {
            seq: 7,
            sender: rogue,
            repl_offset: 222,
            updates: vec![],
        },
        known_addr,
    );
    assert!(g.pending_probes.contains_key(&7));
    assert!(!g.members.contains_key(&rogue));

    // Matching Ack completes and consumes the probe; duplicate replay is dropped.
    g.handle_message(
        GossipMessage::Ack {
            seq: 7,
            sender: known,
            repl_offset: 333,
            updates: vec![],
        },
        known_addr,
    );
    assert!(!g.pending_probes.contains_key(&7));
    assert_eq!(g.members[&known].repl_offset, 333);

    g.handle_message(
        GossipMessage::Ack {
            seq: 7,
            sender: known,
            repl_offset: 444,
            updates: vec![],
        },
        known_addr,
    );
    assert_eq!(g.members[&known].repl_offset, 333);

    // 4. Full 3-node indirect PingReq -> Ping -> Ack -> relayed Ack succeeds,
    //    while mismatched relay Acks are rejected without consuming pending state.
    let cfg = GossipConfig {
        probe_timeout: Duration::from_millis(0),
        indirect_probes: 1,
        ..GossipConfig::default()
    };
    let mut requester = engine_with_config(7100, cfg);
    let mut relay = engine(7101);
    let mut target = engine(7102);
    let (req_id, relay_id, target_id) = (requester.local_id(), relay.local_id(), target.local_id());
    let (req_addr, relay_addr, target_addr) = (test_addr(7100), test_addr(7101), test_addr(7102));

    requester.add_known_node(relay_id, relay_addr, PeerRole::Primary, vec![], 0);
    requester.add_known_node(target_id, target_addr, PeerRole::Primary, vec![], 0);
    relay.add_known_node(req_id, req_addr, PeerRole::Primary, vec![], 0);
    relay.add_known_node(target_id, target_addr, PeerRole::Primary, vec![], 0);
    target.add_known_node(relay_id, relay_addr, PeerRole::Primary, vec![], 0);

    // Simulate a timed-out direct probe to target on requester.
    requester.pending_probes.insert(
        100,
        PendingProbe {
            target: target_id,
            sent_at: Instant::now() - Duration::from_secs(1),
            mode: ProbeMode::Direct { target_addr },
        },
    );
    let out = requester.check_probe_timeouts(Instant::now());
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0, relay_addr);
    let GossipMessage::PingReq {
        seq: indirect_seq, ..
    } = out[0].1
    else {
        panic!("expected PingReq");
    };

    // Relay forwards a Ping to target.
    let relayed_pings = relay.handle_message(out[0].1.clone(), req_addr);
    assert_eq!(relayed_pings.len(), 1);
    assert_eq!(relayed_pings[0].0, target_addr);
    let GossipMessage::Ping { seq: relay_seq, .. } = relayed_pings[0].1 else {
        panic!("expected Ping");
    };

    // Spoofed Ack to relay with wrong sender or wrong addr is rejected and keeps relay entry.
    assert!(relay
        .handle_message(
            GossipMessage::Ack {
                seq: relay_seq,
                sender: rogue,
                repl_offset: 0,
                updates: vec![],
            },
            target_addr,
        )
        .is_empty());
    assert!(relay
        .handle_message(
            GossipMessage::Ack {
                seq: relay_seq,
                sender: target_id,
                repl_offset: 0,
                updates: vec![],
            },
            test_addr(7999),
        )
        .is_empty());
    assert!(relay.relay_pending.contains_key(&relay_seq));

    // Genuine Ack from target triggers relay forwarding to requester.
    let target_acks = target.handle_message(relayed_pings[0].1.clone(), relay_addr);
    assert_eq!(target_acks.len(), 1);
    let forwarded = relay.handle_message(target_acks[0].1.clone(), target_addr);
    assert_eq!(forwarded.len(), 1);
    assert_eq!(forwarded[0].0, req_addr);
    assert!(relay.relay_pending.is_empty());

    // Spoofed indirect Ack to requester from wrong addr or non-relay sender is rejected.
    requester.handle_message(
        GossipMessage::Ack {
            seq: indirect_seq,
            sender: target_id,
            repl_offset: 0,
            updates: vec![],
        },
        target_addr,
    );
    requester.handle_message(
        GossipMessage::Ack {
            seq: indirect_seq,
            sender: relay_id,
            repl_offset: 0,
            updates: vec![],
        },
        test_addr(7999),
    );
    assert!(requester.pending_probes.contains_key(&indirect_seq));

    // Legitimate relayed Ack from relay completes the indirect probe.
    requester.handle_message(forwarded[0].1.clone(), relay_addr);
    assert!(!requester.pending_probes.contains_key(&indirect_seq));
    assert_eq!(requester.members[&target_id].state, MemberStatus::Alive);
}

#[test]
fn acks_past_the_rate_limit_are_dropped() {
    let mut g = engine(7000);
    let peer = NodeId::new();
    let peer_addr = test_addr(7001);
    g.add_known_node(peer, peer_addr, PeerRole::Primary, vec![], 0);

    let total = u64::from(MAX_ACKS_PER_SEC) + 1;
    for seq in 1..=total {
        register_direct_probe(&mut g, seq, peer, peer_addr);
    }

    for seq in 1..=u64::from(MAX_ACKS_PER_SEC) {
        g.handle_message(
            GossipMessage::Ack {
                seq,
                sender: peer,
                repl_offset: seq,
                updates: vec![],
            },
            peer_addr,
        );
        assert!(!g.pending_probes.contains_key(&seq));
    }
    assert_eq!(g.members[&peer].repl_offset, u64::from(MAX_ACKS_PER_SEC));

    // Next Ack exceeds MAX_ACKS_PER_SEC and is dropped without mutating state.
    g.handle_message(
        GossipMessage::Ack {
            seq: total,
            sender: peer,
            repl_offset: total,
            updates: vec![],
        },
        peer_addr,
    );
    assert!(g.pending_probes.contains_key(&total));
    assert_eq!(g.members[&peer].repl_offset, u64::from(MAX_ACKS_PER_SEC));
}

#[test]
fn ping_reqs_past_the_rate_limit_are_dropped() {
    let mut g = engine(7000);
    let requester = NodeId::new();
    let target = NodeId::new();
    g.add_seed(target, test_addr(7009));

    let ping_req = |seq, sender| GossipMessage::PingReq {
        seq,
        sender,
        target,
        target_addr: test_addr(7009),
    };

    for seq in 0..u64::from(MAX_PING_REQS_PER_SEC) {
        assert_eq!(
            g.handle_message(ping_req(seq, requester), test_addr(7001))
                .len(),
            1
        );
    }

    // Excess PingReq is dropped and must not insert an unknown sender.
    let late_sender = NodeId::new();
    assert!(g
        .handle_message(ping_req(9999, late_sender), test_addr(7002))
        .is_empty());
    assert!(!g.members.contains_key(&late_sender));
    assert_eq!(g.relay_pending.len(), MAX_PING_REQS_PER_SEC as usize);
}

#[test]
fn slots_announce_past_the_rate_limit_are_dropped() {
    let mut g = engine(7000);
    let peer = NodeId::new();
    let peer_addr = test_addr(7001);
    g.add_known_node(peer, peer_addr, PeerRole::Primary, vec![], 0);
    g.take_events();

    for i in 1..=u64::from(MAX_SLOTS_ANNOUNCE_PER_SEC) {
        g.handle_message(
            GossipMessage::SlotsAnnounce {
                sender: peer,
                incarnation: i,
                config_epoch: i,
                slots: vec![SlotRange::single(i as u16)],
            },
            peer_addr,
        );
    }
    assert_eq!(g.take_events().len(), MAX_SLOTS_ANNOUNCE_PER_SEC as usize);
    assert_eq!(
        g.members[&peer].config_epoch,
        u64::from(MAX_SLOTS_ANNOUNCE_PER_SEC)
    );

    let extra = u64::from(MAX_SLOTS_ANNOUNCE_PER_SEC) + 1;
    g.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: peer,
            incarnation: extra,
            config_epoch: extra,
            slots: vec![SlotRange::single(extra as u16)],
        },
        peer_addr,
    );
    assert!(g.take_events().is_empty());
    assert_eq!(
        g.members[&peer].config_epoch,
        u64::from(MAX_SLOTS_ANNOUNCE_PER_SEC)
    );
}

#[test]
fn slots_announce_rejects_unknown_and_spoofed_senders() {
    let mut g = engine(7000);
    let local = g.local_id();
    let peer = NodeId::new();
    let peer_addr = test_addr(7001);
    g.add_known_node(peer, peer_addr, PeerRole::Primary, vec![], 0);
    g.take_events();

    // 1. Unknown sender is rejected without inserting into members.
    let unknown = NodeId::new();
    g.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: unknown,
            incarnation: 1,
            config_epoch: 5,
            slots: vec![SlotRange::new(0, 99)],
        },
        test_addr(7002),
    );
    assert!(!g.members.contains_key(&unknown));
    assert!(g.take_events().is_empty());

    // 2. Spoofed SlotsAnnounce naming a known peer from a mismatched address is rejected.
    g.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: peer,
            incarnation: 2,
            config_epoch: 10,
            slots: vec![SlotRange::new(0, 99)],
        },
        test_addr(7999),
    );
    assert!(g.members[&peer].slots.is_empty());
    assert_eq!(g.members[&peer].config_epoch, 0);
    assert!(g.take_events().is_empty());

    // 3. Spoofed SlotsAnnounce naming local_id is rejected without bumping incarnation.
    let local_inc_before = g.local_incarnation();
    g.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: local,
            incarnation: local_inc_before + 5,
            config_epoch: 99,
            slots: vec![SlotRange::new(0, 99)],
        },
        test_addr(7999),
    );
    assert_eq!(g.local_incarnation(), local_inc_before);
    assert!(g.take_events().is_empty());

    // 4. Legitimate SlotsAnnounce from the peer's verified address is accepted.
    let slots = vec![SlotRange::new(0, 99)];
    g.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: peer,
            incarnation: 2,
            config_epoch: 10,
            slots: slots.clone(),
        },
        peer_addr,
    );
    assert_eq!(g.members[&peer].slots, slots);
    assert_eq!(g.members[&peer].config_epoch, 10);
    assert_eq!(
        g.take_events(),
        vec![GossipEvent::SlotsChanged {
            node: peer,
            slots,
            config_epoch: 10,
            authoritative_refutation: false,
        }]
    );
}

#[test]
fn routine_alive_refutation_does_not_amplify_role_changed() {
    let mut primary = engine(7000);
    let mut replica = engine(7001);
    let mut observer = engine(7002);
    let (p_id, r_id, o_id) = (primary.local_id(), replica.local_id(), observer.local_id());

    primary.add_known_node(o_id, test_addr(7002), PeerRole::Primary, vec![], 0);
    replica.add_known_node(o_id, test_addr(7002), PeerRole::Primary, vec![], 0);
    observer.add_known_node(p_id, test_addr(7000), PeerRole::Primary, vec![], 0);
    observer.add_known_node(r_id, test_addr(7001), PeerRole::Primary, vec![], 0);

    // Establish replica's role at inc=2 on observer (genuine change -> relayed once).
    let rep_inc = replica.bump_incarnation();
    replica.queue_role_update(r_id, rep_inc, PeerRole::Replica(Some(p_id)));
    observer.apply_updates(vec![NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: rep_inc,
        role: PeerRole::Replica(Some(p_id)),
    }]);
    assert_eq!(observer.members[&r_id].role, PeerRole::Replica(Some(p_id)));
    assert!(observer
        .collect_updates()
        .contains(&NodeUpdate::RoleChanged {
            node: r_id,
            incarnation: rep_inc,
            role: PeerRole::Replica(Some(p_id)),
        }));
    while !observer.collect_updates().is_empty() {}
    observer.take_events();

    // 1. Primary refutes suspicion multiple times (inc 1 -> 2 -> 3): observer
    //    advances role_incarnations but must NOT relay RoleChanged waves.
    for expected_inc in 2..=3 {
        let sus_inc = primary.local_incarnation();
        primary.apply_updates(vec![NodeUpdate::Suspect {
            node: p_id,
            incarnation: sus_inc,
        }]);
        assert_eq!(primary.local_incarnation(), expected_inc);
        let updates = primary.updates_for(o_id);
        assert!(updates.contains(&NodeUpdate::RoleChanged {
            node: p_id,
            incarnation: expected_inc,
            role: PeerRole::Primary,
        }));
        observer.apply_updates(updates);
        assert_eq!(
            observer.role_incarnations.get(&p_id).copied(),
            Some(expected_inc)
        );
        let relayed = observer.collect_updates();
        assert!(
            !relayed
                .iter()
                .any(|u| matches!(u, NodeUpdate::RoleChanged { node, .. } if *node == p_id)),
            "routine Primary Alive refutation must not relay RoleChanged: {relayed:?}"
        );
        while !observer.collect_updates().is_empty() {}
        assert!(observer.take_events().is_empty());
    }

    // 2. Replica refutes suspicion multiple times (inc 2 -> 3 -> 4): observer
    //    already knows Replica(Some(p_id)), so it must NOT relay RoleChanged.
    for expected_inc in 3..=4 {
        let sus_inc = replica.local_incarnation();
        replica.apply_updates(vec![NodeUpdate::Suspect {
            node: r_id,
            incarnation: sus_inc,
        }]);
        assert_eq!(replica.local_incarnation(), expected_inc);
        let updates = replica.updates_for(o_id);
        assert!(updates.contains(&NodeUpdate::RoleChanged {
            node: r_id,
            incarnation: expected_inc,
            role: PeerRole::Replica(Some(p_id)),
        }));
        observer.apply_updates(updates);
        assert_eq!(
            observer.role_incarnations.get(&r_id).copied(),
            Some(expected_inc)
        );
        let relayed = observer.collect_updates();
        assert!(
            !relayed
                .iter()
                .any(|u| matches!(u, NodeUpdate::RoleChanged { node, .. } if *node == r_id)),
            "routine Replica Alive refutation must not relay RoleChanged: {relayed:?}"
        );
        while !observer.collect_updates().is_empty() {}
        assert!(observer.take_events().is_empty());
    }

    // 3. First certified observation of a non-primary role previously learned
    //    with incarnation=0 via Welcome relays once, then stops on refutation.
    let mut joiner = engine(7003);
    let seed = NodeId::new();
    joiner.add_seed(seed, test_addr(7010));
    joiner.handle_message(
        GossipMessage::Welcome {
            sender: seed,
            members: vec![MemberInfo {
                id: r_id,
                addr: test_addr(7001),
                incarnation: 0,
                role: PeerRole::Replica(Some(p_id)),
                config_epoch: 0,
                slots: vec![],
            }],
        },
        test_addr(7010),
    );
    while !joiner.collect_updates().is_empty() {}
    joiner.apply_updates(vec![NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: 1,
        role: PeerRole::Replica(Some(p_id)),
    }]);
    assert!(joiner.collect_updates().contains(&NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: 1,
        role: PeerRole::Replica(Some(p_id)),
    }));
    while !joiner.collect_updates().is_empty() {}
    joiner.apply_updates(vec![NodeUpdate::RoleChanged {
        node: r_id,
        incarnation: 2,
        role: PeerRole::Replica(Some(p_id)),
    }]);
    assert!(joiner.collect_updates().is_empty());
}

#[test]
fn slots_announce_before_role_changed_promotes_cluster_state_even_when_slots_superseded() {
    let mut observer = engine(7000);
    let local_id = observer.local_id();
    let failed_primary = NodeId::new();
    let promoted = NodeId::new();
    let newer_winner = NodeId::new();
    let promoted_addr = test_addr(7002);
    let slots = vec![SlotRange::new(0, 5460)];

    observer.add_known_node(
        promoted,
        promoted_addr,
        PeerRole::Replica(Some(failed_primary)),
        vec![],
        1,
    );
    observer.take_events();

    // Build a matching ClusterState where `newer_winner` ALREADY owns the
    // slots at higher config_epoch=10, while `promoted` is still a Replica.
    let mut state = ClusterState::new(local_id);
    let mut local_node = ClusterNode::new_primary(local_id, test_addr(6379));
    local_node.set_myself();
    state.add_node(local_node);
    state.add_node(ClusterNode::new_primary(failed_primary, test_addr(6380)));
    state.add_node(ClusterNode::new_replica(
        promoted,
        test_addr(6381),
        failed_primary,
        DEFAULT_BUS_PORT_OFFSET,
    ));
    state.add_node(ClusterNode::new_primary(newer_winner, test_addr(6382)));
    let winner_res = state.apply_slot_claim(newer_winner, &slots, 10);
    assert!(winner_res.changed);
    assert_eq!(state.nodes[&promoted].role, NodeRole::Replica);

    // Promoted replica sends SlotsAnnounce at inc=4, epoch=5 BEFORE RoleChanged(4, Primary).
    observer.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: promoted,
            incarnation: 4,
            config_epoch: 5,
            slots: slots.clone(),
        },
        promoted_addr,
    );
    let events = observer.take_events();
    assert_eq!(
        events,
        vec![
            GossipEvent::RoleChanged {
                node: promoted,
                role: PeerRole::Primary,
            },
            GossipEvent::SlotsChanged {
                node: promoted,
                slots: slots.clone(),
                config_epoch: 5,
                authoritative_refutation: false,
            },
        ]
    );

    // Apply all emitted events to ClusterState (mirroring ClusterCoordinator).
    let mut saw_slot_change = false;
    for event in events {
        match event {
            GossipEvent::RoleChanged { node, role } => {
                if let Some(n) = state.nodes.get_mut(&node) {
                    n.role = role.node_role();
                    n.replicates = role.replicates();
                }
            }
            GossipEvent::SlotsChanged {
                node,
                slots,
                config_epoch,
                authoritative_refutation,
            } => {
                let res = state.apply_slot_claim_with_refutation(
                    node,
                    &slots,
                    config_epoch,
                    authoritative_refutation,
                );
                saw_slot_change |= res.changed;
            }
            _ => {}
        }
    }

    // Even though the slot claim lost to epoch 10 (`res.changed == false`),
    // ClusterState and GossipEngine both agree `promoted` is now a Primary.
    assert!(!saw_slot_change);
    assert_eq!(state.slot_map.owner(0), Some(newer_winner));
    assert_eq!(state.nodes[&promoted].role, NodeRole::Primary);
    assert_eq!(state.nodes[&promoted].replicates, None);
    assert!(state.nodes[&promoted].slots.is_empty());

    // Subsequent RoleChanged(Primary, inc=4) is deduplicated cleanly.
    observer.apply_updates(vec![NodeUpdate::RoleChanged {
        node: promoted,
        incarnation: 4,
        role: PeerRole::Primary,
    }]);
    assert!(observer.take_events().is_empty());
    assert_eq!(observer.members[&promoted].role, PeerRole::Primary);

    // Verify idempotency when a replica's SlotsAnnounce DOES win slots (epoch 12 > 10):
    let promoted2 = NodeId::new();
    let promoted2_addr = test_addr(7003);
    observer.add_known_node(
        promoted2,
        promoted2_addr,
        PeerRole::Replica(Some(failed_primary)),
        vec![],
        1,
    );
    state.add_node(ClusterNode::new_replica(
        promoted2,
        test_addr(6383),
        failed_primary,
        DEFAULT_BUS_PORT_OFFSET,
    ));
    observer.take_events();

    observer.handle_message(
        GossipMessage::SlotsAnnounce {
            sender: promoted2,
            incarnation: 4,
            config_epoch: 12,
            slots: slots.clone(),
        },
        promoted2_addr,
    );
    let win_events = observer.take_events();
    assert_eq!(
        win_events,
        vec![
            GossipEvent::RoleChanged {
                node: promoted2,
                role: PeerRole::Primary,
            },
            GossipEvent::SlotsChanged {
                node: promoted2,
                slots: slots.clone(),
                config_epoch: 12,
                authoritative_refutation: false,
            },
        ]
    );
    for event in win_events {
        match event {
            GossipEvent::RoleChanged { node, role } => {
                if let Some(n) = state.nodes.get_mut(&node) {
                    n.role = role.node_role();
                    n.replicates = role.replicates();
                }
            }
            GossipEvent::SlotsChanged {
                node,
                slots,
                config_epoch,
                authoritative_refutation,
            } => {
                let res = state.apply_slot_claim_with_refutation(
                    node,
                    &slots,
                    config_epoch,
                    authoritative_refutation,
                );
                assert!(res.changed);
            }
            _ => {}
        }
    }
    assert_eq!(state.nodes[&promoted2].role, NodeRole::Primary);
    assert_eq!(state.nodes[&promoted2].replicates, None);
    assert_eq!(state.nodes[&promoted2].slots, slots);
    assert_eq!(state.slot_map.owner(0), Some(promoted2));
}

#[test]
fn ping_from_spoofed_address_does_not_overwrite_repl_offset() {
    let mut g = engine(7000);
    let replica = NodeId::new();
    g.add_seed(replica, test_addr(7001));

    // Legitimate ping from replica's real address updates repl_offset.
    g.handle_message(
        GossipMessage::Ping {
            seq: 1,
            sender: replica,
            repl_offset: 500,
            updates: vec![],
        },
        test_addr(7001),
    );
    assert_eq!(g.members[&replica].repl_offset, 500);

    // Spoofed ping claiming to be `replica` from an attacker address must NOT alter repl_offset.
    g.handle_message(
        GossipMessage::Ping {
            seq: 2,
            sender: replica,
            repl_offset: 999_999,
            updates: vec![],
        },
        test_addr(7999),
    );
    assert_eq!(g.members[&replica].repl_offset, 500);
}

#[test]
fn welcome_with_poisoned_local_slots_or_epoch_triggers_self_refutation() {
    let mut empty_primary = engine(7000);
    let local_id = empty_primary.local_id();
    let seed_id = NodeId::new();
    empty_primary.add_seed(seed_id, test_addr(7001));

    // Seed sends a Welcome claiming this empty-slot primary owns slots [0..=99] at epoch 50.
    empty_primary.handle_message(
        GossipMessage::Welcome {
            sender: seed_id,
            members: vec![MemberInfo {
                id: local_id,
                addr: test_addr(7000),
                incarnation: 1,
                role: PeerRole::Primary,
                config_epoch: 50,
                slots: vec![SlotRange::new(0, 99)],
            }],
        },
        test_addr(7001),
    );

    assert_eq!(empty_primary.local_incarnation(), 2);
    let queued = empty_primary.collect_updates();
    assert!(queued.contains(&NodeUpdate::SlotsChanged {
        node: local_id,
        incarnation: 2,
        config_epoch: 0,
        slots: vec![],
    }));
}

#[test]
fn empty_slot_primary_clears_poisoned_slots_and_cluster_state_converges() {
    let mut victim = engine(7000);
    let mut peer = engine(7001);
    let victim_id = victim.local_id();
    let peer_id = peer.local_id();
    victim.add_seed(peer_id, test_addr(7001));
    peer.add_seed(victim_id, test_addr(7000));

    let mut peer_state = ClusterState::new(peer_id);
    let mut local_node = ClusterNode::new_primary(peer_id, test_addr(6380));
    local_node.set_myself();
    peer_state.add_node(local_node);
    peer_state.add_node(ClusterNode::new_primary(victim_id, test_addr(6379)));

    // Attacker poisons `peer` with forged slots + inflated epoch for empty-slot primary `victim`.
    peer.apply_updates(vec![NodeUpdate::SlotsChanged {
        node: victim_id,
        incarnation: 5,
        config_epoch: 999,
        slots: vec![SlotRange::new(0, 100)],
    }]);
    for event in peer.take_events() {
        if let GossipEvent::SlotsChanged {
            node,
            slots,
            config_epoch,
            authoritative_refutation,
        } = event
        {
            peer_state.apply_slot_claim_with_refutation(
                node,
                &slots,
                config_epoch,
                authoritative_refutation,
            );
        }
    }
    assert_eq!(peer.members[&victim_id].config_epoch, 999);
    assert_eq!(peer_state.nodes[&victim_id].config_epoch, 999);
    assert_eq!(peer_state.slot_map.owner(50), Some(victim_id));

    // Empty-slot primary `victim` probes `peer` via anti-entropy Ping (which now carries
    // empty SlotsChanged); `peer` returns a unicast refutation hint in its Ack.
    let ping_updates = victim.updates_for(peer_id);
    assert!(ping_updates.iter().any(|u| matches!(
        u,
        NodeUpdate::SlotsChanged { node, slots, .. } if *node == victim_id && slots.is_empty()
    )));
    register_direct_probe(&mut victim, 42, peer_id, test_addr(7001));
    let replies = peer.handle_message(
        GossipMessage::Ping {
            seq: 42,
            sender: victim_id,
            repl_offset: 0,
            updates: ping_updates,
        },
        test_addr(7000),
    );
    assert_eq!(replies.len(), 1);

    // `victim` handles Ack, refutes at incarnation 6 with empty slots & epoch 0.
    victim.handle_message(replies[0].1.clone(), test_addr(7001));
    assert_eq!(victim.local_incarnation(), 6);
    let refutation = victim.collect_updates();
    assert!(refutation.contains(&NodeUpdate::SlotsChanged {
        node: victim_id,
        incarnation: 6,
        config_epoch: 0,
        slots: vec![],
    }));

    // Deliver refutation to `peer`; `GossipEngine` emits authoritative_refutation: true
    // so `ClusterState` resets `victim`'s config_epoch and unassigns poisoned slots too.
    peer.apply_updates(refutation);
    assert_eq!(peer.members[&victim_id].config_epoch, 0);
    assert!(peer.members[&victim_id].slots.is_empty());
    let events = peer.take_events();
    assert!(events.contains(&GossipEvent::SlotsChanged {
        node: victim_id,
        slots: vec![],
        config_epoch: 0,
        authoritative_refutation: true,
    }));
    for event in events {
        if let GossipEvent::SlotsChanged {
            node,
            slots,
            config_epoch,
            authoritative_refutation,
        } = event
        {
            let res = peer_state.apply_slot_claim_with_refutation(
                node,
                &slots,
                config_epoch,
                authoritative_refutation,
            );
            assert!(res.changed);
        }
    }
    assert_eq!(peer_state.nodes[&victim_id].config_epoch, 0);
    assert!(peer_state.nodes[&victim_id].slots.is_empty());
    assert_eq!(peer_state.slot_map.owner(50), None);
}
