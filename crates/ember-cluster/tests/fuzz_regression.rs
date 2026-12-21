//! Deterministic fuzz and tampering regression tests for `ember-cluster`.
//!
//! Uses a fixed-seed xorshift64 PRNG (zero extra dependencies) to exercise
//! truncation, single-bit tampering, replay/clock-skew checks, OOM-attempt
//! headers, `nodes.conf` parsing, and forged-epoch topology invariants on every
//! `cargo test`.

use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{BufMut, BytesMut};
use ember_cluster::{
    ClusterError, ClusterNode, ClusterSecret, ClusterState, Election, ElectionMessage,
    GossipMessage, MemberInfo, NodeId, NodeRole, NodeUpdate, PeerRole, SlotRange, MAX_CONFIG_EPOCH,
    MAX_MESSAGE_AGE, SLOT_COUNT, TAG_LEN,
};

/// Deterministic xorshift64 PRNG for reproducible fuzz regression runs.
struct XorShift64(u64);

impl XorShift64 {
    const fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0xC105_7E40_0000_0001
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_u8(&mut self) -> u8 {
        self.next_u64() as u8
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        if bound <= 1 {
            0
        } else {
            (self.next_u64() as usize) % bound
        }
    }

    fn random_bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.next_usize(max_len + 1);
        (0..len).map(|_| self.next_u8()).collect()
    }

    fn mutate(&mut self, base: &[u8]) -> Vec<u8> {
        let mut out = base.to_vec();
        let ops = 1 + self.next_usize(4);
        for _ in 0..ops {
            match self.next_usize(5) {
                0 if !out.is_empty() => {
                    let idx = self.next_usize(out.len());
                    out[idx] ^= 1u8 << self.next_usize(8);
                }
                1 if !out.is_empty() => {
                    let idx = self.next_usize(out.len());
                    out[idx] = match self.next_usize(5) {
                        0 => 0x00,
                        1 => 0xff,
                        2 => 0x04,
                        3 => 0x06,
                        _ => self.next_u8(),
                    };
                }
                2 if !out.is_empty() => {
                    let new_len = self.next_usize(out.len());
                    out.truncate(new_len);
                }
                3 if out.len() > 1 => {
                    let start = self.next_usize(out.len());
                    let del = 1 + self.next_usize((out.len() - start).min(8));
                    out.drain(start..start + del);
                }
                4 if out.len() < 1024 => {
                    let idx = self.next_usize(out.len() + 1);
                    let extra = self.random_bytes(12);
                    out.splice(idx..idx, extra);
                }
                _ => {}
            }
        }
        out
    }
}

fn addr_v4(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port)
}

fn addr_v6(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port)
}

fn fixed_node_id(byte: u8) -> NodeId {
    NodeId(uuid::Uuid::from_bytes([byte; 16]))
}

fn sample_gossip_messages() -> Vec<GossipMessage> {
    let n1 = fixed_node_id(0x11);
    let n2 = fixed_node_id(0x22);
    let n3 = fixed_node_id(0x33);

    let updates = vec![
        NodeUpdate::Alive {
            node: n1,
            addr: addr_v4(16379),
            incarnation: 7,
        },
        NodeUpdate::Alive {
            node: n2,
            addr: addr_v6(16380),
            incarnation: 8,
        },
        NodeUpdate::Suspect {
            node: n2,
            incarnation: 9,
        },
        NodeUpdate::Dead {
            node: n3,
            incarnation: 10,
        },
        NodeUpdate::SlotsChanged {
            node: n1,
            incarnation: 11,
            config_epoch: 4,
            slots: vec![SlotRange::new(0, 5460), SlotRange::new(16383, 16383)],
        },
        NodeUpdate::RoleChanged {
            node: n1,
            incarnation: 12,
            role: PeerRole::Primary,
        },
        NodeUpdate::RoleChanged {
            node: n2,
            incarnation: 13,
            role: PeerRole::Replica(Some(n1)),
        },
        NodeUpdate::RoleChanged {
            node: n3,
            incarnation: 14,
            role: PeerRole::Replica(None),
        },
    ];

    let members = vec![
        MemberInfo {
            id: n1,
            addr: addr_v4(16379),
            incarnation: 5,
            role: PeerRole::Primary,
            config_epoch: 3,
            slots: vec![SlotRange::new(0, 8191)],
        },
        MemberInfo {
            id: n2,
            addr: addr_v6(16380),
            incarnation: 6,
            role: PeerRole::Replica(Some(n1)),
            config_epoch: 2,
            slots: vec![],
        },
        MemberInfo {
            id: n3,
            addr: addr_v4(16381),
            incarnation: 7,
            role: PeerRole::Primary,
            config_epoch: 4,
            slots: vec![SlotRange::new(8192, SLOT_COUNT - 1)],
        },
    ];

    vec![
        GossipMessage::Ping {
            seq: 1,
            sender: n1,
            repl_offset: 0,
            updates: vec![],
        },
        GossipMessage::Ping {
            seq: 42,
            sender: n1,
            repl_offset: 987_654,
            updates: updates.clone(),
        },
        GossipMessage::PingReq {
            seq: 99,
            sender: n1,
            target: n2,
            target_addr: addr_v4(16380),
        },
        GossipMessage::PingReq {
            seq: 100,
            sender: n1,
            target: n3,
            target_addr: addr_v6(16381),
        },
        GossipMessage::Ack {
            seq: 42,
            sender: n2,
            repl_offset: 123_456,
            updates,
        },
        GossipMessage::Join {
            sender: n2,
            sender_addr: addr_v4(16380),
        },
        GossipMessage::Join {
            sender: n3,
            sender_addr: addr_v6(16381),
        },
        GossipMessage::Welcome {
            sender: n1,
            members: vec![],
        },
        GossipMessage::Welcome {
            sender: n1,
            members,
        },
        GossipMessage::SlotsAnnounce {
            sender: n1,
            incarnation: 15,
            config_epoch: 9,
            slots: vec![SlotRange::new(0, 5460), SlotRange::new(10000, 10005)],
        },
        GossipMessage::Election {
            sender: n2,
            message: ElectionMessage::VoteRequest {
                candidate: n2,
                failed_primary: n1,
                epoch: 12,
                offset: 500_000,
            },
        },
        GossipMessage::Election {
            sender: n3,
            message: ElectionMessage::VoteGranted {
                voter: n3,
                candidate: n2,
                epoch: 12,
            },
        },
    ]
}

#[test]
fn fuzz_gossip_message_decode_truncation_and_mutations() {
    let mut rng = XorShift64::new(0xC105_0001);
    let samples = sample_gossip_messages();
    let mut encoded_samples = Vec::with_capacity(samples.len());

    for msg in &samples {
        let wire = msg.encode();
        let decoded = GossipMessage::decode(&wire).expect("sample message decodes");
        assert_eq!(&decoded, msg);

        // Every strict prefix must fail cleanly without panicking.
        for cut in 0..wire.len() {
            assert!(
                GossipMessage::decode(&wire[..cut]).is_err(),
                "truncated gossip message ({cut}/{}) unexpectedly decoded for {msg:?}",
                wire.len()
            );
        }
        encoded_samples.push(wire.to_vec());
    }

    // Crafted allocation-bomb and invalid-field packets.
    let mut oom_ping = BytesMut::new();
    oom_ping.put_u8(1); // MSG_PING
    oom_ping.put_u64_le(1);
    oom_ping.put_slice(&[0x11; 16]);
    oom_ping.put_u64_le(0);
    oom_ping.put_u16_le(u16::MAX); // exceeds MAX_COLLECTION_COUNT

    let mut oom_welcome = BytesMut::new();
    oom_welcome.put_u8(5); // MSG_WELCOME
    oom_welcome.put_slice(&[0x11; 16]);
    oom_welcome.put_u16_le(u16::MAX);

    let mut oom_slots = BytesMut::new();
    oom_slots.put_u8(6); // MSG_SLOTS_ANNOUNCE
    oom_slots.put_slice(&[0x11; 16]);
    oom_slots.put_u64_le(1);
    oom_slots.put_u64_le(1);
    oom_slots.put_u16_le(u16::MAX); // exceeds MAX_SLOT_RANGES

    let mut bad_slot_range = BytesMut::new();
    bad_slot_range.put_u8(6);
    bad_slot_range.put_slice(&[0x11; 16]);
    bad_slot_range.put_u64_le(1);
    bad_slot_range.put_u64_le(1);
    bad_slot_range.put_u16_le(1);
    bad_slot_range.put_u16_le(500);
    bad_slot_range.put_u16_le(100); // start > end

    let mut oob_slot_range = BytesMut::new();
    oob_slot_range.put_u8(6);
    oob_slot_range.put_slice(&[0x11; 16]);
    oob_slot_range.put_u64_le(1);
    oob_slot_range.put_u64_le(1);
    oob_slot_range.put_u16_le(1);
    oob_slot_range.put_u16_le(0);
    oob_slot_range.put_u16_le(SLOT_COUNT); // out of range

    for bad in [
        &b""[..],
        &b"\x00"[..],
        &b"\xff"[..],
        &oom_ping,
        &oom_welcome,
        &oom_slots,
        &bad_slot_range,
        &oob_slot_range,
    ] {
        assert!(
            GossipMessage::decode(bad).is_err(),
            "adversarial gossip packet unexpectedly decoded"
        );
    }

    // 4,000 mutated corpus messages + pure random packets.
    for i in 0..4_000 {
        let candidate = if i % 3 == 0 {
            rng.random_bytes(256)
        } else {
            let base = &encoded_samples[i % encoded_samples.len()];
            rng.mutate(base)
        };
        if let Ok(msg) = GossipMessage::decode(&candidate) {
            let re = msg.encode();
            assert_eq!(GossipMessage::decode(&re).unwrap(), msg);
        }
    }
}

#[test]
fn fuzz_authenticated_gossip_envelope_tampering_and_replay() {
    let mut rng = XorShift64::new(0xC105_0002);
    let secret = ClusterSecret::from_password("cluster-fuzz-secret");
    let wrong_secret = ClusterSecret::from_password("wrong-cluster-secret");
    let samples = sample_gossip_messages();

    for msg in &samples {
        let signed = msg.encode_authenticated(&secret);
        let decoded = GossipMessage::decode_authenticated(&signed, &secret)
            .expect("freshly signed message verifies");
        assert_eq!(&decoded, msg);

        // Wrong secret must always fail with PermissionDenied.
        let wrong_err = GossipMessage::decode_authenticated(&signed, &wrong_secret).unwrap_err();
        assert_eq!(wrong_err.kind(), ErrorKind::PermissionDenied);

        // Every single-bit flip at every byte position (timestamp, body, HMAC tag)
        // must be rejected with PermissionDenied.
        for offset in 0..signed.len() {
            let mut tampered = signed.to_vec();
            tampered[offset] ^= 0x01;
            let err = GossipMessage::decode_authenticated(&tampered, &secret).unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::PermissionDenied,
                "bit flip at offset {offset}/{} did not fail HMAC auth",
                signed.len()
            );
        }

        // Every strict prefix truncation must fail.
        for cut in 0..signed.len() {
            assert!(
                GossipMessage::decode_authenticated(&signed[..cut], &secret).is_err(),
                "truncated signed packet ({cut}/{}) unexpectedly verified",
                signed.len()
            );
        }

        // Trailing bytes invalidate the HMAC.
        let mut extended = signed.to_vec();
        extended.push(0x00);
        assert_eq!(
            GossipMessage::decode_authenticated(&extended, &secret)
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );
    }

    // Replay / clock-skew resistance: validly signed envelopes outside MAX_MESSAGE_AGE
    // (both stale past and far future) must be rejected with PermissionDenied.
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let skew_ms = MAX_MESSAGE_AGE.as_millis() as u64 + 5_000;
    for forged_ts in [
        now_ms.saturating_sub(skew_ms),
        now_ms.saturating_add(skew_ms),
    ] {
        let mut envelope = BytesMut::new();
        envelope.put_u64_le(forged_ts);
        samples[0].encode_into(&mut envelope);
        let tag = secret.sign(&envelope);
        envelope.extend_from_slice(&tag);
        let err = GossipMessage::decode_authenticated(&envelope, &secret).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }

    // Short / empty / random / mutated envelopes.
    for len in 0..=(8 + TAG_LEN) {
        let zeros = vec![0u8; len];
        assert!(GossipMessage::decode_authenticated(&zeros, &secret).is_err());
    }
    let sample_signed = samples[1].encode_authenticated(&secret).to_vec();
    for i in 0..2_000 {
        let candidate = if i % 2 == 0 {
            rng.mutate(&sample_signed)
        } else {
            rng.random_bytes(256)
        };
        if candidate != sample_signed {
            assert!(GossipMessage::decode_authenticated(&candidate, &secret).is_err());
        }
    }
}

#[test]
fn fuzz_nodes_conf_mutations_and_random() {
    let mut rng = XorShift64::new(0xC105_0003);

    let n1 = fixed_node_id(0x01);
    let n2 = fixed_node_id(0x02);
    let n3 = fixed_node_id(0x03);
    let mut node1 = ClusterNode::new_primary(n1, addr_v4(6379));
    node1.set_myself();
    let mut state = ClusterState::single_node(node1);
    state.slot_map.assign_range(SlotRange::new(8192, 16383), n2);
    state.add_node(ClusterNode::new_primary(n2, addr_v4(6380)));
    state.add_node(ClusterNode::new_replica(n3, addr_v4(6381), n1, 10000));
    state.rebuild_slot_lists();
    state.update_health();

    let base_conf = state.to_nodes_conf(42);
    let (restored, inc) = ClusterState::from_nodes_conf(&base_conf).expect("valid nodes.conf");
    assert_eq!(inc, 42);
    assert_eq!(restored.nodes.len(), 3);

    // 2,000 mutated and random text configs must never panic.
    let base_bytes = base_conf.as_bytes();
    for i in 0..2_000 {
        let raw = if i % 3 == 0 {
            rng.random_bytes(256)
        } else {
            rng.mutate(base_bytes)
        };
        let text = String::from_utf8_lossy(&raw);
        if let Ok((parsed_state, parsed_inc)) = ClusterState::from_nodes_conf(&text) {
            let re_rendered = parsed_state.to_nodes_conf(parsed_inc);
            let _ = ClusterState::from_nodes_conf(&re_rendered)
                .expect("re-rendered nodes.conf must always parse");
        }
    }
}

#[test]
fn fuzz_cluster_topology_forged_epochs_and_elections() {
    let mut rng = XorShift64::new(0xC105_0004);
    let p1 = fixed_node_id(0xA1);
    let p2 = fixed_node_id(0xA2);
    let p3 = fixed_node_id(0xA3);
    let r1 = fixed_node_id(0xB1);

    let mut local = ClusterNode::new_primary(p1, addr_v4(7000));
    local.set_myself();
    let mut state = ClusterState::single_node(local);
    state.add_node(ClusterNode::new_primary(p2, addr_v4(7001)));
    state.add_node(ClusterNode::new_primary(p3, addr_v4(7002)));
    state.add_node(ClusterNode::new_replica(r1, addr_v4(7003), p1, 10000));

    // Advance local epoch and verify forged u64::MAX claims clamp to MAX_CONFIG_EPOCH
    // without overflowing subsequent local bumps.
    state.bump_local_epoch();
    state.apply_slot_claim(p2, &[SlotRange::new(5461, 10922)], u64::MAX);
    assert_eq!(state.config_epoch, MAX_CONFIG_EPOCH);
    assert_eq!(state.nodes[&p2].config_epoch, MAX_CONFIG_EPOCH);

    // Stale epochs cannot overwrite higher-epoch slot ownership.
    let stale_res = state.apply_slot_claim(p3, &[SlotRange::new(5461, 10922)], 1);
    assert!(!stale_res.changed);
    assert_eq!(state.slot_map.owner(6000), Some(p2));

    // `promote_replica_at` must reject stale epochs and epochs > MAX_CONFIG_EPOCH.
    assert!(matches!(
        state.promote_replica_at(r1, 0),
        Err(ClusterError::InvalidEpoch { .. })
    ));
    assert!(matches!(
        state.promote_replica_at(r1, MAX_CONFIG_EPOCH),
        Err(ClusterError::InvalidEpoch { .. })
    ));
    assert!(matches!(
        state.promote_replica_at(r1, u64::MAX),
        Err(ClusterError::InvalidEpoch { .. })
    ));

    // Deterministic stress of slot claims: slot_map and cached node.slots must stay consistent.
    let ids = [p1, p2, p3];
    let mut fresh_local = ClusterNode::new_primary(p1, addr_v4(7000));
    fresh_local.set_myself();
    let mut stress = ClusterState::single_node(fresh_local);
    stress.add_node(ClusterNode::new_primary(p2, addr_v4(7001)));
    stress.add_node(ClusterNode::new_primary(p3, addr_v4(7002)));

    for _ in 0..500 {
        let claimant = ids[rng.next_usize(ids.len())];
        let start = rng.next_usize(SLOT_COUNT as usize) as u16;
        let span = rng.next_usize(64) as u16;
        let end = start.saturating_add(span).min(SLOT_COUNT - 1);
        let epoch = match rng.next_usize(5) {
            0 => u64::MAX,
            1 => 0,
            _ => rng.next_u64() % 1_000,
        };
        stress.apply_slot_claim(claimant, &[SlotRange::new(start, end)], epoch);
        stress.update_health();
        assert!(stress.config_epoch <= MAX_CONFIG_EPOCH);

        // Every slot listed in a node's cached slot ranges must point back to that node.
        for (id, node) in &stress.nodes {
            if node.role == NodeRole::Primary {
                for range in &node.slots {
                    assert_eq!(stress.slot_map.owner(range.start()), Some(*id));
                    assert_eq!(stress.slot_map.owner(range.end()), Some(*id));
                }
            }
        }
    }

    // Quorum invariants across cluster sizes 1..=15.
    for total in 1..=15usize {
        let quorum = Election::quorum(total);
        assert!(quorum * 2 > total);
        let mut election = Election::new(10);
        let voters: Vec<NodeId> = (0..total).map(|i| fixed_node_id(i as u8 + 1)).collect();
        for (idx, &voter) in voters.iter().enumerate() {
            // Duplicate votes from the same voter never advance quorum.
            let promoted = election.record_vote(voter, total);
            assert_eq!(promoted, idx + 1 == quorum);
            assert!(!election.record_vote(voter, total));
        }
        assert!(election.is_promoted());
    }
}
