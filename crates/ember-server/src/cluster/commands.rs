//! The CLUSTER subcommands and the per-command slot checks.

use std::net::{IpAddr, SocketAddr};
use std::time::Instant;

use bytes::Bytes;
use ember_cluster::{
    gossip_port, key_slot, ClusterNode, ClusterState, MigrationManager, NodeId, NodeRole, PeerRole,
    SLOT_COUNT,
};
use ember_protocol::{Command, Frame};
use tracing::warn;

use super::{ClusterCoordinator, SlotCheck, FORGET_BAN_DURATION};

/// Operation applied to a list of local slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotOp {
    Add,
    Remove,
}

impl ClusterCoordinator {
    /// CLUSTER INFO
    pub fn cluster_info(&self) -> Frame {
        let state = self.read_state();
        Frame::Bulk(Bytes::from(state.cluster_info()))
    }

    /// CLUSTER NODES
    pub fn cluster_nodes(&self) -> Frame {
        let state = self.read_state();
        Frame::Bulk(Bytes::from(state.cluster_nodes()))
    }

    /// CLUSTER MYID
    pub fn cluster_myid(&self) -> Frame {
        Frame::Bulk(Bytes::from(self.local_id.to_string()))
    }

    /// CLUSTER REPLICAS node-id
    ///
    /// Returns a RESP array of `CLUSTER NODES`-formatted bulk strings for every
    /// replica replicating `node_id_str`. Rejects invalid IDs, unknown nodes,
    /// and nodes that are themselves replicas.
    pub fn cluster_replicas(&self, node_id_str: &str) -> Frame {
        let node_id = match NodeId::parse(node_id_str) {
            Ok(id) => id,
            Err(_) => return Frame::Error("ERR Invalid node ID".into()),
        };

        let state = self.read_state();
        match state.nodes.get(&node_id) {
            None => return Frame::Error("ERR Unknown node ID".into()),
            Some(node) if node.role != NodeRole::Primary => {
                return Frame::Error("ERR The specified node is not a master".into());
            }
            Some(_) => {}
        }

        let mut replicas: Vec<&ClusterNode> = state.replicas_of(node_id).collect();
        replicas.sort_by_key(|n| n.id.0);
        Frame::Array(
            replicas
                .into_iter()
                .map(|n| Frame::Bulk(Bytes::from(format_replica_node_line(n))))
                .collect(),
        )
    }

    /// CLUSTER SLOTS — returns slot ranges in the Redis array format.
    pub fn cluster_slots(&self) -> Frame {
        let state = self.read_state();
        let slots_by_node = state.slot_map.slots_by_node();

        let mut result = Vec::new();
        for node in state.primaries() {
            let Some(ranges) = slots_by_node.get(&node.id) else {
                continue;
            };
            let replicas: Vec<_> = state.replicas_of(node.id).collect();
            for range in ranges {
                let mut entry = Vec::with_capacity(3 + replicas.len());
                entry.push(Frame::Integer(i64::from(range.start())));
                entry.push(Frame::Integer(i64::from(range.end())));
                // node info: [ip, port, id]
                entry.push(Frame::Array(vec![
                    Frame::Bulk(Bytes::from(node.addr.ip().to_string())),
                    Frame::Integer(i64::from(node.addr.port())),
                    Frame::Bulk(Bytes::from(node.id.to_string())),
                ]));

                for replica in &replicas {
                    entry.push(Frame::Array(vec![
                        Frame::Bulk(Bytes::from(replica.addr.ip().to_string())),
                        Frame::Integer(i64::from(replica.addr.port())),
                        Frame::Bulk(Bytes::from(replica.id.to_string())),
                    ]));
                }

                result.push(Frame::Array(entry));
            }
        }

        Frame::Array(result)
    }

    /// CLUSTER MEET ip port
    pub async fn cluster_meet(&self, ip: &str, port: u16) -> Frame {
        let ip_addr: IpAddr = match ip.parse() {
            Ok(a) => a,
            Err(e) => return Frame::Error(format!("ERR invalid address: {e}")),
        };
        let addr = SocketAddr::new(ip_addr, port);

        let Some(sock) = self.udp_socket.get() else {
            return Frame::Error("ERR gossip socket not ready".into());
        };

        let Some(bus_port) = gossip_port(port, self.gossip_port_offset) else {
            return Frame::Error(format!(
                "ERR port {port} + offset {} overflows",
                self.gossip_port_offset
            ));
        };
        let gossip_addr = SocketAddr::new(addr.ip(), bus_port);
        let new_id = NodeId::new();

        // Insert the handshake placeholder into state BEFORE registering the
        // seed in gossip so that neither a tick probe nor a fast Welcome reply
        // can emit MemberJoined before the placeholder exists.
        {
            let mut state = self.write_state();
            let mut node =
                ClusterNode::new(new_id, addr, PeerRole::Primary, self.gossip_port_offset);
            node.flags.handshake = true;
            state.add_node(node);
        }

        let encoded = {
            let mut gossip = self.lock_gossip();
            gossip.add_seed(new_id, gossip_addr);
            let msg = gossip.create_join_message();
            self.encode_gossip(&msg)
        };

        if let Err(e) = sock.send_to(&encoded, gossip_addr).await {
            warn!("failed to send join to {gossip_addr}: {e}");
            self.write_state().remove_node(new_id);
            self.lock_gossip().remove_member(new_id);
            return Frame::Error(format!("ERR failed to send join: {e}"));
        }

        let _ = self.save_config().await;

        Frame::Simple("OK".into())
    }

    /// CLUSTER ADDSLOTS slot [slot ...]
    pub async fn cluster_addslots(&self, slots: &[u16]) -> Frame {
        self.change_local_slots(slots, SlotOp::Add).await
    }

    /// CLUSTER DELSLOTS slot [slot ...]
    pub async fn cluster_delslots(&self, slots: &[u16]) -> Frame {
        self.change_local_slots(slots, SlotOp::Remove).await
    }

    /// Adds `slots` to this node, or removes them from it. They are checked
    /// and changed under one lock, so a gossip update between the two can't
    /// slip in. Every change takes a new config epoch: peers accept slot
    /// claims only at an epoch no older than the last they saw, so an old
    /// claim replayed later can't undo this one.
    async fn change_local_slots(&self, slots: &[u16], op: SlotOp) -> Frame {
        let (new_slots, epoch) = {
            let mut state = self.write_state();
            if state
                .local_node()
                .is_some_and(|n| n.role == NodeRole::Replica)
            {
                return Frame::Error("ERR Can't change slots on a replica".into());
            }
            for &slot in slots {
                if slot >= SLOT_COUNT {
                    return Frame::Error(format!("ERR Invalid or out of range slot {slot}"));
                }
                match (op, state.slot_map.owner(slot)) {
                    (SlotOp::Add, Some(_)) => {
                        return Frame::Error(format!("ERR Slot {slot} is already busy"));
                    }
                    (SlotOp::Remove, None) => {
                        return Frame::Error(format!("ERR Slot {slot} is already unassigned"));
                    }
                    (SlotOp::Remove, Some(owner)) if owner != self.local_id => {
                        return Frame::Error(format!("ERR Slot {slot} is not owned by this node"));
                    }
                    _ => {}
                }
            }
            for &slot in slots {
                match op {
                    SlotOp::Add => state.slot_map.assign(slot, self.local_id),
                    SlotOp::Remove => state.slot_map.unassign(slot),
                }
            }
            let epoch = state.bump_local_epoch();
            state.rebuild_slot_lists();
            state.update_health();
            (state.slot_map.slots_for_node(self.local_id), epoch)
        };
        self.broadcast_local_slots(new_slots, epoch).await;
        let _ = self.save_config().await;
        Frame::Simple("OK".into())
    }

    /// CLUSTER FORGET node-id
    pub async fn cluster_forget(&self, node_id_str: &str) -> Frame {
        let node_id = match NodeId::parse(node_id_str) {
            Ok(id) => id,
            Err(_) => return Frame::Error("ERR Invalid node ID".into()),
        };

        if node_id == self.local_id {
            return Frame::Error("ERR I tried hard but I can't forget myself...".into());
        }

        // Remove the node and its slots under a single write lock, then drop
        // it from gossip so we stop probing it.
        {
            let mut state = self.write_state();
            if state.remove_node(node_id).is_none() {
                return Frame::Error("ERR Unknown node ID".into());
            }
            state.slot_map.unassign_node(node_id);
            state.rebuild_slot_lists();
            state.update_health();
        }
        self.lock_gossip().remove_member(node_id);
        {
            let mut forgotten = self.lock_forgotten();
            forgotten.retain(|_, at| at.elapsed() < FORGET_BAN_DURATION);
            forgotten.insert(node_id, Instant::now());
        }
        let _ = self.save_config().await;
        Frame::Simple("OK".into())
    }

    /// CLUSTER SETSLOT <slot> IMPORTING <node-id>
    ///
    /// Marks a slot as importing from the given source node. The local node
    /// becomes the target of the migration.
    pub fn cluster_setslot_importing(&self, slot: u16, node_id_str: &str) -> Frame {
        if slot >= SLOT_COUNT {
            return Frame::Error(format!("ERR Invalid or out of range slot {slot}"));
        }
        let source_id = match NodeId::parse(node_id_str) {
            Ok(id) => id,
            Err(_) => return Frame::Error("ERR Invalid node ID".into()),
        };
        if source_id == self.local_id {
            return Frame::Error("ERR can't import from myself".into());
        }

        // Preserve `state -> migration` lock order used by `check_command`.
        let state = self.read_state();
        if !state.nodes.contains_key(&source_id) {
            return Frame::Error(format!("ERR I don't know about node {source_id}"));
        }
        if state.owns_slot(slot) {
            return Frame::Error(format!("ERR I'm already the owner of hash slot {slot}"));
        }
        let mut migration = self.write_migration();
        match migration.start_import(slot, source_id, self.local_id) {
            Ok(_) => Frame::Simple("OK".into()),
            Err(e) => Frame::Error(format!("ERR {e}")),
        }
    }

    /// CLUSTER SETSLOT <slot> MIGRATING <node-id>
    ///
    /// Marks a slot as migrating to the given target node. The local node
    /// must currently own the slot.
    pub fn cluster_setslot_migrating(&self, slot: u16, node_id_str: &str) -> Frame {
        if slot >= SLOT_COUNT {
            return Frame::Error(format!("ERR Invalid or out of range slot {slot}"));
        }
        let target_id = match NodeId::parse(node_id_str) {
            Ok(id) => id,
            Err(_) => return Frame::Error("ERR Invalid node ID".into()),
        };
        if target_id == self.local_id {
            return Frame::Error("ERR can't migrate to myself".into());
        }

        // Hold state read lock while recording migration (preserving the
        // `state -> migration` lock order used by `check_command`) so ownership
        // cannot change between the check and starting the migration.
        let state = self.read_state();
        if !state.owns_slot(slot) {
            return Frame::Error(format!("ERR I'm not the owner of hash slot {slot}"));
        }
        match state.nodes.get(&target_id) {
            None => return Frame::Error(format!("ERR I don't know about node {target_id}")),
            Some(node) if node.role != NodeRole::Primary => {
                return Frame::Error("ERR Target node is not a master".into());
            }
            Some(_) => {}
        }
        let mut migration = self.write_migration();
        if let Err(e) = migration.start_migrate(slot, self.local_id, target_id) {
            return Frame::Error(format!("ERR {e}"));
        }

        Frame::Simple("OK".into())
    }

    /// CLUSTER SETSLOT <slot> NODE <node-id>
    ///
    /// Completes migration by assigning the slot to the given node.
    /// Cleans up any in-progress migration state.
    pub async fn cluster_setslot_node(&self, slot: u16, node_id_str: &str) -> Frame {
        if slot >= SLOT_COUNT {
            return Frame::Error(format!("ERR Invalid or out of range slot {slot}"));
        }
        let node_id = match NodeId::parse(node_id_str) {
            Ok(id) => id,
            Err(_) => return Frame::Error("ERR Invalid node ID".into()),
        };

        let (local_slots, epoch) = {
            let mut state = self.write_state();
            // A slot given to an unknown node or a replica would be served by nobody.
            match state.nodes.get(&node_id) {
                None => return Frame::Error(format!("ERR I don't know about node {node_id}")),
                Some(node) if node.role != NodeRole::Primary => {
                    return Frame::Error("ERR Target node is not a master".into());
                }
                Some(_) => {}
            }

            state.slot_map.assign(slot, node_id);
            // The previous owner still claims the slot at its epoch until it
            // hears of this, so claim it at a newer one.
            if node_id == self.local_id {
                state.bump_local_epoch();
            }
            // The previous owner, which may be a third node, lost the slot.
            state.rebuild_slot_lists();
            let local_slots = state.slot_map.slots_for_node(self.local_id);
            state.update_health();

            // Clear migration state under the same state lock (preserving
            // `state -> migration` lock order).
            self.write_migration().complete_migration(slot);

            (local_slots, state.local_epoch())
        };

        self.broadcast_local_slots(local_slots, epoch).await;
        let _ = self.save_config().await;
        Frame::Simple("OK".into())
    }

    /// CLUSTER SETSLOT <slot> STABLE
    ///
    /// Aborts any in-progress migration for the slot, clearing
    /// importing/migrating state without changing slot ownership.
    pub fn cluster_setslot_stable(&self, slot: u16) -> Frame {
        if slot >= SLOT_COUNT {
            return Frame::Error(format!("ERR Invalid or out of range slot {slot}"));
        }

        self.write_migration().abort_migration(slot);
        Frame::Simple("OK".into())
    }

    /// Decides whether this node may run `cmd`, from one read of the
    /// cluster state. The connection calls it for every command, so it
    /// avoids locking altogether for keyless read-only commands and takes
    /// each lock at most once otherwise.
    ///
    /// In order, it replies with:
    /// - MOVED to the slot's primary for a write on a replica, or READONLY
    ///   if that primary is unknown. Replicas serve reads of their own
    ///   primary's slots, and send other reads to the slot's primary
    /// - CLUSTERDOWN for a write on a primary that can't reach a majority
    ///   of the primaries
    /// - CROSSSLOT when the keys hash to different slots
    /// - the result of [`slot_check`] for the first key
    pub fn check_command(&self, cmd: &Command, asking: bool) -> SlotCheck {
        let keys = cmd.keys();
        let mut key_iter = keys.iter();
        let first = key_iter.next();
        if first.is_none() && !cmd.is_write() {
            return SlotCheck::Local;
        }

        let state = self.read_state();
        let is_replica = state
            .local_node()
            .is_some_and(|n| n.role == NodeRole::Replica);

        if cmd.is_write() {
            if is_replica {
                let slot = first.map(|key| key_slot(key.as_bytes()));
                return SlotCheck::Reply(Frame::Error(
                    match slot.and_then(|slot| primary_for_slot(&state, slot).map(|a| (slot, a))) {
                        Some((slot, addr)) => format!("MOVED {slot} {addr}"),
                        None => "READONLY You can't write against a read only replica.".into(),
                    },
                ));
            }
            if !self.reaches_majority_of_primaries(&state) {
                return SlotCheck::Reply(Frame::Error(
                    "CLUSTERDOWN this primary can't reach a majority of the primaries".into(),
                ));
            }
        }

        let Some(first) = first else {
            return SlotCheck::Local;
        };
        let slot = key_slot(first.as_bytes());
        if key_iter.any(|key| key_slot(key.as_bytes()) != slot) {
            return SlotCheck::Reply(Frame::Error(
                "CROSSSLOT Keys in request don't hash to the same slot".into(),
            ));
        }
        if is_replica {
            // a replica holds its primary's data only, so reads of slots
            // another primary owns go to it. a slot with no known owner,
            // as before gossip has told this node about it, is served here
            let primary = state.local_node().and_then(|n| n.replicates);
            let owner = state.slot_map.owner(slot);
            if owner.is_none() || owner == primary {
                return SlotCheck::Local;
            }
            return match primary_for_slot(&state, slot) {
                Some(addr) => SlotCheck::Reply(Frame::Error(format!("MOVED {slot} {addr}"))),
                None => SlotCheck::Local,
            };
        }
        let migration = self.read_migration();
        slot_check(
            &state,
            &migration,
            keys.iter(),
            slot,
            asking,
            matches!(cmd, Command::Migrate { .. }),
        )
    }

    /// Whether this node can reach a majority of the cluster's primaries,
    /// counting itself.
    ///
    /// A primary that can't is on the minority side of a partition, where
    /// the majority may already be promoting one of its replicas. It stops
    /// taking writes then, as Redis Cluster does, so writes aren't
    /// acknowledged on both sides and lost when the partition heals.
    fn reaches_majority_of_primaries(&self, state: &ClusterState) -> bool {
        let (mut total, mut reachable) = (0, 0);
        for node in state.voting_primaries() {
            total += 1;
            if node.id == self.local_id || node.is_healthy() {
                reachable += 1;
            }
        }
        reachable * 2 > total
    }

    /// Marks a key as being copied by MIGRATE, so commands for it get
    /// TRYAGAIN until [`end_key_transfer`](Self::end_key_transfer). Returns
    /// `false` if another MIGRATE is already copying it.
    pub fn begin_key_transfer(&self, key: &[u8]) -> bool {
        self.write_migration().begin_key_transfer(key)
    }

    /// Clears the in-flight transfer marker set by [`begin_key_transfer`](Self::begin_key_transfer).
    pub fn end_key_transfer(&self, key: &[u8]) {
        self.write_migration().end_key_transfer(key);
    }

    /// CLUSTER REPLICATE node-id
    ///
    /// Makes this node a replica of the given primary. Updates local topology,
    /// queues a role-change gossip announcement, and persists `nodes.conf`.
    pub async fn cluster_replicate(&self, primary_id_str: &str) -> Frame {
        let primary_id = match NodeId::parse(primary_id_str) {
            Ok(id) => id,
            Err(_) => return Frame::Error("ERR Invalid node ID".into()),
        };

        match self.replicate_primary(primary_id).await {
            Ok(()) => Frame::Simple("OK".into()),
            Err(msg) => Frame::Error(msg),
        }
    }

    /// Configures this node to replicate `primary_id`, updating local topology,
    /// announcing the role change over gossip, saving `nodes.conf`, and
    /// starting the replication client.
    pub(super) async fn replicate_primary(&self, primary_id: NodeId) -> Result<(), String> {
        if primary_id == self.local_id {
            return Err("ERR Cannot replicate self".into());
        }

        // Validate and update local cluster state under a single write lock.
        {
            let mut state = self.write_state();
            match state.nodes.get(&primary_id) {
                None => return Err("ERR Unknown node ID".into()),
                Some(node) if node.role != NodeRole::Primary => {
                    return Err("ERR Target node is not a primary".into());
                }
                _ => {}
            }
            if !state.slot_map.slots_for_node(self.local_id).is_empty() {
                return Err(
                    "ERR To set a master the node must be empty and without assigned slots.".into(),
                );
            }
            if let Some(node) = state.nodes.get_mut(&self.local_id) {
                node.role = NodeRole::Replica;
                node.replicates = Some(primary_id);
            }
            state.update_health();
        }

        // Cancel any in-progress election for a previous primary.
        *self.lock_election() = None;
        self.election_notify.notify_waiters();

        // Queue the role change for gossip under a new incarnation so peers
        // do not discard it as already seen.
        {
            let mut gossip = self.lock_gossip();
            let incarnation = gossip.bump_incarnation();
            gossip.queue_role_update(
                self.local_id,
                incarnation,
                PeerRole::Replica(Some(primary_id)),
            );
        }

        let _ = self.save_config().await;

        // Lists now change only through the primary's stream, so no client
        // may stay blocked waiting to pop from them here.
        if let Some(engine) = self.engine.get() {
            let _ = engine
                .broadcast(|| ember_core::ShardRequest::DropBlockedWaiters)
                .await;
        }

        // Stop any previous replication stream before connecting to the new
        // primary so two streams cannot interleave mutations or FlushDb.
        self.stop_replication_client().await;
        self.start_replication_client(primary_id);

        Ok(())
    }
}

/// Where the keys in `slot` are served, for a node that may serve them.
///
/// During a migration, as in Redis Cluster:
/// - the source serves the keys it still has, and sends a client whose
///   keys are gone to the target with ASK ([`SlotCheck::AskIfMissing`]).
///   Keys written during the move so land on the target too. `MIGRATE`
///   itself is exempted from `AskIfMissing` so missing/expired keys reach
///   the handler and return `+NOKEY` instead of `-ASK`
/// - the target serves the slot to a client that sent ASKING
/// - a key MIGRATE is copying right now gets TRYAGAIN (checked across all
///   keys in the command)
fn slot_check<'a>(
    state: &ClusterState,
    migration: &MigrationManager,
    mut keys: impl Iterator<Item = &'a str>,
    slot: u16,
    asking: bool,
    is_migrate: bool,
) -> SlotCheck {
    if state.owns_slot(slot) {
        // MIGRATE is copying one of these keys: a write now would be lost
        // when the local copy is deleted, so the client retries shortly
        if keys.any(|key| migration.is_key_in_flight(key.as_bytes())) {
            return SlotCheck::Reply(Frame::Error(
                "TRYAGAIN the key is being migrated, retry shortly".into(),
            ));
        }
        if is_migrate {
            return SlotCheck::Local;
        }
        let target = migration
            .get_outgoing(slot)
            .and_then(|m| state.nodes.get(&m.target));
        return match target {
            Some(target) => SlotCheck::AskIfMissing {
                slot,
                addr: target.addr.to_string(),
            },
            None => SlotCheck::Local,
        };
    }

    // not our slot, but we are importing it and the client sent ASKING
    if migration.is_importing(slot) && asking {
        return SlotCheck::Local;
    }

    SlotCheck::Reply(match state.slot_owner(slot) {
        Some(owner) => Frame::Error(format!("MOVED {} {}", slot, owner.addr)),
        None => Frame::Error("CLUSTERDOWN Hash slot not served".into()),
    })
}

/// The address of the primary that owns `slot`, if that owner is a known
/// primary.
fn primary_for_slot(state: &ClusterState, slot: u16) -> Option<SocketAddr> {
    let node = state.nodes.get(&state.slot_map.owner(slot)?)?;
    (node.role == NodeRole::Primary).then_some(node.addr)
}

/// Formats a replica node as a single `CLUSTER NODES` wire-format line
/// (without trailing newline), matching `ember-cluster`'s `CLUSTER NODES` format.
fn format_replica_node_line(node: &ClusterNode) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(96);
    let _ = write!(
        out,
        "{} {}@{} ",
        node.id,
        node.addr,
        node.cluster_bus_addr.port(),
    );
    if node.flags.myself {
        out.push_str("myself,");
    }
    out.push_str("slave");
    if node.flags.fail {
        out.push_str(",fail");
    } else if node.flags.pfail {
        out.push_str(",fail?");
    }
    if node.flags.handshake {
        out.push_str(",handshake");
    }
    out.push(' ');
    match node.replicates {
        Some(primary_id) => {
            let _ = write!(out, "{primary_id}");
        }
        None => out.push('-'),
    }
    let _ = write!(out, " 0 0 {} connected", node.config_epoch);
    out
}
