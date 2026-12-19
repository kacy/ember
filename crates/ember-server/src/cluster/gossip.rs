//! The gossip socket and the loop that applies gossip events.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use ember_cluster::{
    gossip_port, ClusterNode, ClusterState, GossipEvent, GossipMessage, NodeId, NodeRole, PeerRole,
    SlotRange,
};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use super::ClusterCoordinator;

/// Capacity of the bounded channel carrying gossip events from the UDP I/O
/// task to the state-application task. Bounds memory under UDP floods without
/// stalling Ping/Ack replies behind `nodes.conf` fsyncs.
const GOSSIP_EVENT_CHANNEL_CAPACITY: usize = 4096;

/// Work deferred until after the `state` write-lock is released.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PostAction {
    None,
    StartElection(NodeId),
    HandleVoteRequest {
        candidate: NodeId,
        failed_primary: NodeId,
        epoch: u64,
        offset: u64,
    },
    HandleVoteGranted {
        voter: NodeId,
        candidate: NodeId,
        epoch: u64,
    },
    /// Another node took slots from this one with a newer epoch.
    AnnounceLocalSlots,
    /// Another node took this primary's last slots (or took all slots from
    /// this replica's primary after a failover). Replicate that new owner.
    FollowNewOwner(NodeId),
}

/// Outcome of applying a single [`GossipEvent`] to local cluster state.
#[derive(Debug)]
pub(super) struct EventOutcome {
    pub(super) needs_save: bool,
    pub(super) post_action: PostAction,
    /// A member ID to drop from gossip once the state lock is released:
    /// either a `CLUSTER MEET` handshake placeholder replaced by the peer's
    /// real ID, or a recently forgotten node whose rejoin was ignored.
    pub(super) gossip_remove: Option<NodeId>,
}

/// What to do after `owner` took slots from this node: follow it if this
/// primary has none left, or else announce the slots it still has.
fn after_losing_slots(state: &ClusterState, local: NodeId, owner: NodeId) -> PostAction {
    let local_is_primary = state
        .nodes
        .get(&local)
        .is_some_and(|n| n.role == NodeRole::Primary);
    if local_is_primary && state.slot_map.slots_for_node(local).is_empty() {
        PostAction::FollowNewOwner(owner)
    } else {
        PostAction::AnnounceLocalSlots
    }
}

/// If the local node is a replica whose current primary (distinct from
/// `claimant`) currently owns at least one slot, returns that primary's ID.
fn tracked_replica_primary(
    state: &ClusterState,
    local: NodeId,
    claimant: NodeId,
) -> Option<NodeId> {
    if claimant == local {
        return None;
    }
    state
        .local_node()
        .filter(|n| n.role == NodeRole::Replica)
        .and_then(|n| n.replicates)
        .filter(|&primary| {
            primary != claimant && !state.slot_map.slots_for_node(primary).is_empty()
        })
}

/// Non-blocking forward from the UDP I/O loop into the bounded event channel,
/// dropping excess events with rate-limited warnings so UDP floods cannot OOM
/// or stall SWIM Ping/Ack replies.
fn try_forward_events(
    event_tx: &mpsc::Sender<GossipEvent>,
    events: Vec<GossipEvent>,
    last_full_warning: &mut Option<Instant>,
) {
    for event in events {
        match event_tx.try_send(event) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                let quiet = last_full_warning.is_some_and(|t| t.elapsed().as_secs() < 60);
                if quiet {
                    debug!(
                        "gossip event channel full ({GOSSIP_EVENT_CHANNEL_CAPACITY}); dropping event"
                    );
                } else {
                    warn!(
                        "gossip event channel full ({GOSSIP_EVENT_CHANNEL_CAPACITY}); dropping events"
                    );
                    *last_full_warning = Some(Instant::now());
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => break,
        }
    }
}

impl ClusterCoordinator {
    /// Encodes a gossip message, signed when a cluster secret is set.
    pub(super) fn encode_gossip(&self, msg: &GossipMessage) -> Bytes {
        match &self.secret {
            Some(s) => msg.encode_authenticated(s),
            None => msg.encode(),
        }
    }

    /// Decodes a gossip message, checking its signature and age when a
    /// cluster secret is set.
    fn decode_gossip(&self, buf: &[u8]) -> io::Result<GossipMessage> {
        match &self.secret {
            Some(s) => GossipMessage::decode_authenticated(buf, s),
            None => GossipMessage::decode(buf),
        }
    }

    /// Sends gossip messages straight to their destination addresses.
    pub(super) async fn send_direct(
        &self,
        messages: impl IntoIterator<Item = (SocketAddr, GossipMessage)>,
    ) {
        let Some(sock) = self.udp_socket.get() else {
            return;
        };
        for (addr, msg) in messages {
            let encoded = self.encode_gossip(&msg);
            if let Err(e) = sock.send_to(&encoded, addr).await {
                debug!("gossip send to {addr} failed: {e}");
            }
        }
    }

    /// Pushes the local node's current slot ownership into the gossip engine
    /// and sends an immediate `SlotsAnnounce` to every known non-dead peer.
    pub(super) async fn broadcast_local_slots(&self, slots: Vec<SlotRange>, config_epoch: u64) {
        let (peer_addrs, encoded) = {
            let mut gossip = self.lock_gossip();
            gossip.set_local_slots(slots.clone(), config_epoch);
            let incarnation = gossip.local_incarnation();
            // Queue for piggybacking on future ticks as a fallback.
            gossip.queue_slots_update(self.local_id, incarnation, config_epoch, slots.clone());

            // Build an eager push to every known peer so they learn immediately
            // rather than waiting for the probabilistic gossip tick to select them.
            let msg = GossipMessage::SlotsAnnounce {
                sender: self.local_id,
                incarnation,
                config_epoch,
                slots,
            };
            let encoded = self.encode_gossip(&msg);
            (gossip.alive_member_addrs(), encoded)
        };

        let Some(sock) = self.udp_socket.get() else {
            return;
        };
        for addr in &peer_addrs {
            if let Err(e) = sock.send_to(&encoded, addr).await {
                debug!("slot broadcast to {addr} failed: {e}");
            }
        }
    }

    /// Binds the gossip UDP socket and spawns the I/O and event-consumer tasks.
    ///
    /// Returns an error if the gossip port overflows `u16` or binding fails.
    pub async fn spawn_gossip(self: &Arc<Self>, bind_addr: SocketAddr) -> io::Result<()> {
        let port = gossip_port(bind_addr.port(), self.gossip_port_offset).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "gossip port overflow: {} + {} exceeds u16 range",
                    bind_addr.port(),
                    self.gossip_port_offset
                ),
            )
        })?;
        let gossip_addr = SocketAddr::new(bind_addr.ip(), port);
        let socket = Arc::new(UdpSocket::bind(gossip_addr).await?);

        info!("gossip listening on {gossip_addr}");

        let _ = self.udp_socket.set(Arc::clone(&socket));

        // Bounded channel ensures UDP Ping/Ack replies in Task 1 never stall
        // behind `nodes.conf` disk fsyncs in Task 2 while capping memory under
        // UDP floods.
        let (event_tx, event_rx) = mpsc::channel(GOSSIP_EVENT_CHANNEL_CAPACITY);

        tokio::spawn(Arc::clone(self).run_gossip_io_loop(socket, event_tx));
        tokio::spawn(Arc::clone(self).run_event_loop(event_rx));

        Ok(())
    }

    /// Task 1: drives SWIM protocol ticks and UDP receive/reply I/O.
    async fn run_gossip_io_loop(
        self: Arc<Self>,
        sock: Arc<UdpSocket>,
        event_tx: mpsc::Sender<GossipEvent>,
    ) {
        let mut recv_buf = vec![0u8; 65535];
        let mut tick_interval = tokio::time::interval(self.gossip_protocol_period);
        // A wrong secret or clocks too far apart drop every message, so
        // warn at most once a minute.
        let mut last_drop_warning: Option<Instant> = None;
        let mut last_full_warning: Option<Instant> = None;

        loop {
            tokio::select! {
                _ = tick_interval.tick() => {
                    let (outgoing, events) = {
                        let mut gossip = self.lock_gossip();
                        gossip.set_repl_offset(self.repl_offset.load(Ordering::Acquire));
                        (gossip.tick(), gossip.take_events())
                    };
                    try_forward_events(&event_tx, events, &mut last_full_warning);
                    for (target_addr, msg) in outgoing {
                        let encoded = self.encode_gossip(&msg);
                        if let Err(e) = sock.send_to(&encoded, target_addr).await {
                            debug!("gossip send error to {target_addr}: {e}");
                        }
                    }
                }

                result = sock.recv_from(&mut recv_buf) => {
                    match result {
                        Ok((len, from)) => match self.decode_gossip(&recv_buf[..len]) {
                            Ok(msg) => {
                                let (replies, events) = {
                                    let mut gossip = self.lock_gossip();
                                    (gossip.handle_message(msg, from), gossip.take_events())
                                };
                                try_forward_events(&event_tx, events, &mut last_full_warning);
                                for (addr, reply) in replies {
                                    let encoded = self.encode_gossip(&reply);
                                    if let Err(e) = sock.send_to(&encoded, addr).await {
                                        debug!("gossip reply error to {addr}: {e}");
                                    }
                                }
                            }
                            Err(e) => {
                                let quiet = last_drop_warning
                                    .is_some_and(|t| t.elapsed().as_secs() < 60);
                                if quiet {
                                    debug!("dropped a gossip message from {from}: {e}");
                                } else {
                                    warn!("dropped a gossip message from {from}: {e}");
                                    last_drop_warning = Some(Instant::now());
                                }
                            }
                        },
                        Err(e) => {
                            warn!("gossip recv error: {e}");
                        }
                    }
                }
            }
        }
    }

    /// Task 2: consumes gossip events, updates cluster state, runs post-lock
    /// actions, and persists `nodes.conf`.
    async fn run_event_loop(self: Arc<Self>, mut event_rx: mpsc::Receiver<GossipEvent>) {
        while let Some(event) = event_rx.recv().await {
            let outcome = self.apply_gossip_event(event);

            if let Some(stale) = outcome.gossip_remove {
                self.lock_gossip().remove_member(stale);
            }

            self.execute_post_action(outcome.post_action).await;

            if outcome.needs_save {
                let _ = self.save_config().await;
            }
        }
    }

    /// Applies a single gossip event to `self.state` and returns any follow-up
    /// work to run after releasing the state lock.
    pub(super) fn apply_gossip_event(&self, event: GossipEvent) -> EventOutcome {
        if let GossipEvent::MemberJoined { node: id, .. } = &event {
            if self.is_forgotten(*id) {
                debug!(
                    "cluster: ignoring MemberJoined for recently forgotten node {}",
                    id.short()
                );
                return EventOutcome {
                    needs_save: false,
                    post_action: PostAction::None,
                    gossip_remove: Some(*id),
                };
            }
        }

        let mut post_action = PostAction::None;
        let mut gossip_remove = None;

        let needs_save = {
            let mut state = self.write_state();
            match event {
                GossipEvent::MemberJoined {
                    node: id,
                    addr: gossip_addr,
                    slots,
                    config_epoch,
                } => {
                    info!("cluster: node {} joined at {gossip_addr}", id.short());
                    if state.nodes.contains_key(&id) {
                        false
                    } else {
                        // cluster_meet creates a handshake placeholder with a
                        // random id but the right addresses. Only such a
                        // placeholder at this exact gossip address is replaced:
                        // matching on the port alone replaced real nodes on
                        // other hosts that use the same port.
                        let stale_id = state
                            .nodes
                            .values()
                            .find(|n| {
                                n.flags.handshake && n.id != id && n.cluster_bus_addr == gossip_addr
                            })
                            .map(|n| n.id);

                        let data_addr = if let Some(stale) = stale_id {
                            if let Some(removed) = state.nodes.remove(&stale) {
                                gossip_remove = Some(stale);
                                removed.addr
                            } else {
                                let data_port =
                                    gossip_addr.port().saturating_sub(self.gossip_port_offset);
                                SocketAddr::new(gossip_addr.ip(), data_port)
                            }
                        } else {
                            let data_port =
                                gossip_addr.port().saturating_sub(self.gossip_port_offset);
                            SocketAddr::new(gossip_addr.ip(), data_port)
                        };

                        let tracked_primary = tracked_replica_primary(&state, self.local_id, id);

                        // Do NOT assign `node.config_epoch = config_epoch`
                        // before `apply_slot_claim`: `apply_slot_claim` clamps
                        // forged epochs to `MAX_CONFIG_EPOCH` and updates the
                        // node's epoch itself; setting an unclamped epoch first
                        // would cause `apply_slot_claim` to reject the claim.
                        let node = ClusterNode::new(
                            id,
                            data_addr,
                            PeerRole::Primary,
                            self.gossip_port_offset,
                        );
                        state.add_node(node);
                        let result = state.apply_slot_claim(id, &slots, config_epoch);
                        if result.local_lost {
                            post_action = after_losing_slots(&state, self.local_id, id);
                        } else if result.changed {
                            if let Some(old_primary) = tracked_primary {
                                if state.slot_map.slots_for_node(old_primary).is_empty() {
                                    info!(
                                        old_primary = %old_primary.short(),
                                        new_primary = %id.short(),
                                        "cluster: primary lost all slots; repointing replica to new owner"
                                    );
                                    if let Some(local) = state.nodes.get_mut(&self.local_id) {
                                        local.replicates = Some(id);
                                    }
                                    post_action = PostAction::FollowNewOwner(id);
                                }
                            }
                        }
                        state.update_health();

                        true
                    }
                }
                GossipEvent::MemberSuspected { node: id } => {
                    info!("cluster: node {} suspected", id.short());
                    if let Some(node) = state.nodes.get_mut(&id) {
                        node.flags.pfail = true;
                    }
                    state.update_health();
                    false // suspicion is transient, don't persist
                }
                GossipEvent::MemberFailed { node: id } => {
                    warn!("cluster: node {} confirmed failed", id.short());
                    if let Some(node) = state.nodes.get_mut(&id) {
                        node.flags.fail = true;
                        node.flags.pfail = false;
                    }
                    state.update_health();
                    // if we are a replica of the failed node, start an election
                    let replicates_failed = state
                        .local_node()
                        .and_then(|n| n.replicates)
                        .is_some_and(|primary_id| primary_id == id);
                    if replicates_failed {
                        post_action = PostAction::StartElection(id);
                    }
                    true
                }
                GossipEvent::MemberAlive { node: id } => {
                    debug!("cluster: node {} alive", id.short());
                    if let Some(node) = state.nodes.get_mut(&id) {
                        node.flags.pfail = false;
                        node.flags.fail = false;
                    }
                    state.update_health();
                    false
                }
                GossipEvent::SlotsChanged {
                    node: id,
                    slots,
                    config_epoch,
                } => {
                    // The local node is authoritative for its own slot ownership;
                    // external gossip about it must never overwrite canonical state.
                    if id == self.local_id {
                        false
                    } else {
                        debug!(
                            "cluster: node {} claims {} slot ranges at epoch {config_epoch}",
                            id.short(),
                            slots.len()
                        );
                        let tracked_primary = tracked_replica_primary(&state, self.local_id, id);
                        let result = state.apply_slot_claim(id, &slots, config_epoch);
                        if result.local_lost {
                            warn!(
                                "cluster: node {} took slots from this node at epoch {config_epoch}",
                                id.short()
                            );
                            post_action = after_losing_slots(&state, self.local_id, id);
                        } else if result.changed {
                            if let Some(old_primary) = tracked_primary {
                                if state.slot_map.slots_for_node(old_primary).is_empty() {
                                    info!(
                                        old_primary = %old_primary.short(),
                                        new_primary = %id.short(),
                                        "cluster: primary lost all slots; repointing replica to new owner"
                                    );
                                    if let Some(local) = state.nodes.get_mut(&self.local_id) {
                                        local.replicates = Some(id);
                                    }
                                    post_action = PostAction::FollowNewOwner(id);
                                }
                            }
                        }
                        state.update_health();
                        result.changed
                    }
                }
                GossipEvent::RoleChanged { node: id, role } => {
                    debug!(
                        "cluster: node {} role changed to {}",
                        id.short(),
                        role.node_role()
                    );
                    if let Some(node) = state.nodes.get_mut(&id) {
                        node.role = role.node_role();
                        node.replicates = role.replicates();
                    }
                    state.update_health();
                    true
                }
                GossipEvent::VoteRequested {
                    candidate,
                    failed_primary,
                    epoch,
                    offset,
                } => {
                    post_action = PostAction::HandleVoteRequest {
                        candidate,
                        failed_primary,
                        epoch,
                        offset,
                    };
                    false
                }
                GossipEvent::VoteGranted {
                    voter,
                    candidate,
                    epoch,
                } => {
                    post_action = PostAction::HandleVoteGranted {
                        voter,
                        candidate,
                        epoch,
                    };
                    false
                }
            }
        };

        EventOutcome {
            needs_save,
            post_action,
            gossip_remove,
        }
    }

    /// Executes the post-lock follow-up action emitted by [`apply_gossip_event`](Self::apply_gossip_event).
    async fn execute_post_action(self: &Arc<Self>, action: PostAction) {
        match action {
            PostAction::None => {}
            PostAction::StartElection(primary_id) => {
                let coord = Arc::clone(self);
                tokio::spawn(async move {
                    coord.start_election(primary_id).await;
                });
            }
            PostAction::HandleVoteRequest {
                candidate,
                failed_primary,
                epoch,
                offset,
            } => {
                self.handle_vote_request(candidate, failed_primary, epoch, offset)
                    .await;
            }
            PostAction::HandleVoteGranted {
                voter,
                candidate,
                epoch,
            } => {
                self.handle_vote_granted(voter, candidate, epoch).await;
            }
            PostAction::AnnounceLocalSlots => {
                let (slots, epoch) = {
                    let state = self.read_state();
                    (
                        state.slot_map.slots_for_node(self.local_id),
                        state.local_epoch(),
                    )
                };
                self.broadcast_local_slots(slots, epoch).await;
            }
            PostAction::FollowNewOwner(owner) => {
                info!(
                    owner = %owner.short(),
                    "cluster: node took over slots, replicating it"
                );
                if let Err(e) = self.replicate_primary(owner).await {
                    warn!(
                        owner = %owner.short(),
                        "cluster: failed to replicate new slot owner: {e}"
                    );
                }
            }
        }
    }
}
