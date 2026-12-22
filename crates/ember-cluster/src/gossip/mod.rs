//! SWIM gossip protocol implementation.
//!
//! Implements the Scalable Weakly-consistent Infection-style Membership
//! protocol for failure detection and cluster membership management.
//!
//! # Protocol Overview
//!
//! Each protocol period:
//! 1. Pick a random node to probe with `Ping`
//! 2. If no `Ack` within `probe_timeout`, send `PingReq` to `indirect_probes` random nodes
//! 3. If still no `Ack`, mark the node as `Suspect`
//! 4. After `protocol_period * suspicion_mult`, confirm the node as `Dead`
//! 5. Piggyback state updates on outgoing `Ping` and `Ack` messages

mod dissemination;
mod failure_detector;
#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tracing::{debug, info, trace, warn};

use crate::message::{ElectionMessage, GossipMessage, MemberInfo, NodeUpdate, PeerRole};
use crate::topology::{DEFAULT_BUS_PORT_OFFSET, MAX_CLUSTER_NODES, MAX_CONFIG_EPOCH};
use crate::{NodeId, SlotRange};

use self::dissemination::{DisseminationQueue, MAX_PIGGYBACK_BYTES};
use self::failure_detector::{PendingProbe, RelayEntry};

/// Maximum allowed incarnation value. Rejects updates beyond this threshold so
/// a buggy or malicious peer cannot permanently disable suspicion refutation.
const MAX_INCARNATION: u64 = u64::MAX / 2;

/// Maximum allowed single-hop incarnation jump. Legitimate nodes increment
/// their incarnation by 1 on refutation or role/slot changes, so large jumps
/// indicate a bug or DoS attempt.
const MAX_INCARNATION_JUMP: u64 = 1000;

/// Maximum Join messages answered per second to prevent Welcome amplification
/// attacks against forged source addresses.
const MAX_JOINS_PER_SEC: u32 = 16;

/// Maximum Ping messages answered per second to bound Ack amplification.
const MAX_PINGS_PER_SEC: u32 = 512;

/// Maximum Ack messages accepted per second to bound piggybacked-update work.
const MAX_ACKS_PER_SEC: u32 = 512;

/// Maximum PingReq messages relayed per second to bound reflection traffic.
const MAX_PING_REQS_PER_SEC: u32 = 256;

/// Maximum Election messages accepted per second to bound vote-event flooding.
const MAX_ELECTIONS_PER_SEC: u32 = 64;

/// Maximum SlotsAnnounce messages accepted per second to bound slot-claim flooding.
const MAX_SLOTS_ANNOUNCE_PER_SEC: u32 = 64;

/// How long an outbound Join target remains eligible to deliver `Welcome`
/// messages before expiring.
const PENDING_JOIN_TTL: Duration = Duration::from_secs(60);

/// Fixed 1-second rate-limiting window.
struct RateWindow {
    start: Instant,
    count: u32,
}

impl RateWindow {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            count: 0,
        }
    }

    fn take(&mut self, limit: u32) -> bool {
        if self.start.elapsed() >= Duration::from_secs(1) {
            self.start = Instant::now();
            self.count = 0;
        }
        if self.count >= limit {
            return false;
        }
        self.count += 1;
        true
    }
}

/// Self-claims extracted from a `Ping` sent by a peer's verified address so
/// `Ack` can return a unicast refutation hint if our local view is ahead or
/// conflicting.
#[derive(Default)]
struct SenderClaims {
    role: Option<(u64, PeerRole)>,
    slots: Option<(u64, u64, Vec<SlotRange>)>,
}

/// Configuration for the SWIM gossip protocol.
#[derive(Debug, Clone)]
pub struct GossipConfig {
    /// How often to run a protocol period (probe a random node).
    pub protocol_period: Duration,
    /// How long to wait for a direct or indirect probe response.
    pub probe_timeout: Duration,
    /// Multiplier for suspicion timeout (`protocol_period * suspicion_mult`).
    pub suspicion_mult: u32,
    /// Number of relay peers asked to perform indirect probes.
    pub indirect_probes: usize,
    /// Maximum number of updates to piggyback per message.
    pub max_piggyback: usize,
    /// Port offset for gossip (`data_port + gossip_port_offset`).
    pub gossip_port_offset: u16,
}

impl Default for GossipConfig {
    fn default() -> Self {
        Self {
            protocol_period: Duration::from_secs(1),
            probe_timeout: Duration::from_millis(500),
            suspicion_mult: 5,
            indirect_probes: 3,
            max_piggyback: 10,
            gossip_port_offset: DEFAULT_BUS_PORT_OFFSET,
        }
    }
}

/// Internal state of a cluster member as tracked by gossip.
#[derive(Debug, Clone)]
pub struct MemberState {
    pub id: NodeId,
    pub addr: SocketAddr,
    pub incarnation: u64,
    pub state: MemberStatus,
    pub state_change: Instant,
    pub role: PeerRole,
    pub slots: Vec<SlotRange>,
    /// Config epoch of the member's latest slot claim.
    pub config_epoch: u64,
    /// Replication offset the member last reported in a `Ping` or `Ack`.
    pub repl_offset: u64,
}

impl MemberState {
    /// Creates a newly discovered alive member, treated as a primary with no
    /// slots until role or slot updates say otherwise.
    fn new(id: NodeId, addr: SocketAddr, incarnation: u64, now: Instant) -> Self {
        Self {
            id,
            addr,
            incarnation,
            state: MemberStatus::Alive,
            state_change: now,
            role: PeerRole::Primary,
            slots: Vec::new(),
            config_epoch: 0,
            repl_offset: 0,
        }
    }
}

/// Health status of a cluster member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberStatus {
    Alive,
    Suspect,
    Dead,
}

/// Events emitted by [`GossipEngine`] and drained via [`GossipEngine::take_events`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GossipEvent {
    /// A new node joined the cluster with its claimed slots and config epoch.
    MemberJoined {
        node: NodeId,
        addr: SocketAddr,
        slots: Vec<SlotRange>,
        config_epoch: u64,
    },
    /// A node is suspected to be failing.
    MemberSuspected { node: NodeId },
    /// A node has been confirmed dead.
    MemberFailed { node: NodeId },
    /// A node that was suspected or declared dead is alive again.
    MemberAlive { node: NodeId },
    /// A node's slot claim changed.
    SlotsChanged {
        node: NodeId,
        slots: Vec<SlotRange>,
        config_epoch: u64,
        /// `true` when accepted at a strictly higher incarnation despite a
        /// lower `config_epoch` (a primary self-refuting a forged inflated
        /// epoch), signaling [`ClusterState`](crate::ClusterState) to reset
        /// the node's epoch downward instead of rejecting the claim.
        authoritative_refutation: bool,
    },
    /// A node's role changed (primary ↔ replica).
    RoleChanged { node: NodeId, role: PeerRole },
    /// A replica requested votes for a failover election.
    VoteRequested {
        candidate: NodeId,
        /// The primary the candidate wants to replace.
        failed_primary: NodeId,
        epoch: u64,
        /// Candidate's replication offset at the time of the request.
        offset: u64,
    },
    /// A primary granted its vote to a candidate.
    VoteGranted {
        voter: NodeId,
        candidate: NodeId,
        epoch: u64,
    },
}

/// Pure synchronous SWIM gossip state machine for membership and failure detection.
pub struct GossipEngine {
    local_id: NodeId,
    local_addr: SocketAddr,
    incarnation: u64,
    config: GossipConfig,
    members: HashMap<NodeId, MemberState>,
    /// Highest incarnation at which an authoritative role observation
    /// (`RoleChanged`, `SlotsChanged`, or `Welcome`) was recorded for a member.
    /// Kept separate from `MemberState::incarnation` so liveness updates like
    /// `Alive` cannot mask a pending `RoleChanged` anti-entropy update at the
    /// same or lower incarnation, while preventing duplicate or conflicting
    /// role updates at the same incarnation from oscillating or re-triggering
    /// dissemination.
    role_incarnations: HashMap<NodeId, u64>,
    /// Highest incarnation at which a slot claim (`SlotsChanged` or `Welcome`
    /// carrying slots/epoch) was recorded for a member. Kept separate from
    /// liveness `MemberState::incarnation` so a primary refuting a forged
    /// `SlotsChanged` with an inflated `config_epoch` can restore peers' slot
    /// state at a strictly higher incarnation even if its `Alive` refutation
    /// arrives first.
    slot_incarnations: HashMap<NodeId, u64>,
    dissemination: DisseminationQueue,
    next_seq: u64,
    pending_probes: HashMap<u64, PendingProbe>,
    pending_events: Vec<GossipEvent>,
    local_slots: Vec<SlotRange>,
    local_config_epoch: u64,
    local_role: PeerRole,
    local_repl_offset: u64,
    relay_pending: HashMap<u64, RelayEntry>,
    join_window: RateWindow,
    ping_window: RateWindow,
    ack_window: RateWindow,
    ping_req_window: RateWindow,
    election_window: RateWindow,
    slots_announce_window: RateWindow,
    pending_joins: HashMap<SocketAddr, Instant>,
}

impl GossipEngine {
    /// Creates a new gossip engine.
    pub fn new(local_id: NodeId, local_addr: SocketAddr, config: GossipConfig) -> Self {
        Self {
            local_id,
            local_addr,
            incarnation: 1,
            config,
            members: HashMap::new(),
            role_incarnations: HashMap::new(),
            slot_incarnations: HashMap::new(),
            dissemination: DisseminationQueue::default(),
            next_seq: 1,
            pending_probes: HashMap::new(),
            pending_events: Vec::new(),
            local_slots: Vec::new(),
            local_config_epoch: 0,
            local_role: PeerRole::Primary,
            local_repl_offset: 0,
            relay_pending: HashMap::new(),
            join_window: RateWindow::new(),
            ping_window: RateWindow::new(),
            ack_window: RateWindow::new(),
            ping_req_window: RateWindow::new(),
            election_window: RateWindow::new(),
            slots_announce_window: RateWindow::new(),
            pending_joins: HashMap::new(),
        }
    }

    /// Returns the local node ID.
    pub fn local_id(&self) -> NodeId {
        self.local_id
    }

    /// Returns how long a suspected node stays unanswered before being declared dead.
    pub fn failure_timeout(&self) -> Duration {
        self.config.protocol_period * self.config.suspicion_mult
    }

    /// Returns the local node's current incarnation number.
    pub fn local_incarnation(&self) -> u64 {
        self.incarnation
    }

    /// Increments the local incarnation (capped at `MAX_INCARNATION`) and
    /// returns the new value.
    ///
    /// Peers apply an update about this node only when its incarnation is newer
    /// than the last one they saw, so local role or slot changes bump it first.
    pub fn bump_incarnation(&mut self) -> u64 {
        self.incarnation = self.incarnation.saturating_add(1).min(MAX_INCARNATION);
        self.incarnation
    }

    /// Restores the incarnation number from a previous session (capped at
    /// `MAX_INCARNATION`) so the node does not regress after restart.
    pub fn set_incarnation(&mut self, n: u64) {
        self.incarnation = n.min(MAX_INCARNATION);
    }

    /// Sets the local node's role advertised in `Welcome` replies and
    /// piggybacked on `Ping`/`Ack` messages.
    pub fn set_local_role(&mut self, role: PeerRole) {
        self.local_role = role;
    }

    /// Returns an iterator over all known members.
    pub fn members(&self) -> impl Iterator<Item = &MemberState> {
        self.members.values()
    }

    /// Returns gossip addresses for all non-dead (`Alive` or `Suspect`) members.
    pub fn alive_member_addrs(&self) -> Vec<SocketAddr> {
        self.members
            .values()
            .filter(|m| m.state != MemberStatus::Dead)
            .map(|m| m.addr)
            .collect()
    }

    /// Returns the number of `Alive` members (excluding self).
    pub fn alive_count(&self) -> usize {
        self.members
            .values()
            .filter(|m| m.state == MemberStatus::Alive)
            .count()
    }

    /// Updates the local node's slot ownership and config epoch advertised in
    /// `Welcome` replies and piggybacked on `Ping`/`Ack` messages.
    pub fn set_local_slots(&mut self, slots: Vec<SlotRange>, config_epoch: u64) {
        self.local_slots = slots;
        self.local_config_epoch = config_epoch;
    }

    /// Sets the local replication offset sent in outgoing `Ping` and `Ack` messages.
    pub fn set_repl_offset(&mut self, offset: u64) {
        self.local_repl_offset = offset;
    }

    /// Queues a slot ownership update for epidemic gossip propagation.
    pub fn queue_slots_update(
        &mut self,
        node: NodeId,
        incarnation: u64,
        config_epoch: u64,
        slots: Vec<SlotRange>,
    ) {
        self.queue_update(NodeUpdate::SlotsChanged {
            node,
            incarnation,
            config_epoch,
            slots,
        });
    }

    /// Queues a role change update for epidemic gossip propagation.
    pub fn queue_role_update(&mut self, node: NodeId, incarnation: u64, role: PeerRole) {
        let incarnation = incarnation.min(MAX_INCARNATION);
        if node == self.local_id {
            self.local_role = role;
            self.incarnation = self.incarnation.max(incarnation);
        }
        self.queue_update(NodeUpdate::RoleChanged {
            node,
            incarnation,
            role,
        });
    }

    /// Builds a direct `VoteRequest` election message to `voter`, or `None` if
    /// `voter` is unknown.
    pub fn vote_request(
        &self,
        voter: NodeId,
        failed_primary: NodeId,
        epoch: u64,
        offset: u64,
    ) -> Option<(SocketAddr, GossipMessage)> {
        self.election_message(
            voter,
            ElectionMessage::VoteRequest {
                candidate: self.local_id,
                failed_primary,
                epoch,
                offset,
            },
        )
    }

    /// Builds a direct `VoteGranted` election message to `candidate`, or `None`
    /// if `candidate` is unknown.
    pub fn vote_granted(
        &self,
        candidate: NodeId,
        epoch: u64,
    ) -> Option<(SocketAddr, GossipMessage)> {
        self.election_message(
            candidate,
            ElectionMessage::VoteGranted {
                voter: self.local_id,
                candidate,
                epoch,
            },
        )
    }

    fn election_message(
        &self,
        to: NodeId,
        message: ElectionMessage,
    ) -> Option<(SocketAddr, GossipMessage)> {
        let addr = self.members.get(&to)?.addr;
        Some((
            addr,
            GossipMessage::Election {
                sender: self.local_id,
                message,
            },
        ))
    }

    /// Stops tracking `id` (e.g. a replaced `CLUSTER MEET` placeholder or a
    /// node removed via `CLUSTER FORGET`).
    pub fn remove_member(&mut self, id: NodeId) {
        self.members.remove(&id);
        self.role_incarnations.remove(&id);
        self.slot_incarnations.remove(&id);
    }

    /// Adds a seed node to bootstrap cluster discovery and marks its address
    /// as an expected source of `Welcome` replies.
    pub fn add_seed(&mut self, id: NodeId, addr: SocketAddr) {
        if id == self.local_id {
            return;
        }
        self.insert_member(id, addr);
        if self.members.contains_key(&id) {
            self.record_pending_join(addr);
        }
    }

    /// Adds a peer restored from persisted cluster config with its saved role,
    /// slots, and config epoch so `Welcome` replies describe it accurately.
    pub fn add_known_node(
        &mut self,
        id: NodeId,
        addr: SocketAddr,
        role: PeerRole,
        slots: Vec<SlotRange>,
        config_epoch: u64,
    ) {
        self.insert_member(id, addr);
        if let Some(member) = self.members.get_mut(&id) {
            let clamped_epoch = config_epoch.min(MAX_CONFIG_EPOCH);
            let has_slot_state = !slots.is_empty() || clamped_epoch > 0;
            member.role = role;
            member.slots = slots;
            member.config_epoch = clamped_epoch;
            // Initialize liveness and role incarnations to at least 1 so
            // restarted nodes advertise non-zero role incarnations in `Welcome`
            // and joiners relay persisted replica roles.
            member.incarnation = member.incarnation.max(1);
            let role_inc = self.role_incarnations.entry(id).or_insert(0);
            *role_inc = (*role_inc).max(1);
            if has_slot_state {
                let slot_inc = self.slot_incarnations.entry(id).or_insert(0);
                *slot_inc = (*slot_inc).max(1);
            }
        }
    }

    /// Creates a `Join` message to send to a seed node.
    pub fn create_join_message(&self) -> GossipMessage {
        GossipMessage::Join {
            sender: self.local_id,
            sender_addr: self.local_addr,
        }
    }

    /// Returns this node's rank among non-dead replicas of `primary`: how many
    /// sibling replicas reported a higher replication offset (ties broken by
    /// lower node ID). Rank 0 asks for votes first during automatic failover.
    pub fn replica_rank(&self, primary: NodeId) -> usize {
        let key = |offset: u64, id: NodeId| (Reverse(offset), id.0);
        let ours = key(self.local_repl_offset, self.local_id);
        self.members
            .values()
            .filter(|m| m.role.replicates() == Some(primary) && m.state != MemberStatus::Dead)
            .filter(|m| key(m.repl_offset, m.id) < ours)
            .count()
    }

    /// Drains and returns all events produced since the last call.
    pub fn take_events(&mut self) -> Vec<GossipEvent> {
        std::mem::take(&mut self.pending_events)
    }

    /// Runs one SWIM protocol period: checks timeouts, cleans up stale relays,
    /// and probes one random member.
    ///
    /// Returns all outgoing `(destination, message)` pairs to send.
    pub fn tick(&mut self) -> Vec<(SocketAddr, GossipMessage)> {
        let now = Instant::now();
        let mut outgoing = self.check_probe_timeouts(now);
        self.check_suspicion_timeouts(now);
        self.cleanup_stale_relays(now);
        self.prune_pending_joins(now);

        if let Some(probe) = self.probe_random_member(now) {
            outgoing.push(probe);
        }
        outgoing
    }

    /// Handles an incoming gossip message and returns any outgoing messages to send.
    pub fn handle_message(
        &mut self,
        msg: GossipMessage,
        from: SocketAddr,
    ) -> Vec<(SocketAddr, GossipMessage)> {
        match msg {
            GossipMessage::Ping {
                seq,
                sender,
                repl_offset,
                updates,
            } => self.handle_ping(seq, sender, repl_offset, updates, from),
            GossipMessage::PingReq {
                seq,
                sender,
                target,
                target_addr,
            } => self.handle_ping_req(seq, sender, target, target_addr, from),
            GossipMessage::Ack {
                seq,
                sender,
                repl_offset,
                updates,
            } => self.handle_ack(seq, sender, repl_offset, updates, from),
            GossipMessage::Join {
                sender,
                sender_addr,
            } => self.handle_join(sender, sender_addr, from),
            GossipMessage::Welcome { sender, members } => {
                self.handle_welcome(sender, members, from);
                Vec::new()
            }
            GossipMessage::Election { sender, message } => {
                self.handle_election(sender, message, from);
                Vec::new()
            }
            GossipMessage::SlotsAnnounce {
                sender,
                incarnation,
                config_epoch,
                slots,
            } => {
                self.handle_slots_announce(sender, incarnation, config_epoch, slots, from);
                Vec::new()
            }
        }
    }

    // -- Incoming message handlers --

    fn handle_ping(
        &mut self,
        seq: u64,
        sender: NodeId,
        repl_offset: u64,
        updates: Vec<NodeUpdate>,
        from: SocketAddr,
    ) -> Vec<(SocketAddr, GossipMessage)> {
        if !self.ping_window.take(MAX_PINGS_PER_SEC) {
            debug!(
                "dropping ping from {}: too many pings this second",
                sender.short()
            );
            return Vec::new();
        }
        trace!("received ping seq={seq} from {}", sender.short());
        self.ensure_member(sender, from);
        let sender_claims = self.extract_sender_claims(sender, from, &updates);
        self.apply_updates(updates);
        if self.members.get(&sender).is_some_and(|m| m.addr == from) {
            self.record_repl_offset(sender, repl_offset);
        }

        let mut response_updates = self.updates_for(sender);
        self.append_sender_refutation_hints(sender, sender_claims, &mut response_updates);
        vec![(
            from,
            GossipMessage::Ack {
                seq,
                sender: self.local_id,
                repl_offset: self.local_repl_offset,
                updates: response_updates,
            },
        )]
    }

    fn handle_ack(
        &mut self,
        seq: u64,
        sender: NodeId,
        repl_offset: u64,
        updates: Vec<NodeUpdate>,
        from: SocketAddr,
    ) -> Vec<(SocketAddr, GossipMessage)> {
        let now = Instant::now();
        let Some(matched) = self.find_ack_match(seq, sender, from, now) else {
            debug!(
                "ignoring unsolicited or mismatched ack seq={seq} from {} at {from}",
                sender.short()
            );
            return Vec::new();
        };
        if !self.ack_window.take(MAX_ACKS_PER_SEC) {
            debug!(
                "dropping ack from {}: too many acks this second",
                sender.short()
            );
            return Vec::new();
        }
        trace!("received ack seq={seq} from {}", sender.short());
        self.ensure_member(sender, from);
        self.apply_updates(updates);
        self.record_repl_offset(sender, repl_offset);
        self.complete_ack_match(matched, seq, now)
    }

    fn handle_join(
        &mut self,
        sender: NodeId,
        sender_addr: SocketAddr,
        from: SocketAddr,
    ) -> Vec<(SocketAddr, GossipMessage)> {
        if !self.join_window.take(MAX_JOINS_PER_SEC) {
            debug!(
                "dropping join from {}: too many joins this second",
                sender.short()
            );
            return Vec::new();
        }
        info!("node {} joining from {sender_addr}", sender.short());

        self.ensure_member(sender, sender_addr);
        if sender != self.local_id && !self.members.contains_key(&sender) {
            return Vec::new();
        }

        self.queue_update(NodeUpdate::Alive {
            node: sender,
            addr: sender_addr,
            incarnation: 1,
        });

        // List this node first so the joiner immediately learns our role and slots.
        let mut members = Vec::with_capacity(self.members.len() + 1);
        members.push(MemberInfo {
            id: self.local_id,
            addr: self.local_addr,
            incarnation: self.incarnation,
            role: self.local_role,
            config_epoch: self.local_config_epoch,
            slots: self.local_slots.clone(),
        });
        members.extend(
            self.members
                .values()
                .filter(|m| m.state == MemberStatus::Alive)
                .map(|m| MemberInfo {
                    id: m.id,
                    addr: m.addr,
                    // Advertise the last authoritative role incarnation rather
                    // than liveness `m.incarnation`, so a peer that saw only a
                    // newer `Alive` refutation cannot certify a stale `Primary`
                    // role at that higher incarnation and lock out anti-entropy.
                    incarnation: self.role_incarnations.get(&m.id).copied().unwrap_or(0),
                    role: m.role,
                    config_epoch: m.config_epoch,
                    slots: m.slots.clone(),
                }),
        );

        GossipMessage::welcomes(self.local_id, members)
            .into_iter()
            .map(|welcome| (from, welcome))
            .collect()
    }

    fn handle_welcome(&mut self, sender: NodeId, members: Vec<MemberInfo>, from: SocketAddr) {
        let now = Instant::now();
        self.prune_pending_joins(now);

        let expected_from_join = self.pending_joins.contains_key(&from);
        let from_known_alive = self
            .members
            .get(&sender)
            .is_some_and(|m| m.state == MemberStatus::Alive && m.addr == from);
        if !expected_from_join && !from_known_alive {
            warn!(
                "ignoring unsolicited welcome from {} at {from}",
                sender.short()
            );
            return;
        }

        info!(
            "received welcome from {} with {} members",
            sender.short(),
            members.len()
        );

        for member in members {
            self.apply_welcome_member(member, now);
        }

        if self.ensure_member(sender, from) {
            self.queue_update(NodeUpdate::Alive {
                node: sender,
                addr: from,
                incarnation: 0,
            });
        }
    }

    /// Merges one member entry from a validated `Welcome` message, updating an
    /// existing peer's role/slots or inserting a newly learned peer.
    fn apply_welcome_member(&mut self, info: MemberInfo, now: Instant) {
        if !self.plausible_incarnation(info.id, info.incarnation) {
            warn!(
                "rejecting welcome member {} with incarnation {}",
                info.id.short(),
                info.incarnation
            );
            return;
        }
        if info.id == self.local_id {
            let config_epoch = info.config_epoch.min(MAX_CONFIG_EPOCH);
            let slots_or_epoch_mismatch = if self.local_role.is_primary() {
                info.slots != self.local_slots || config_epoch > self.local_config_epoch
            } else {
                !info.slots.is_empty()
            };
            if info.incarnation > self.incarnation
                || (info.incarnation == self.incarnation && info.role != self.local_role)
                || slots_or_epoch_mismatch
            {
                self.refute_self_state(info.incarnation, true);
            }
            return;
        }

        let config_epoch = info.config_epoch.min(MAX_CONFIG_EPOCH);
        if let Some(member) = self.members.get_mut(&info.id) {
            let role_inc = self.role_incarnations.entry(info.id).or_insert(0);
            let mut relay_role = None;
            let mut relay_slots = None;

            // Gate role updates on `role_inc` independently of liveness
            // `member.incarnation` so a routine `Alive` refutation cannot
            // reject an authoritative role advertised in `Welcome`.
            if info.incarnation > *role_inc {
                member.incarnation = member.incarnation.max(info.incarnation);
                *role_inc = info.incarnation;
                if member.role != info.role {
                    member.role = info.role;
                    if !info.role.is_primary() {
                        member.slots.clear();
                    }
                    self.pending_events.push(GossipEvent::RoleChanged {
                        node: info.id,
                        role: info.role,
                    });
                    relay_role = Some(NodeUpdate::RoleChanged {
                        node: info.id,
                        incarnation: info.incarnation,
                        role: info.role,
                    });
                }
            }

            if config_epoch > member.config_epoch
                && info.incarnation >= *role_inc
                && member.role.is_primary() == info.role.is_primary()
            {
                member.config_epoch = config_epoch;
                member.slots = info.slots.clone();
                if info.incarnation > 0 {
                    let slot_inc = self.slot_incarnations.entry(info.id).or_insert(0);
                    *slot_inc = (*slot_inc).max(info.incarnation);
                }
                self.pending_events.push(GossipEvent::SlotsChanged {
                    node: info.id,
                    slots: info.slots.clone(),
                    config_epoch,
                    authoritative_refutation: false,
                });
                // Never relay SlotsChanged for a replica (e.g. a former primary
                // after DELSLOTS + CLUSTER REPLICATE), since peers treat
                // SlotsChanged as a Primary claim. Also never inflate a stale
                // Welcome entry's incarnation with `member.incarnation`: only
                // relay when `info.incarnation` is current with both role and
                // liveness incarnations, and always stamp `info.incarnation`.
                if info.role.is_primary()
                    && member.role.is_primary()
                    && info.incarnation >= *role_inc
                    && info.incarnation >= member.incarnation
                {
                    relay_slots = Some(NodeUpdate::SlotsChanged {
                        node: info.id,
                        incarnation: info.incarnation,
                        config_epoch,
                        slots: info.slots,
                    });
                }
            }

            if let Some(role_update) = relay_role {
                self.queue_update(role_update);
            }
            if let Some(slots_update) = relay_slots {
                self.queue_update(slots_update);
            }
            return;
        }

        if self.members.len() >= MAX_CLUSTER_NODES {
            warn!(
                "ignoring welcome member {}: cluster node cap ({MAX_CLUSTER_NODES}) reached",
                info.id.short()
            );
            return;
        }

        let MemberInfo {
            id,
            addr,
            incarnation,
            role,
            slots,
            ..
        } = info;
        self.members.insert(
            id,
            MemberState {
                id,
                addr,
                incarnation,
                state: MemberStatus::Alive,
                state_change: now,
                role,
                slots: slots.clone(),
                config_epoch,
                repl_offset: 0,
            },
        );
        if incarnation > 0 {
            self.role_incarnations.insert(id, incarnation);
            if !slots.is_empty() || config_epoch > 0 {
                self.slot_incarnations.insert(id, incarnation);
            }
        }
        self.emit(GossipEvent::MemberJoined {
            node: id,
            addr,
            slots,
            config_epoch,
        });
        // Disseminate newly learned peers so nodes introduced via a common seed
        // (star-topology MEET) converge to a full mesh.
        self.queue_update(NodeUpdate::Alive {
            node: id,
            addr,
            incarnation,
        });
        // Joining nodes start out as primaries; notify cluster state about
        // replicas so they are not counted as voting primaries.
        if !role.is_primary() {
            self.emit(GossipEvent::RoleChanged { node: id, role });
            if incarnation > 0 {
                self.queue_update(NodeUpdate::RoleChanged {
                    node: id,
                    incarnation,
                    role,
                });
            }
        }
    }

    fn handle_election(&mut self, sender: NodeId, message: ElectionMessage, from: SocketAddr) {
        // Every node shares the cluster secret, so verify both that the packet
        // came from the sender's known address and that the payload names sender.
        let from_sender = self.members.get(&sender).is_some_and(|m| m.addr == from);
        let names_sender = match message {
            ElectionMessage::VoteRequest { candidate, .. } => candidate == sender,
            ElectionMessage::VoteGranted { voter, .. } => voter == sender,
        };
        if !(from_sender && names_sender) {
            debug!(
                "ignoring election message claiming to be from {} sent from {from}",
                sender.short()
            );
            return;
        }
        if !self.election_window.take(MAX_ELECTIONS_PER_SEC) {
            debug!(
                "dropping election message from {}: too many election messages this second",
                sender.short()
            );
            return;
        }

        match message {
            ElectionMessage::VoteRequest {
                candidate,
                failed_primary,
                epoch,
                offset,
            } => self.emit(GossipEvent::VoteRequested {
                candidate,
                failed_primary,
                epoch,
                offset,
            }),
            ElectionMessage::VoteGranted {
                voter,
                candidate,
                epoch,
            } => self.emit(GossipEvent::VoteGranted {
                voter,
                candidate,
                epoch,
            }),
        }
    }

    fn handle_slots_announce(
        &mut self,
        sender: NodeId,
        incarnation: u64,
        config_epoch: u64,
        slots: Vec<SlotRange>,
        from: SocketAddr,
    ) {
        // Every node shares the cluster secret, so verify the announcement
        // came from `sender`'s known gossip address before accepting it.
        if self.members.get(&sender).is_none_or(|m| m.addr != from) {
            debug!(
                "ignoring slots announce claiming to be from {} sent from {from}",
                sender.short()
            );
            return;
        }
        if !self.slots_announce_window.take(MAX_SLOTS_ANNOUNCE_PER_SEC) {
            debug!(
                "dropping slots announce from {}: too many announcements this second",
                sender.short()
            );
            return;
        }
        self.apply_update(
            NodeUpdate::SlotsChanged {
                node: sender,
                incarnation,
                config_epoch,
                slots,
            },
            Instant::now(),
        );
    }

    // -- Membership and update helpers --

    fn record_repl_offset(&mut self, id: NodeId, offset: u64) {
        if let Some(member) = self.members.get_mut(&id) {
            member.repl_offset = offset;
        }
    }

    fn prune_pending_joins(&mut self, now: Instant) {
        self.pending_joins
            .retain(|_, at| now.duration_since(*at) <= PENDING_JOIN_TTL);
    }

    fn record_pending_join(&mut self, addr: SocketAddr) {
        let now = Instant::now();
        self.prune_pending_joins(now);
        if self.pending_joins.contains_key(&addr) || self.pending_joins.len() < MAX_CLUSTER_NODES {
            self.pending_joins.insert(addr, now);
        }
    }

    /// Inserts a member not seen before (without emitting `MemberJoined`) and
    /// returns `true` if newly inserted.
    ///
    /// Used by local bootstrap/restore methods (`add_seed`, `add_known_node`)
    /// where the caller already manages `ClusterState`.
    fn insert_member(&mut self, id: NodeId, addr: SocketAddr) -> bool {
        if id == self.local_id || self.members.contains_key(&id) {
            return false;
        }
        if self.members.len() >= MAX_CLUSTER_NODES {
            warn!(
                "ignoring new member {}: cluster node cap ({MAX_CLUSTER_NODES}) reached",
                id.short()
            );
            return false;
        }
        self.members
            .insert(id, MemberState::new(id, addr, 0, Instant::now()));
        true
    }

    /// Adds a newly discovered member from an incoming gossip message, emits
    /// [`GossipEvent::MemberJoined`] if inserted, and returns `true` if newly
    /// inserted.
    ///
    /// Like [`ClusterState`](crate::ClusterState), a newly discovered node
    /// starts as a primary with no slots until a role or slot update says
    /// otherwise.
    pub(super) fn ensure_member(&mut self, id: NodeId, addr: SocketAddr) -> bool {
        if !self.insert_member(id, addr) {
            return false;
        }
        self.emit(GossipEvent::MemberJoined {
            node: id,
            addr,
            slots: Vec::new(),
            config_epoch: 0,
        });
        true
    }

    pub(super) fn emit(&mut self, event: GossipEvent) {
        self.pending_events.push(event);
    }

    /// Returns whether an update about `node` at `incarnation` is plausible.
    ///
    /// Nodes raise their own incarnation one step at a time, so a large jump
    /// past what we know indicates a bug or an attempt to exhaust the
    /// incarnation space (including claims about self, since refuting one
    /// adopts its incarnation + 1).
    fn plausible_incarnation(&self, node: NodeId, incarnation: u64) -> bool {
        let known = if node == self.local_id {
            Some(self.incarnation)
        } else {
            self.members.get(&node).map(|m| {
                let role_inc = self.role_incarnations.get(&node).copied().unwrap_or(0);
                m.incarnation.max(role_inc)
            })
        };
        incarnation <= MAX_INCARNATION
            && known.is_none_or(|k| incarnation <= k.saturating_add(MAX_INCARNATION_JUMP))
    }

    /// Extracts self-claims carried by a `Ping` from `sender`'s verified
    /// address so `Ack` can remind `sender` if our local state for it is ahead
    /// or conflicting (e.g. after a forged gossip update whose burst was lost).
    fn extract_sender_claims(
        &self,
        sender: NodeId,
        from: SocketAddr,
        updates: &[NodeUpdate],
    ) -> SenderClaims {
        if sender == self.local_id || self.members.get(&sender).is_none_or(|m| m.addr != from) {
            return SenderClaims::default();
        }
        let mut claims = SenderClaims::default();
        for update in updates {
            match update {
                NodeUpdate::RoleChanged {
                    node,
                    incarnation,
                    role,
                } if *node == sender => {
                    claims.role = Some((*incarnation, *role));
                }
                NodeUpdate::SlotsChanged {
                    node,
                    incarnation,
                    config_epoch,
                    slots,
                } if *node == sender => {
                    claims.slots = Some((*incarnation, *config_epoch, slots.clone()));
                }
                _ => {}
            }
        }
        claims
    }

    /// Appends unicast refutation hints to an outgoing `Ack` when `sender`
    /// advertised an older incarnation, conflicting role, or older slot epoch
    /// than we currently hold for it.
    fn append_sender_refutation_hints(
        &self,
        sender: NodeId,
        claims: SenderClaims,
        response_updates: &mut Vec<NodeUpdate>,
    ) {
        if claims.role.is_none() && claims.slots.is_none() {
            return;
        }
        let Some(member) = self.members.get(&sender) else {
            return;
        };
        let role_inc = self.role_incarnations.get(&sender).copied().unwrap_or(0);
        let slot_inc = self.slot_incarnations.get(&sender).copied().unwrap_or(0);
        let mut used_bytes: usize = response_updates.iter().map(NodeUpdate::encoded_len).sum();
        let mut push_hint = |hint: NodeUpdate| {
            let len = hint.encoded_len();
            if used_bytes.saturating_add(len) <= MAX_PIGGYBACK_BYTES
                && !response_updates.contains(&hint)
            {
                used_bytes += len;
                response_updates.push(hint);
            }
        };

        if let Some((claimed_inc, claimed_role)) = claims.role {
            if role_inc > 0
                && (claimed_inc < role_inc
                    || (claimed_inc == role_inc && claimed_role != member.role))
            {
                push_hint(NodeUpdate::RoleChanged {
                    node: sender,
                    incarnation: role_inc,
                    role: member.role,
                });
            } else if claimed_inc < member.incarnation {
                push_hint(NodeUpdate::Alive {
                    node: sender,
                    addr: member.addr,
                    incarnation: member.incarnation,
                });
            }
        }

        if let Some((claimed_inc, claimed_epoch, claimed_slots)) = claims.slots {
            let clamped_epoch = claimed_epoch.min(MAX_CONFIG_EPOCH);
            if claimed_inc <= slot_inc
                && (clamped_epoch < member.config_epoch
                    || (claimed_inc == slot_inc && claimed_slots != member.slots))
            {
                push_hint(NodeUpdate::SlotsChanged {
                    node: sender,
                    incarnation: slot_inc,
                    config_epoch: member.config_epoch,
                    slots: member.slots.clone(),
                });
            } else if claimed_inc < member.incarnation {
                push_hint(NodeUpdate::Alive {
                    node: sender,
                    addr: member.addr,
                    incarnation: member.incarnation,
                });
            }
        }
    }

    fn apply_updates(&mut self, updates: Vec<NodeUpdate>) {
        if updates.is_empty() {
            return;
        }
        let now = Instant::now();
        for update in updates {
            self.apply_update(update, now);
        }
    }

    fn apply_update(&mut self, update: NodeUpdate, now: Instant) {
        let (node, incarnation) = match &update {
            NodeUpdate::Alive {
                node, incarnation, ..
            }
            | NodeUpdate::Suspect { node, incarnation }
            | NodeUpdate::Dead { node, incarnation }
            | NodeUpdate::SlotsChanged {
                node, incarnation, ..
            }
            | NodeUpdate::RoleChanged {
                node, incarnation, ..
            } => (*node, *incarnation),
        };

        if !self.plausible_incarnation(node, incarnation) {
            warn!(
                "rejecting gossip update for {} with incarnation {incarnation}",
                node.short()
            );
            return;
        }

        match update {
            NodeUpdate::Alive {
                node,
                addr,
                incarnation,
            } => self.apply_alive(node, addr, incarnation, now),
            NodeUpdate::Suspect { node, incarnation } => {
                self.apply_suspect(node, incarnation, now);
            }
            NodeUpdate::Dead { node, incarnation } => {
                self.apply_dead(node, incarnation, now);
            }
            NodeUpdate::SlotsChanged {
                node,
                incarnation,
                config_epoch,
                slots,
            } => self.apply_slots_changed(node, incarnation, config_epoch, slots),
            NodeUpdate::RoleChanged {
                node,
                incarnation,
                role,
            } => self.apply_role_changed(node, incarnation, role),
        }
    }

    fn apply_alive(&mut self, node: NodeId, addr: SocketAddr, incarnation: u64, now: Instant) {
        if node == self.local_id {
            if incarnation > self.incarnation {
                self.refute_self_state(incarnation, true);
            }
            return;
        }
        if let Some(member) = self.members.get_mut(&node) {
            // Keep the existing known address: any node sharing the cluster
            // secret can emit Alive, so moving a peer's address would redirect
            // its election messages.
            if incarnation > member.incarnation {
                member.incarnation = incarnation;
                let trusted_addr = member.addr;
                if member.state != MemberStatus::Alive {
                    member.state = MemberStatus::Alive;
                    member.state_change = now;
                    self.emit(GossipEvent::MemberAlive { node });
                }
                self.queue_update(NodeUpdate::Alive {
                    node,
                    addr: trusted_addr,
                    incarnation,
                });
            }
        } else if self.members.len() < MAX_CLUSTER_NODES {
            self.members
                .insert(node, MemberState::new(node, addr, incarnation, now));
            self.emit(GossipEvent::MemberJoined {
                node,
                addr,
                slots: Vec::new(),
                config_epoch: 0,
            });
            self.queue_update(NodeUpdate::Alive {
                node,
                addr,
                incarnation,
            });
        } else {
            warn!(
                "ignoring alive update for {}: cluster node cap ({MAX_CLUSTER_NODES}) reached",
                node.short()
            );
        }
    }

    fn apply_suspect(&mut self, node: NodeId, incarnation: u64, now: Instant) {
        if node == self.local_id {
            if incarnation >= self.incarnation {
                self.refute_self(incarnation);
            }
            return;
        }
        if let Some(member) = self.members.get_mut(&node) {
            if incarnation >= member.incarnation && member.state == MemberStatus::Alive {
                member.incarnation = incarnation;
                member.state = MemberStatus::Suspect;
                member.state_change = now;
                self.queue_update(NodeUpdate::Suspect { node, incarnation });
                self.emit(GossipEvent::MemberSuspected { node });
            }
        }
    }

    fn apply_dead(&mut self, node: NodeId, incarnation: u64, now: Instant) {
        if node == self.local_id {
            if incarnation >= self.incarnation {
                self.refute_self(incarnation);
            }
            return;
        }
        if let Some(member) = self.members.get_mut(&node) {
            if incarnation >= member.incarnation && member.state != MemberStatus::Dead {
                member.incarnation = incarnation;
                member.state = MemberStatus::Dead;
                member.state_change = now;
                self.queue_update(NodeUpdate::Dead { node, incarnation });
                self.emit(GossipEvent::MemberFailed { node });
            }
        }
    }

    fn apply_slots_changed(
        &mut self,
        node: NodeId,
        incarnation: u64,
        config_epoch: u64,
        slots: Vec<SlotRange>,
    ) {
        let config_epoch = config_epoch.min(MAX_CONFIG_EPOCH);
        if node == self.local_id {
            let mismatched = if self.local_role.is_primary() {
                incarnation > self.incarnation
                    || slots != self.local_slots
                    || config_epoch > self.local_config_epoch
            } else {
                incarnation > self.incarnation || !slots.is_empty()
            };
            if mismatched {
                self.refute_self_state(incarnation, true);
            }
            return;
        }
        let Some(member) = self.members.get_mut(&node) else {
            return;
        };
        let slot_inc = self.slot_incarnations.entry(node).or_insert(0);
        if incarnation < member.incarnation
            || (incarnation <= *slot_inc && config_epoch < member.config_epoch)
        {
            return;
        }

        let role_inc = self.role_incarnations.entry(node).or_insert(0);
        // Only a non-empty slot claim at a strictly newer role incarnation may
        // promote a known replica back to Primary; an empty or equal/older
        // incarnation SlotsChanged must never flip a replica (even with a
        // higher stale config_epoch) or lock out its RoleChanged anti-entropy.
        if !member.role.is_primary() && (slots.is_empty() || incarnation <= *role_inc) {
            return;
        }

        let was_replica = !member.role.is_primary();
        let authoritative_refutation =
            incarnation > *slot_inc && config_epoch < member.config_epoch;
        let strictly_newer = config_epoch > member.config_epoch
            || incarnation > *slot_inc
            || incarnation > member.incarnation
            || was_replica
            || (member.slots.is_empty() && !slots.is_empty());
        let content_changed =
            config_epoch != member.config_epoch || was_replica || member.slots != slots;

        member.incarnation = member.incarnation.max(incarnation);
        *slot_inc = (*slot_inc).max(incarnation);
        if !slots.is_empty() {
            *role_inc = (*role_inc).max(incarnation);
        }

        if !content_changed {
            return;
        }

        member.role = PeerRole::Primary;
        member.slots = slots.clone();
        member.config_epoch = config_epoch;
        // Emit RoleChanged before SlotsChanged when promoting a replica so
        // ClusterState updates the node's role even if the slot claim loses to
        // a higher epoch (where apply_slot_claim returns changed == false) and
        // any later RoleChanged at the same incarnation is deduplicated.
        if was_replica {
            self.emit(GossipEvent::RoleChanged {
                node,
                role: PeerRole::Primary,
            });
        }
        self.emit(GossipEvent::SlotsChanged {
            node,
            slots: slots.clone(),
            config_epoch,
            authoritative_refutation,
        });
        // Re-queue only on strictly advancing claims so conflicting slot lists
        // at the same (incarnation, config_epoch) cannot oscillate.
        if strictly_newer {
            self.queue_update(NodeUpdate::SlotsChanged {
                node,
                incarnation,
                config_epoch,
                slots,
            });
        }
    }

    fn apply_role_changed(&mut self, node: NodeId, incarnation: u64, role: PeerRole) {
        if node == self.local_id {
            if role != self.local_role || incarnation > self.incarnation {
                self.refute_self_state(incarnation, true);
            }
            return;
        }
        let Some(member) = self.members.get_mut(&node) else {
            return;
        };
        let role_inc = self.role_incarnations.entry(node).or_insert(0);
        if incarnation > *role_inc {
            let prev_role_inc = *role_inc;
            member.incarnation = member.incarnation.max(incarnation);
            *role_inc = incarnation;
            let changed = member.role != role;
            if changed {
                member.role = role;
                if !role.is_primary() {
                    member.slots.clear();
                }
                self.emit(GossipEvent::RoleChanged { node, role });
            }
            if changed || (prev_role_inc == 0 && !role.is_primary()) {
                self.queue_update(NodeUpdate::RoleChanged {
                    node,
                    incarnation,
                    role,
                });
            }
        }
    }

    /// Refutes a `Suspect` or `Dead` claim about this node by ensuring our
    /// incarnation exceeds `claimed_incarnation` (without ever lowering it)
    /// and queueing an `Alive` announcement.
    fn refute_self(&mut self, claimed_incarnation: u64) {
        self.incarnation = self
            .incarnation
            .max(claimed_incarnation.saturating_add(1))
            .min(MAX_INCARNATION);
        self.queue_update(NodeUpdate::Alive {
            node: self.local_id,
            addr: self.local_addr,
            incarnation: self.incarnation,
        });
    }

    /// Refutes a forged or conflicting `Alive`, `RoleChanged`, `SlotsChanged`,
    /// or `Welcome` claim about this node by bumping incarnation past
    /// `claimed_incarnation` and re-queueing authoritative local liveness,
    /// role, and (when primary) slot ownership updates without mutating
    /// `local_config_epoch`.
    fn refute_self_state(&mut self, claimed_incarnation: u64, always_queue_slots_if_primary: bool) {
        self.refute_self(claimed_incarnation);
        self.queue_update(NodeUpdate::RoleChanged {
            node: self.local_id,
            incarnation: self.incarnation,
            role: self.local_role,
        });
        if self.local_role.is_primary()
            && (always_queue_slots_if_primary || !self.local_slots.is_empty())
        {
            self.queue_update(NodeUpdate::SlotsChanged {
                node: self.local_id,
                incarnation: self.incarnation,
                config_epoch: self.local_config_epoch,
                slots: self.local_slots.clone(),
            });
        }
    }
}
