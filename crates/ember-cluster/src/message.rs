//! Binary wire format for cluster gossip messages.
//!
//! Uses a compact binary encoding for efficiency over the network.
//! All multi-byte integers are little-endian.

use std::io;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::auth::{ClusterSecret, TAG_LEN};
use crate::{NodeId, NodeRole, SlotRange};

/// Maximum number of members in a Welcome message or updates in a Ping/Ack.
/// Prevents allocation bombs from crafted messages.
const MAX_COLLECTION_COUNT: usize = 1024;

/// Most slot ranges one node can own: every other slot, each on its own.
/// Slot lists get this limit rather than `MAX_COLLECTION_COUNT`, which is
/// too small for a node that owns many scattered slots after resharding.
const MAX_SLOT_RANGES: usize = crate::SLOT_COUNT as usize / 2;

/// Most bytes of member entries in one Welcome. A UDP datagram holds at
/// most 65,507 bytes, and smaller ones are less likely to be fragmented.
const WELCOME_MEMBER_BYTES: usize = 8 * 1024;

/// How far a signed message's send time may be from the receiver's clock.
/// Nodes with a cluster secret need clocks that agree within this.
pub const MAX_MESSAGE_AGE: Duration = Duration::from_secs(30);

/// Wire discriminant for IPv4 addresses (4-byte address + 2-byte port).
const ADDR_IPV4: u8 = 4;
/// Wire discriminant for IPv6 addresses (16-byte address + 2-byte port).
const ADDR_IPV6: u8 = 6;

const NODE_ID_LEN: usize = 16;

// Message type tags.
const MSG_PING: u8 = 1;
const MSG_PING_REQ: u8 = 2;
const MSG_ACK: u8 = 3;
const MSG_JOIN: u8 = 4;
const MSG_WELCOME: u8 = 5;
const MSG_SLOTS_ANNOUNCE: u8 = 6;
const MSG_ELECTION: u8 = 7;

// Piggybacked update tags.
const UPDATE_ALIVE: u8 = 1;
const UPDATE_SUSPECT: u8 = 2;
const UPDATE_DEAD: u8 = 3;
// 4 was Left, which nothing sent.
const UPDATE_SLOTS_CHANGED: u8 = 5;
const UPDATE_ROLE_CHANGED: u8 = 6;

// Election payload tags (carried only inside MSG_ELECTION, never piggybacked).
const ELECTION_VOTE_REQUEST: u8 = 7;
const ELECTION_VOTE_GRANTED: u8 = 8;

/// Role of a peer in gossip messages and member state.
///
/// Combines primary/replica status with the optional replicated primary ID so
/// the invalid combination of a primary replicating another node cannot be
/// represented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerRole {
    /// Primary node that owns slots and accepts writes.
    Primary,
    /// Replica node mirroring the given primary, if assigned.
    Replica(Option<NodeId>),
}

impl PeerRole {
    /// Returns `true` if this role is primary.
    pub fn is_primary(self) -> bool {
        matches!(self, Self::Primary)
    }

    /// Returns the primary node ID if this is a replica with a configured primary.
    pub fn replicates(self) -> Option<NodeId> {
        match self {
            Self::Primary => None,
            Self::Replica(primary) => primary,
        }
    }

    /// Converts to the topology [`NodeRole`].
    pub fn node_role(self) -> NodeRole {
        match self {
            Self::Primary => NodeRole::Primary,
            Self::Replica(_) => NodeRole::Replica,
        }
    }
}

/// Payload of a direct [`GossipMessage::Election`] message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElectionMessage {
    /// A replica requesting votes to take over a failed primary.
    VoteRequest {
        /// Candidate requesting votes.
        candidate: NodeId,
        /// Primary the candidate wants to replace; voters verify its health
        /// themselves before granting.
        failed_primary: NodeId,
        /// Config epoch this election is contesting.
        epoch: u64,
        /// Candidate's replication offset; higher signals more up-to-date data.
        offset: u64,
    },
    /// A primary granting its vote to a candidate replica.
    VoteGranted {
        /// Primary casting the vote.
        voter: NodeId,
        /// Candidate receiving the vote.
        candidate: NodeId,
        /// Config epoch this vote is for.
        epoch: u64,
    },
}

/// Message types for the SWIM gossip protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GossipMessage {
    /// Direct probe to check if a node is alive.
    Ping {
        seq: u64,
        sender: NodeId,
        /// The sender's replication offset, which ranks replicas in a
        /// failover election.
        repl_offset: u64,
        /// Piggybacked state updates.
        updates: Vec<NodeUpdate>,
    },

    /// Request another node to probe a target on our behalf.
    PingReq {
        seq: u64,
        sender: NodeId,
        target: NodeId,
        target_addr: SocketAddr,
    },

    /// Response to a Ping or forwarded PingReq.
    Ack {
        seq: u64,
        sender: NodeId,
        /// The sender's replication offset, which ranks replicas in a
        /// failover election.
        repl_offset: u64,
        /// Piggybacked state updates.
        updates: Vec<NodeUpdate>,
    },

    /// Join request from a new node.
    Join {
        sender: NodeId,
        sender_addr: SocketAddr,
    },

    /// Welcome response with current cluster state.
    Welcome {
        sender: NodeId,
        members: Vec<MemberInfo>,
    },

    /// Direct slot announcement pushing current slot ownership to all peers
    /// without waiting for epidemic piggybacking.
    SlotsAnnounce {
        sender: NodeId,
        incarnation: u64,
        config_epoch: u64,
        slots: Vec<SlotRange>,
    },

    /// A failover vote request or grant, sent straight to the target node
    /// and never relayed, so the receiver can verify the sender's address.
    Election {
        sender: NodeId,
        message: ElectionMessage,
    },
}

/// A state update about a node, piggybacked on Ping and Ack messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeUpdate {
    /// Node is alive with given incarnation number.
    Alive {
        node: NodeId,
        addr: SocketAddr,
        incarnation: u64,
    },
    /// Node is suspected to be failing.
    Suspect { node: NodeId, incarnation: u64 },
    /// Node has been confirmed dead.
    Dead { node: NodeId, incarnation: u64 },
    /// Node's slot ownership changed. When two nodes claim a slot, the higher
    /// `config_epoch` wins.
    SlotsChanged {
        node: NodeId,
        incarnation: u64,
        config_epoch: u64,
        slots: Vec<SlotRange>,
    },
    /// Node's role changed (primary ↔ replica).
    RoleChanged {
        node: NodeId,
        incarnation: u64,
        role: PeerRole,
    },
}

/// Information about a cluster member sent in [`GossipMessage::Welcome`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberInfo {
    pub id: NodeId,
    pub addr: SocketAddr,
    pub incarnation: u64,
    pub role: PeerRole,
    pub config_epoch: u64,
    pub slots: Vec<SlotRange>,
}

impl NodeUpdate {
    /// Returns the exact number of wire bytes this update encodes to.
    pub fn encoded_len(&self) -> usize {
        match self {
            NodeUpdate::Alive { addr, .. } => 1 + NODE_ID_LEN + socket_addr_encoded_len(*addr) + 8,
            NodeUpdate::Suspect { .. } | NodeUpdate::Dead { .. } => 1 + NODE_ID_LEN + 8,
            NodeUpdate::SlotsChanged { slots, .. } => slots_changed_encoded_len(slots),
            NodeUpdate::RoleChanged { role, .. } => {
                1 + NODE_ID_LEN + 8 + peer_role_encoded_len(*role)
            }
        }
    }
}

impl MemberInfo {
    /// Returns the exact number of wire bytes this member entry encodes to.
    pub fn encoded_len(&self) -> usize {
        NODE_ID_LEN
            + socket_addr_encoded_len(self.addr)
            + 8
            + peer_role_encoded_len(self.role)
            + 8
            + slot_ranges_encoded_len(&self.slots)
    }
}

/// Returns the encoded byte length of a [`NodeUpdate::SlotsChanged`] carrying `slots`.
pub(crate) fn slots_changed_encoded_len(slots: &[SlotRange]) -> usize {
    1 + NODE_ID_LEN + 8 + 8 + slot_ranges_encoded_len(slots)
}

fn socket_addr_encoded_len(addr: SocketAddr) -> usize {
    match addr {
        SocketAddr::V4(_) => 1 + 4 + 2,
        SocketAddr::V6(_) => 1 + 16 + 2,
    }
}

fn peer_role_encoded_len(role: PeerRole) -> usize {
    match role {
        PeerRole::Primary | PeerRole::Replica(None) => 2,
        PeerRole::Replica(Some(_)) => 2 + NODE_ID_LEN,
    }
}

fn slot_ranges_encoded_len(ranges: &[SlotRange]) -> usize {
    2 + ranges.len().min(MAX_SLOT_RANGES) * 4
}

impl GossipMessage {
    /// Serializes the message to bytes.
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(256);
        self.encode_into(&mut buf);
        buf.freeze()
    }

    /// Serializes the message into `buf`.
    pub fn encode_into(&self, buf: &mut BytesMut) {
        match self {
            GossipMessage::Ping {
                seq,
                sender,
                repl_offset,
                updates,
            } => encode_probe(buf, MSG_PING, *seq, *sender, *repl_offset, updates),
            GossipMessage::PingReq {
                seq,
                sender,
                target,
                target_addr,
            } => {
                buf.put_u8(MSG_PING_REQ);
                buf.put_u64_le(*seq);
                encode_node_id(buf, *sender);
                encode_node_id(buf, *target);
                encode_socket_addr(buf, *target_addr);
            }
            GossipMessage::Ack {
                seq,
                sender,
                repl_offset,
                updates,
            } => encode_probe(buf, MSG_ACK, *seq, *sender, *repl_offset, updates),
            GossipMessage::Join {
                sender,
                sender_addr,
            } => {
                buf.put_u8(MSG_JOIN);
                encode_node_id(buf, *sender);
                encode_socket_addr(buf, *sender_addr);
            }
            GossipMessage::Welcome { sender, members } => {
                buf.put_u8(MSG_WELCOME);
                encode_node_id(buf, *sender);
                encode_slice(buf, members, encode_member_info);
            }
            GossipMessage::SlotsAnnounce {
                sender,
                incarnation,
                config_epoch,
                slots,
            } => {
                buf.put_u8(MSG_SLOTS_ANNOUNCE);
                encode_node_id(buf, *sender);
                buf.put_u64_le(*incarnation);
                buf.put_u64_le(*config_epoch);
                encode_slot_ranges(buf, slots);
            }
            GossipMessage::Election { sender, message } => {
                buf.put_u8(MSG_ELECTION);
                encode_node_id(buf, *sender);
                encode_election_message(buf, *message);
            }
        }
    }

    /// Deserializes a message from bytes.
    pub fn decode(mut buf: &[u8]) -> io::Result<Self> {
        match safe_get_u8(&mut buf)? {
            MSG_PING => {
                let (seq, sender, repl_offset, updates) = decode_probe(&mut buf)?;
                Ok(GossipMessage::Ping {
                    seq,
                    sender,
                    repl_offset,
                    updates,
                })
            }
            MSG_PING_REQ => {
                let seq = safe_get_u64_le(&mut buf)?;
                let sender = decode_node_id(&mut buf)?;
                let target = decode_node_id(&mut buf)?;
                let target_addr = decode_socket_addr(&mut buf)?;
                Ok(GossipMessage::PingReq {
                    seq,
                    sender,
                    target,
                    target_addr,
                })
            }
            MSG_ACK => {
                let (seq, sender, repl_offset, updates) = decode_probe(&mut buf)?;
                Ok(GossipMessage::Ack {
                    seq,
                    sender,
                    repl_offset,
                    updates,
                })
            }
            MSG_JOIN => {
                let sender = decode_node_id(&mut buf)?;
                let sender_addr = decode_socket_addr(&mut buf)?;
                Ok(GossipMessage::Join {
                    sender,
                    sender_addr,
                })
            }
            MSG_WELCOME => {
                let sender = decode_node_id(&mut buf)?;
                let members = decode_slice(&mut buf, "member", decode_member_info)?;
                Ok(GossipMessage::Welcome { sender, members })
            }
            MSG_SLOTS_ANNOUNCE => {
                let sender = decode_node_id(&mut buf)?;
                let incarnation = safe_get_u64_le(&mut buf)?;
                let config_epoch = safe_get_u64_le(&mut buf)?;
                let slots = decode_slot_ranges(&mut buf)?;
                Ok(GossipMessage::SlotsAnnounce {
                    sender,
                    incarnation,
                    config_epoch,
                    slots,
                })
            }
            MSG_ELECTION => {
                let sender = decode_node_id(&mut buf)?;
                let message = decode_election_message(&mut buf)?;
                Ok(GossipMessage::Election { sender, message })
            }
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown message type: {other}"),
            )),
        }
    }

    /// Encodes the message with the current timestamp and a trailing
    /// HMAC-SHA256 tag over both.
    pub fn encode_authenticated(&self, secret: &ClusterSecret) -> Bytes {
        self.encode_authenticated_at(secret, unix_ms())
    }

    fn encode_authenticated_at(&self, secret: &ClusterSecret, now_ms: u64) -> Bytes {
        let mut buf = BytesMut::with_capacity(256);
        buf.put_u64_le(now_ms);
        self.encode_into(&mut buf);
        let tag = secret.sign(&buf);
        buf.extend_from_slice(&tag);
        buf.freeze()
    }

    /// Decodes a message from [`encode_authenticated`](Self::encode_authenticated),
    /// checking its tag and its age first.
    ///
    /// A message sent more than [`MAX_MESSAGE_AGE`] ago, or that far in the
    /// future, is refused so a recorded message cannot be replayed later.
    pub fn decode_authenticated(buf: &[u8], secret: &ClusterSecret) -> io::Result<Self> {
        Self::decode_authenticated_at(buf, secret, unix_ms())
    }

    fn decode_authenticated_at(
        buf: &[u8],
        secret: &ClusterSecret,
        now_ms: u64,
    ) -> io::Result<Self> {
        if buf.len() < 8 + TAG_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "message too short for auth tag",
            ));
        }
        let (payload, tag) = buf.split_at(buf.len() - TAG_LEN);
        if !secret.verify(payload, tag) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "cluster auth failed",
            ));
        }
        let mut payload = payload;
        let sent_ms = safe_get_u64_le(&mut payload)?;
        if sent_ms.abs_diff(now_ms) > MAX_MESSAGE_AGE.as_millis() as u64 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "message sent {} ms from the local time; check that the clocks agree",
                    sent_ms as i128 - now_ms as i128
                ),
            ));
        }
        Self::decode(payload)
    }

    /// Splits `members` across as many Welcome messages as needed to keep each
    /// datagram within `WELCOME_MEMBER_BYTES`, preserving member order.
    pub fn welcomes(sender: NodeId, members: Vec<MemberInfo>) -> Vec<GossipMessage> {
        let mut welcomes = Vec::new();
        let mut chunk = Vec::new();
        let mut chunk_bytes = 0;

        for member in members {
            let entry_len = member.encoded_len();
            let full = chunk_bytes + entry_len > WELCOME_MEMBER_BYTES
                || chunk.len() == MAX_COLLECTION_COUNT;
            if full && !chunk.is_empty() {
                welcomes.push(GossipMessage::Welcome {
                    sender,
                    members: std::mem::take(&mut chunk),
                });
                chunk_bytes = 0;
            }
            chunk_bytes += entry_len;
            chunk.push(member);
        }

        if !chunk.is_empty() || welcomes.is_empty() {
            welcomes.push(GossipMessage::Welcome {
                sender,
                members: chunk,
            });
        }

        welcomes
    }
}

// -- Safe read primitives --

fn safe_get_bytes<const N: usize>(buf: &mut &[u8]) -> io::Result<[u8; N]> {
    if buf.len() < N {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("need {N} bytes"),
        ));
    }
    let mut out = [0u8; N];
    buf.copy_to_slice(&mut out);
    Ok(out)
}

fn safe_get_u8(buf: &mut &[u8]) -> io::Result<u8> {
    safe_get_bytes::<1>(buf).map(|[b]| b)
}

fn safe_get_u16_le(buf: &mut &[u8]) -> io::Result<u16> {
    safe_get_bytes::<2>(buf).map(u16::from_le_bytes)
}

fn safe_get_u64_le(buf: &mut &[u8]) -> io::Result<u64> {
    safe_get_bytes::<8>(buf).map(u64::from_le_bytes)
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

// -- Collection and field codecs --

fn encode_slice<T, F>(buf: &mut BytesMut, items: &[T], encode_one: F)
where
    F: Fn(&mut BytesMut, &T),
{
    let count = items.len().min(MAX_COLLECTION_COUNT);
    buf.put_u16_le(count as u16);
    for item in &items[..count] {
        encode_one(buf, item);
    }
}

fn decode_slice<T, F>(buf: &mut &[u8], kind: &str, decode_one: F) -> io::Result<Vec<T>>
where
    F: Fn(&mut &[u8]) -> io::Result<T>,
{
    let count = safe_get_u16_le(buf)? as usize;
    if count > MAX_COLLECTION_COUNT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{kind} count {count} exceeds limit"),
        ));
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(decode_one(buf)?);
    }
    Ok(items)
}

fn encode_probe(
    buf: &mut BytesMut,
    tag: u8,
    seq: u64,
    sender: NodeId,
    repl_offset: u64,
    updates: &[NodeUpdate],
) {
    buf.put_u8(tag);
    buf.put_u64_le(seq);
    encode_node_id(buf, sender);
    buf.put_u64_le(repl_offset);
    encode_slice(buf, updates, encode_update);
}

fn decode_probe(buf: &mut &[u8]) -> io::Result<(u64, NodeId, u64, Vec<NodeUpdate>)> {
    let seq = safe_get_u64_le(buf)?;
    let sender = decode_node_id(buf)?;
    let repl_offset = safe_get_u64_le(buf)?;
    let updates = decode_slice(buf, "update", decode_update)?;
    Ok((seq, sender, repl_offset, updates))
}

fn encode_slot_ranges(buf: &mut BytesMut, ranges: &[SlotRange]) {
    debug_assert!(ranges.len() <= MAX_SLOT_RANGES);
    let count = ranges.len().min(MAX_SLOT_RANGES);
    buf.put_u16_le(count as u16);
    for range in &ranges[..count] {
        buf.put_u16_le(range.start());
        buf.put_u16_le(range.end());
    }
}

fn decode_slot_ranges(buf: &mut &[u8]) -> io::Result<Vec<SlotRange>> {
    let count = safe_get_u16_le(buf)? as usize;
    if count > MAX_SLOT_RANGES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("slot range count {count} exceeds limit"),
        ));
    }
    (0..count)
        .map(|_| {
            let start = safe_get_u16_le(buf)?;
            let end = safe_get_u16_le(buf)?;
            SlotRange::try_new(start, end)
        })
        .collect()
}

fn encode_node_id(buf: &mut BytesMut, id: NodeId) {
    buf.put_slice(id.0.as_bytes());
}

fn decode_node_id(buf: &mut &[u8]) -> io::Result<NodeId> {
    Ok(NodeId(uuid::Uuid::from_bytes(safe_get_bytes::<16>(buf)?)))
}

fn encode_optional_node_id(buf: &mut BytesMut, id: Option<NodeId>) {
    match id {
        Some(id) => {
            buf.put_u8(1);
            encode_node_id(buf, id);
        }
        None => buf.put_u8(0),
    }
}

fn decode_optional_node_id(buf: &mut &[u8]) -> io::Result<Option<NodeId>> {
    if safe_get_u8(buf)? != 0 {
        Ok(Some(decode_node_id(buf)?))
    } else {
        Ok(None)
    }
}

fn encode_peer_role(buf: &mut BytesMut, role: PeerRole) {
    match role {
        PeerRole::Primary => {
            buf.put_u8(1);
            encode_optional_node_id(buf, None);
        }
        PeerRole::Replica(replicates) => {
            buf.put_u8(0);
            encode_optional_node_id(buf, replicates);
        }
    }
}

fn decode_peer_role(buf: &mut &[u8]) -> io::Result<PeerRole> {
    let is_primary = safe_get_u8(buf)? != 0;
    let replicates = decode_optional_node_id(buf)?;
    if is_primary {
        Ok(PeerRole::Primary)
    } else {
        Ok(PeerRole::Replica(replicates))
    }
}

fn encode_socket_addr(buf: &mut BytesMut, addr: SocketAddr) {
    match addr {
        SocketAddr::V4(v4) => {
            buf.put_u8(ADDR_IPV4);
            buf.put_slice(&v4.ip().octets());
            buf.put_u16_le(v4.port());
        }
        SocketAddr::V6(v6) => {
            buf.put_u8(ADDR_IPV6);
            buf.put_slice(&v6.ip().octets());
            buf.put_u16_le(v6.port());
        }
    }
}

fn decode_socket_addr(buf: &mut &[u8]) -> io::Result<SocketAddr> {
    match safe_get_u8(buf)? {
        ADDR_IPV4 => {
            let octets = safe_get_bytes::<4>(buf)?;
            let port = safe_get_u16_le(buf)?;
            Ok(SocketAddr::from((octets, port)))
        }
        ADDR_IPV6 => {
            let octets = safe_get_bytes::<16>(buf)?;
            let port = safe_get_u16_le(buf)?;
            Ok(SocketAddr::from((octets, port)))
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown address type: {other}"),
        )),
    }
}

fn encode_update(buf: &mut BytesMut, update: &NodeUpdate) {
    match update {
        NodeUpdate::Alive {
            node,
            addr,
            incarnation,
        } => {
            buf.put_u8(UPDATE_ALIVE);
            encode_node_id(buf, *node);
            encode_socket_addr(buf, *addr);
            buf.put_u64_le(*incarnation);
        }
        NodeUpdate::Suspect { node, incarnation } => {
            buf.put_u8(UPDATE_SUSPECT);
            encode_node_id(buf, *node);
            buf.put_u64_le(*incarnation);
        }
        NodeUpdate::Dead { node, incarnation } => {
            buf.put_u8(UPDATE_DEAD);
            encode_node_id(buf, *node);
            buf.put_u64_le(*incarnation);
        }
        NodeUpdate::SlotsChanged {
            node,
            incarnation,
            config_epoch,
            slots,
        } => {
            buf.put_u8(UPDATE_SLOTS_CHANGED);
            encode_node_id(buf, *node);
            buf.put_u64_le(*incarnation);
            buf.put_u64_le(*config_epoch);
            encode_slot_ranges(buf, slots);
        }
        NodeUpdate::RoleChanged {
            node,
            incarnation,
            role,
        } => {
            buf.put_u8(UPDATE_ROLE_CHANGED);
            encode_node_id(buf, *node);
            buf.put_u64_le(*incarnation);
            encode_peer_role(buf, *role);
        }
    }
}

fn decode_update(buf: &mut &[u8]) -> io::Result<NodeUpdate> {
    match safe_get_u8(buf)? {
        UPDATE_ALIVE => {
            let node = decode_node_id(buf)?;
            let addr = decode_socket_addr(buf)?;
            let incarnation = safe_get_u64_le(buf)?;
            Ok(NodeUpdate::Alive {
                node,
                addr,
                incarnation,
            })
        }
        UPDATE_SUSPECT => {
            let node = decode_node_id(buf)?;
            let incarnation = safe_get_u64_le(buf)?;
            Ok(NodeUpdate::Suspect { node, incarnation })
        }
        UPDATE_DEAD => {
            let node = decode_node_id(buf)?;
            let incarnation = safe_get_u64_le(buf)?;
            Ok(NodeUpdate::Dead { node, incarnation })
        }
        UPDATE_SLOTS_CHANGED => {
            let node = decode_node_id(buf)?;
            let incarnation = safe_get_u64_le(buf)?;
            let config_epoch = safe_get_u64_le(buf)?;
            let slots = decode_slot_ranges(buf)?;
            Ok(NodeUpdate::SlotsChanged {
                node,
                incarnation,
                config_epoch,
                slots,
            })
        }
        UPDATE_ROLE_CHANGED => {
            let node = decode_node_id(buf)?;
            let incarnation = safe_get_u64_le(buf)?;
            let role = decode_peer_role(buf)?;
            Ok(NodeUpdate::RoleChanged {
                node,
                incarnation,
                role,
            })
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown update type: {other}"),
        )),
    }
}

fn encode_election_message(buf: &mut BytesMut, message: ElectionMessage) {
    match message {
        ElectionMessage::VoteRequest {
            candidate,
            failed_primary,
            epoch,
            offset,
        } => {
            buf.put_u8(ELECTION_VOTE_REQUEST);
            encode_node_id(buf, candidate);
            encode_node_id(buf, failed_primary);
            buf.put_u64_le(epoch);
            buf.put_u64_le(offset);
        }
        ElectionMessage::VoteGranted {
            voter,
            candidate,
            epoch,
        } => {
            buf.put_u8(ELECTION_VOTE_GRANTED);
            encode_node_id(buf, voter);
            encode_node_id(buf, candidate);
            buf.put_u64_le(epoch);
        }
    }
}

fn decode_election_message(buf: &mut &[u8]) -> io::Result<ElectionMessage> {
    match safe_get_u8(buf)? {
        ELECTION_VOTE_REQUEST => {
            let candidate = decode_node_id(buf)?;
            let failed_primary = decode_node_id(buf)?;
            let epoch = safe_get_u64_le(buf)?;
            let offset = safe_get_u64_le(buf)?;
            Ok(ElectionMessage::VoteRequest {
                candidate,
                failed_primary,
                epoch,
                offset,
            })
        }
        ELECTION_VOTE_GRANTED => {
            let voter = decode_node_id(buf)?;
            let candidate = decode_node_id(buf)?;
            let epoch = safe_get_u64_le(buf)?;
            Ok(ElectionMessage::VoteGranted {
                voter,
                candidate,
                epoch,
            })
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown election message type: {other}"),
        )),
    }
}

fn encode_member_info(buf: &mut BytesMut, member: &MemberInfo) {
    encode_node_id(buf, member.id);
    encode_socket_addr(buf, member.addr);
    buf.put_u64_le(member.incarnation);
    encode_peer_role(buf, member.role);
    buf.put_u64_le(member.config_epoch);
    encode_slot_ranges(buf, &member.slots);
}

fn decode_member_info(buf: &mut &[u8]) -> io::Result<MemberInfo> {
    let id = decode_node_id(buf)?;
    let addr = decode_socket_addr(buf)?;
    let incarnation = safe_get_u64_le(buf)?;
    let role = decode_peer_role(buf)?;
    let config_epoch = safe_get_u64_le(buf)?;
    let slots = decode_slot_ranges(buf)?;
    Ok(MemberInfo {
        id,
        addr,
        incarnation,
        role,
        config_epoch,
        slots,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    fn test_addr() -> SocketAddr {
        SocketAddr::from((Ipv4Addr::new(127, 0, 0, 1), 6379))
    }

    fn test_addr_v6() -> SocketAddr {
        SocketAddr::from((Ipv6Addr::LOCALHOST, 6379))
    }

    fn sample_updates(n1: NodeId, n2: NodeId, primary: NodeId) -> Vec<NodeUpdate> {
        vec![
            NodeUpdate::Alive {
                node: n2,
                addr: test_addr(),
                incarnation: 5,
            },
            NodeUpdate::Alive {
                node: n2,
                addr: test_addr_v6(),
                incarnation: 6,
            },
            NodeUpdate::Suspect {
                node: n1,
                incarnation: 3,
            },
            NodeUpdate::Dead {
                node: n2,
                incarnation: 10,
            },
            NodeUpdate::SlotsChanged {
                node: n1,
                incarnation: 4,
                config_epoch: 2,
                slots: vec![],
            },
            NodeUpdate::SlotsChanged {
                node: n1,
                incarnation: 5,
                config_epoch: 3,
                slots: vec![
                    SlotRange::new(0, 5460),
                    SlotRange::new(5461, 10922),
                    SlotRange::new(10923, 16383),
                ],
            },
            NodeUpdate::RoleChanged {
                node: n2,
                incarnation: 7,
                role: PeerRole::Replica(Some(primary)),
            },
            NodeUpdate::RoleChanged {
                node: n2,
                incarnation: 8,
                role: PeerRole::Replica(None),
            },
            NodeUpdate::RoleChanged {
                node: n2,
                incarnation: 9,
                role: PeerRole::Primary,
            },
        ]
    }

    fn sample_members(n1: NodeId, n2: NodeId, primary: NodeId) -> Vec<MemberInfo> {
        vec![
            MemberInfo {
                id: n1,
                addr: test_addr(),
                incarnation: 1,
                role: PeerRole::Primary,
                config_epoch: 1,
                slots: vec![SlotRange::new(0, 5460)],
            },
            MemberInfo {
                id: n2,
                addr: test_addr_v6(),
                incarnation: 2,
                role: PeerRole::Replica(Some(primary)),
                config_epoch: 1,
                slots: vec![],
            },
            MemberInfo {
                id: n2,
                addr: test_addr(),
                incarnation: 3,
                role: PeerRole::Replica(None),
                config_epoch: 2,
                slots: vec![SlotRange::single(42), SlotRange::new(100, 200)],
            },
        ]
    }

    #[test]
    fn message_variants_roundtrip() {
        let (n1, n2, primary) = (NodeId::new(), NodeId::new(), NodeId::new());
        let messages = [
            GossipMessage::Ping {
                seq: 42,
                sender: n1,
                repl_offset: 77,
                updates: sample_updates(n1, n2, primary),
            },
            GossipMessage::PingReq {
                seq: 99,
                sender: n1,
                target: n2,
                target_addr: test_addr(),
            },
            GossipMessage::Ack {
                seq: 42,
                sender: n2,
                repl_offset: 123,
                updates: vec![NodeUpdate::Dead {
                    node: n1,
                    incarnation: 10,
                }],
            },
            GossipMessage::Join {
                sender: n1,
                sender_addr: test_addr(),
            },
            GossipMessage::Join {
                sender: n1,
                sender_addr: test_addr_v6(),
            },
            GossipMessage::Welcome {
                sender: n1,
                members: sample_members(n1, n2, primary),
            },
            GossipMessage::SlotsAnnounce {
                sender: n1,
                incarnation: 3,
                config_epoch: 9,
                slots: vec![SlotRange::new(0, 100), SlotRange::single(500)],
            },
            GossipMessage::Election {
                sender: n1,
                message: ElectionMessage::VoteRequest {
                    candidate: n1,
                    failed_primary: primary,
                    epoch: 9,
                    offset: 1234,
                },
            },
            GossipMessage::Election {
                sender: primary,
                message: ElectionMessage::VoteGranted {
                    voter: primary,
                    candidate: n1,
                    epoch: 9,
                },
            },
        ];

        for msg in messages {
            let decoded = GossipMessage::decode(&msg.encode()).expect("roundtrip should succeed");
            assert_eq!(msg, decoded);
        }
    }

    #[test]
    fn encoded_len_matches_actual_encoding() {
        let (n1, n2, primary) = (NodeId::new(), NodeId::new(), NodeId::new());
        for update in sample_updates(n1, n2, primary) {
            let mut buf = BytesMut::new();
            encode_update(&mut buf, &update);
            assert_eq!(update.encoded_len(), buf.len(), "mismatch for {update:?}");
        }
        for member in sample_members(n1, n2, primary) {
            let mut buf = BytesMut::new();
            encode_member_info(&mut buf, &member);
            assert_eq!(member.encoded_len(), buf.len(), "mismatch for {member:?}");
        }
    }

    #[test]
    fn slot_lists_longer_than_other_collections_round_trip() {
        // 3000 scattered single slots, past the 1024 limit used for members
        let slots: Vec<SlotRange> = (0..3000u16)
            .map(|i| SlotRange::try_new(i * 2, i * 2).unwrap())
            .collect();
        let msg = GossipMessage::SlotsAnnounce {
            sender: NodeId::new(),
            incarnation: 3,
            config_epoch: 1,
            slots: slots.clone(),
        };
        match GossipMessage::decode(&msg.encode()).unwrap() {
            GossipMessage::SlotsAnnounce { slots: decoded, .. } => assert_eq!(decoded, slots),
            other => panic!("unexpected message {other:?}"),
        }
    }

    #[test]
    fn empty_and_unknown_messages_rejected() {
        assert_eq!(
            GossipMessage::decode(&[]).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            GossipMessage::decode(&[255]).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn election_tags_in_piggybacked_updates_are_rejected() {
        for tag in [ELECTION_VOTE_REQUEST, ELECTION_VOTE_GRANTED] {
            let mut buf = BytesMut::new();
            buf.put_u8(MSG_PING);
            buf.put_u64_le(1); // seq
            encode_node_id(&mut buf, NodeId::new());
            buf.put_u64_le(0); // repl_offset
            buf.put_u16_le(1); // 1 update
            buf.put_u8(tag);
            let err = GossipMessage::decode(&buf).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        }
    }

    fn craft_welcome_with_raw_slot_range(start: u16, end: u16) -> BytesMut {
        let mut buf = BytesMut::new();
        buf.put_u8(MSG_WELCOME);
        encode_node_id(&mut buf, NodeId::new());
        buf.put_u16_le(1); // 1 member
        encode_node_id(&mut buf, NodeId::new());
        encode_socket_addr(&mut buf, test_addr());
        buf.put_u64_le(1); // incarnation
        buf.put_u8(1); // is_primary = true
        buf.put_u8(0); // replicates = None
        buf.put_u64_le(1); // config_epoch
        buf.put_u16_le(1); // 1 slot range
        buf.put_u16_le(start);
        buf.put_u16_le(end);
        buf
    }

    #[test]
    fn invalid_slot_range_in_welcome_rejected() {
        let buf = craft_welcome_with_raw_slot_range(5000, 100);
        let err = GossipMessage::decode(&buf).unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "expected InvalidData for inverted range, got {err:?}"
        );
    }

    #[test]
    fn out_of_range_slot_in_welcome_rejected() {
        let buf = craft_welcome_with_raw_slot_range(0, crate::SLOT_COUNT);
        let err = GossipMessage::decode(&buf).unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "expected InvalidData for out-of-range slot, got {err:?}"
        );
    }

    #[test]
    fn authenticated_roundtrip_and_rejections() {
        let s1 = ClusterSecret::from_password("secret-a");
        let s2 = ClusterSecret::from_password("secret-b");
        let msg = GossipMessage::Ping {
            seq: 42,
            repl_offset: 0,
            sender: NodeId::new(),
            updates: vec![],
        };

        let encoded = msg.encode_authenticated(&s1);
        assert_eq!(
            GossipMessage::decode_authenticated(&encoded, &s1).unwrap(),
            msg
        );
        assert_eq!(
            GossipMessage::decode_authenticated(&encoded, &s2)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            GossipMessage::decode_authenticated(&[0u8; 16], &s1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn old_and_future_messages_are_refused() {
        let secret = ClusterSecret::from_password("test");
        let msg = GossipMessage::Ping {
            seq: 1,
            repl_offset: 0,
            sender: NodeId::new(),
            updates: vec![],
        };
        let sent = 1_000_000_000;
        let encoded = msg.encode_authenticated_at(&secret, sent);
        let max = MAX_MESSAGE_AGE.as_millis() as u64;
        for now in [sent - max, sent, sent + max] {
            assert_eq!(
                GossipMessage::decode_authenticated_at(&encoded, &secret, now).unwrap(),
                msg
            );
        }
        for now in [sent - max - 1, sent + max + 1] {
            let err = GossipMessage::decode_authenticated_at(&encoded, &secret, now).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        }
    }

    #[test]
    fn a_large_welcome_is_split_into_datagrams() {
        let sender = NodeId::new();
        // every other slot, so each member carries thousands of ranges
        let slots: Vec<SlotRange> = (0..2000).map(|i| SlotRange::single(i * 2)).collect();
        let members: Vec<MemberInfo> = (0..20)
            .map(|i| MemberInfo {
                id: NodeId::new(),
                addr: test_addr(),
                incarnation: i,
                role: PeerRole::Primary,
                config_epoch: i,
                slots: slots.clone(),
            })
            .collect();

        let welcomes = GossipMessage::welcomes(sender, members.clone());
        assert!(welcomes.len() > 1);
        let secret = ClusterSecret::from_password("test");
        let mut received = Vec::new();
        for welcome in &welcomes {
            let encoded = welcome.encode_authenticated(&secret);
            assert!(encoded.len() <= 65_507, "{} bytes", encoded.len());
            match GossipMessage::decode_authenticated(&encoded, &secret).unwrap() {
                GossipMessage::Welcome { members, .. } => received.extend(members),
                other => panic!("expected Welcome, got {other:?}"),
            }
        }
        assert_eq!(received, members);
        assert_eq!(GossipMessage::welcomes(sender, Vec::new()).len(), 1);
    }
}
