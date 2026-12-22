//! SWIM two-phase failure detection, indirect PingReq relays, and suspicion timers.

use std::net::SocketAddr;
use std::time::Instant;

use rand::seq::IteratorRandom;
use tracing::{debug, trace, warn};

use crate::message::{GossipMessage, NodeUpdate};
use crate::NodeId;

use super::{GossipEngine, GossipEvent, MemberStatus, MAX_PING_REQS_PER_SEC, PENDING_JOIN_TTL};

/// Maximum concurrent PingReq relays waiting for an Ack. Each lasts one
/// probe timeout; bursts past this cap are dropped.
pub(super) const MAX_RELAYS: usize = 1024;

/// How an outstanding probe expects its `Ack` to arrive.
pub(super) enum ProbeMode {
    /// Direct `Ping` sent to `target_addr`.
    Direct { target_addr: SocketAddr },
    /// Indirect `PingReq` sent to the listed `(relay_id, relay_addr)` peers.
    Indirect { relays: Vec<(NodeId, SocketAddr)> },
}

pub(super) struct PendingProbe {
    pub(super) target: NodeId,
    pub(super) sent_at: Instant,
    pub(super) mode: ProbeMode,
}

/// Which pending table matched an incoming `Ack`.
pub(super) enum AckMatch {
    Probe,
    Relay,
}

/// Tracks an in-flight PingReq relay so the target's Ack can be forwarded back
/// to the original requester.
pub(super) struct RelayEntry {
    pub(super) requester: SocketAddr,
    pub(super) target: NodeId,
    pub(super) target_addr: SocketAddr,
    pub(super) original_seq: u64,
    pub(super) sent_at: Instant,
}

impl GossipEngine {
    pub(super) fn next_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    /// Handles an incoming `PingReq` by forwarding a fresh `Ping` to the target
    /// and recording a relay entry for the matching `Ack`.
    pub(super) fn handle_ping_req(
        &mut self,
        seq: u64,
        sender: NodeId,
        target: NodeId,
        target_addr: SocketAddr,
        from: SocketAddr,
    ) -> Vec<(SocketAddr, GossipMessage)> {
        trace!(
            "received ping-req seq={seq} from {} for {}",
            sender.short(),
            target.short()
        );
        if self
            .members
            .get(&target)
            .is_none_or(|m| m.addr != target_addr)
        {
            debug!(
                "dropping ping-req from {}: unknown target {} or mismatched addr {target_addr}",
                sender.short(),
                target.short()
            );
            return Vec::new();
        }
        if !self.ping_req_window.take(MAX_PING_REQS_PER_SEC) {
            debug!(
                "dropping ping-req from {}: too many ping-reqs this second",
                sender.short()
            );
            return Vec::new();
        }
        if self.relay_pending.len() >= MAX_RELAYS {
            debug!(
                "dropping ping-req from {}: too many relays in flight",
                sender.short()
            );
            return Vec::new();
        }
        self.ensure_member(sender, from);

        let relay_seq = self.next_seq();
        self.relay_pending.insert(
            relay_seq,
            RelayEntry {
                requester: from,
                target,
                target_addr,
                original_seq: seq,
                sent_at: Instant::now(),
            },
        );

        vec![(
            target_addr,
            GossipMessage::Ping {
                seq: relay_seq,
                sender: self.local_id,
                repl_offset: self.local_repl_offset,
                updates: Vec::new(),
            },
        )]
    }

    /// Verifies that an incoming `Ack` matches an outstanding direct probe,
    /// indirect probe relay, or forwarded `PingReq` relay.
    pub(super) fn find_ack_match(
        &self,
        seq: u64,
        sender: NodeId,
        from: SocketAddr,
        now: Instant,
    ) -> Option<AckMatch> {
        if let Some(probe) = self.pending_probes.get(&seq) {
            let matches_probe = match &probe.mode {
                ProbeMode::Direct { target_addr } => {
                    *target_addr == from
                        && (sender == probe.target
                            || self
                                .pending_joins
                                .get(&from)
                                .is_some_and(|at| now.duration_since(*at) <= PENDING_JOIN_TTL))
                }
                ProbeMode::Indirect { relays } => relays
                    .iter()
                    .any(|&(relay_id, relay_addr)| relay_id == sender && relay_addr == from),
            };
            if matches_probe {
                return Some(AckMatch::Probe);
            }
        }
        if self
            .relay_pending
            .get(&seq)
            .is_some_and(|relay| relay.target == sender && relay.target_addr == from)
        {
            return Some(AckMatch::Relay);
        }
        None
    }

    /// Completes the validated pending probe or `PingReq` relay matching `seq`.
    pub(super) fn complete_ack_match(
        &mut self,
        matched: AckMatch,
        seq: u64,
        now: Instant,
    ) -> Vec<(SocketAddr, GossipMessage)> {
        match matched {
            AckMatch::Probe => {
                if let Some(probe) = self.pending_probes.remove(&seq) {
                    self.mark_alive(probe.target, now);
                }
                Vec::new()
            }
            AckMatch::Relay => match self.relay_pending.remove(&seq) {
                Some(relay) => vec![(
                    relay.requester,
                    GossipMessage::Ack {
                        seq: relay.original_seq,
                        sender: self.local_id,
                        repl_offset: self.local_repl_offset,
                        updates: Vec::new(),
                    },
                )],
                None => Vec::new(),
            },
        }
    }

    /// Transitions a suspected or dead member back to `Alive` after it answers
    /// a probe.
    pub(super) fn mark_alive(&mut self, node: NodeId, now: Instant) {
        if let Some(member) = self.members.get_mut(&node) {
            if member.state != MemberStatus::Alive {
                member.state = MemberStatus::Alive;
                member.state_change = now;
                self.emit(GossipEvent::MemberAlive { node });
            }
        }
    }

    /// Transitions an alive member to `Suspect`, queues a `Suspect` update,
    /// and emits [`GossipEvent::MemberSuspected`].
    fn mark_suspect(&mut self, target: NodeId, now: Instant, reason: &str) {
        let Some(member) = self.members.get_mut(&target) else {
            return;
        };
        if member.state != MemberStatus::Alive {
            return;
        }
        debug!("node {} {reason}, marking suspect", target.short());
        member.state = MemberStatus::Suspect;
        member.state_change = now;
        let incarnation = member.incarnation;
        self.queue_update(NodeUpdate::Suspect {
            node: target,
            incarnation,
        });
        self.emit(GossipEvent::MemberSuspected { node: target });
    }

    /// Checks for timed-out probes and advances two-phase failure detection:
    ///
    /// - Phase 1 (direct ping timeout): sends `PingReq` to up to
    ///   `indirect_probes` random alive members, or immediately marks the
    ///   target `Suspect` if no relays exist.
    /// - Phase 2 (indirect probe timeout): marks the target `Suspect`.
    pub(super) fn check_probe_timeouts(
        &mut self,
        now: Instant,
    ) -> Vec<(SocketAddr, GossipMessage)> {
        let timeout = self.config.probe_timeout;
        let mut timed_out_indirect = Vec::new();
        let mut timed_out_direct = Vec::new();

        self.pending_probes.retain(|_, probe| {
            if now.duration_since(probe.sent_at) <= timeout {
                return true;
            }
            match probe.mode {
                ProbeMode::Indirect { .. } => timed_out_indirect.push(probe.target),
                ProbeMode::Direct { .. } => timed_out_direct.push(probe.target),
            }
            false
        });

        for target in timed_out_indirect {
            self.mark_suspect(target, now, "failed indirect probe");
        }

        let mut outgoing = Vec::new();
        let mut rng = rand::rng();

        for target in timed_out_direct {
            let Some(target_addr) = self
                .members
                .get(&target)
                .filter(|m| m.state == MemberStatus::Alive)
                .map(|m| m.addr)
            else {
                continue;
            };

            let relays: Vec<(NodeId, SocketAddr)> = self
                .members
                .values()
                .filter(|m| m.state == MemberStatus::Alive && m.id != target)
                .map(|m| (m.id, m.addr))
                .choose_multiple(&mut rng, self.config.indirect_probes);

            if relays.is_empty() {
                self.mark_suspect(target, now, "timed out with no relays");
                continue;
            }

            debug!(
                "node {} direct ping timed out, sending PingReq to {} relays",
                target.short(),
                relays.len()
            );

            let indirect_seq = self.next_seq();
            for &(_, relay_addr) in &relays {
                outgoing.push((
                    relay_addr,
                    GossipMessage::PingReq {
                        seq: indirect_seq,
                        sender: self.local_id,
                        target,
                        target_addr,
                    },
                ));
            }
            self.pending_probes.insert(
                indirect_seq,
                PendingProbe {
                    target,
                    sent_at: now,
                    mode: ProbeMode::Indirect { relays },
                },
            );
        }

        outgoing
    }

    /// Confirms suspected members as `Dead` once the suspicion timeout elapses.
    pub(super) fn check_suspicion_timeouts(&mut self, now: Instant) {
        let suspicion_timeout = self.failure_timeout();
        let mut to_mark_dead = Vec::new();

        for member in self.members.values() {
            if member.state == MemberStatus::Suspect
                && now.duration_since(member.state_change) > suspicion_timeout
            {
                to_mark_dead.push((member.id, member.incarnation));
            }
        }

        for (id, incarnation) in to_mark_dead {
            if let Some(member) = self.members.get_mut(&id) {
                warn!("node {} confirmed dead after suspicion timeout", id.short());
                member.state = MemberStatus::Dead;
                member.state_change = now;
                self.queue_update(NodeUpdate::Dead {
                    node: id,
                    incarnation,
                });
                self.emit(GossipEvent::MemberFailed { node: id });
            }
        }
    }

    /// Removes PingReq relay entries whose target never responded.
    pub(super) fn cleanup_stale_relays(&mut self, now: Instant) {
        let timeout = self.config.probe_timeout;
        self.relay_pending
            .retain(|_, entry| now.duration_since(entry.sent_at) <= timeout);
    }

    /// Picks a random member (including dead members, so partition heals allow
    /// refutation) and builds a direct `Ping` probe.
    pub(super) fn probe_random_member(
        &mut self,
        now: Instant,
    ) -> Option<(SocketAddr, GossipMessage)> {
        let (target_id, target_addr) = self
            .members
            .values()
            .map(|m| (m.id, m.addr))
            .choose(&mut rand::rng())?;

        let seq = self.next_seq();
        let updates = self.updates_for(target_id);
        let msg = GossipMessage::Ping {
            seq,
            sender: self.local_id,
            repl_offset: self.local_repl_offset,
            updates,
        };

        self.pending_probes.insert(
            seq,
            PendingProbe {
                target: target_id,
                sent_at: now,
                mode: ProbeMode::Direct { target_addr },
            },
        );

        Some((target_addr, msg))
    }
}
