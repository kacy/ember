//! Epidemic piggybacking queue for SWIM gossip state updates.

use std::cmp::Reverse;

use crate::message::{slots_changed_encoded_len, NodeUpdate};
use crate::NodeId;

use super::{GossipEngine, MemberStatus};

/// Each queued update is piggybacked on this many messages per doubling of
/// the cluster size, as in SWIM, so it survives lost packets and reaches
/// every member with high probability.
const RETRANSMIT_MULT: u32 = 3;

/// Maximum queued updates waiting to be piggybacked. When exceeded, the
/// update that has already been sent the most times is dropped first.
const MAX_PENDING_UPDATES: usize = 256;

/// Maximum encoded bytes of updates piggybacked on one Ping or Ack.
/// A UDP datagram holds at most 65,507 bytes, and a heavily fragmented slot
/// claim takes up to 32 KiB.
pub(super) const MAX_PIGGYBACK_BYTES: usize = 40 * 1024;

struct PendingUpdate {
    update: NodeUpdate,
    sends_left: u32,
}

/// Identifies what a queued update describes so a newer update supersedes any
/// older queued update with the same subject.
#[derive(PartialEq, Eq)]
enum Subject {
    Membership(NodeId),
    Slots(NodeId),
    Role(NodeId),
}

fn subject(update: &NodeUpdate) -> Subject {
    match update {
        NodeUpdate::Alive { node, .. }
        | NodeUpdate::Suspect { node, .. }
        | NodeUpdate::Dead { node, .. } => Subject::Membership(*node),
        NodeUpdate::SlotsChanged { node, .. } => Subject::Slots(*node),
        NodeUpdate::RoleChanged { node, .. } => Subject::Role(*node),
    }
}

/// Bounded epidemic dissemination queue for outgoing gossip updates.
#[derive(Default)]
pub(super) struct DisseminationQueue {
    pending: Vec<PendingUpdate>,
}

impl DisseminationQueue {
    /// Queues `update` for piggybacking, superseding any queued update with the
    /// same subject.
    pub(super) fn queue(&mut self, update: NodeUpdate, cluster_size: usize) {
        let about = subject(&update);
        self.pending.retain(|p| subject(&p.update) != about);

        let sends_left = retransmit_limit(cluster_size);
        self.pending.push(PendingUpdate { update, sends_left });

        if self.pending.len() > MAX_PENDING_UPDATES {
            if let Some((idx, _)) = self
                .pending
                .iter()
                .enumerate()
                .min_by_key(|(_, p)| p.sends_left)
            {
                self.pending.swap_remove(idx);
            }
        }
    }

    /// Picks up to `max_piggyback` updates fitting within `budget` encoded
    /// bytes, prioritizing updates sent the fewest times so far.
    pub(super) fn collect_within(
        &mut self,
        mut budget: usize,
        max_piggyback: usize,
    ) -> Vec<NodeUpdate> {
        if self.pending.is_empty() || max_piggyback == 0 || budget == 0 {
            return Vec::new();
        }

        // Only sort when selection order matters (more updates than slots or
        // more bytes than budget). Unstable sort avoids scratch allocation.
        if self.pending.len() > 1 {
            let needs_sort = self.pending.len() > max_piggyback
                || self
                    .pending
                    .iter()
                    .map(|p| p.update.encoded_len())
                    .sum::<usize>()
                    > budget;
            if needs_sort {
                self.pending.sort_unstable_by_key(|p| Reverse(p.sends_left));
            }
        }

        let mut picked = Vec::with_capacity(self.pending.len().min(max_piggyback));
        for pending in &mut self.pending {
            if picked.len() == max_piggyback {
                break;
            }
            let len = pending.update.encoded_len();
            if len > budget {
                continue;
            }
            budget -= len;
            pending.sends_left -= 1;
            picked.push(pending.update.clone());
        }

        self.pending.retain(|p| p.sends_left > 0);
        picked
    }
}

/// Returns how many messages a new update rides on: `RETRANSMIT_MULT` times
/// the bit width of the cluster size.
fn retransmit_limit(cluster_size: usize) -> u32 {
    let size = (cluster_size as u32).max(1);
    RETRANSMIT_MULT * (u32::BITS - size.leading_zeros())
}

impl GossipEngine {
    pub(super) fn queue_update(&mut self, update: NodeUpdate) {
        self.dissemination.queue(update, self.members.len() + 1);
    }

    /// Returns whether `update` is already identical to this node's local slot claim.
    fn matches_local_slots(&self, update: &NodeUpdate) -> bool {
        matches!(
            update,
            NodeUpdate::SlotsChanged {
                node,
                incarnation,
                config_epoch,
                slots,
            } if *node == self.local_id
                && *incarnation == self.incarnation
                && *config_epoch == self.local_config_epoch
                && *slots == self.local_slots
        )
    }

    /// Collects updates for an outgoing message to `node`: queued updates,
    /// the local slot claim (if non-empty), the local role (so peers converge
    /// even if an earlier `RoleChanged` burst was lost), and a `Dead` reminder
    /// when this node currently believes `node` is dead so it can refute after
    /// healing.
    pub(super) fn updates_for(&mut self, node: NodeId) -> Vec<NodeUpdate> {
        let include_local_slots = self.local_role.is_primary() || !self.local_slots.is_empty();
        let local_slots_len = if include_local_slots {
            slots_changed_encoded_len(&self.local_slots)
        } else {
            0
        };
        let local_role_update = NodeUpdate::RoleChanged {
            node: self.local_id,
            incarnation: self.incarnation,
            role: self.local_role,
        };
        let dead_reminder = self
            .members
            .get(&node)
            .filter(|m| m.state == MemberStatus::Dead)
            .map(|m| NodeUpdate::Dead {
                node,
                incarnation: m.incarnation,
            });
        let reserved = local_slots_len
            + local_role_update.encoded_len()
            + dead_reminder.as_ref().map_or(0, NodeUpdate::encoded_len);
        let budget = MAX_PIGGYBACK_BYTES.saturating_sub(reserved);
        let mut updates = self
            .dissemination
            .collect_within(budget, self.config.max_piggyback);

        if include_local_slots && !updates.iter().any(|u| self.matches_local_slots(u)) {
            updates.push(NodeUpdate::SlotsChanged {
                node: self.local_id,
                incarnation: self.incarnation,
                config_epoch: self.local_config_epoch,
                slots: self.local_slots.clone(),
            });
        }

        if !updates.contains(&local_role_update) {
            updates.push(local_role_update);
        }

        if let Some(dead) = dead_reminder {
            if !updates.contains(&dead) {
                updates.push(dead);
            }
        }

        updates
    }

    #[cfg(test)]
    pub(super) fn collect_updates(&mut self) -> Vec<NodeUpdate> {
        self.dissemination
            .collect_within(MAX_PIGGYBACK_BYTES, self.config.max_piggyback)
    }
}
