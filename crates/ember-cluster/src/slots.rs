//! Hash slot management for Redis Cluster-compatible key distribution.
//!
//! Implements 16,384-slot mapping following the Redis Cluster specification.
//!
//! The slot-hashing primitives (`key_slot`, `SLOT_COUNT`) live in
//! `ember_protocol::slots` so the core engine can use them without
//! depending on this crate; they are re-exported here for convenience.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::ops::RangeInclusive;

pub use ember_protocol::slots::{key_slot, SLOT_COUNT};

use crate::NodeId;

/// A contiguous, non-empty, inclusive range of hash slots (`start..=end`).
///
/// # Invariants
///
/// Every `SlotRange` satisfies `start <= end < SLOT_COUNT`, enforced by
/// [`SlotRange::new`] (via `assert!`) and [`SlotRange::try_new`] (returning an
/// error).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotRange {
    start: u16,
    end: u16,
}

impl SlotRange {
    /// Creates a new inclusive slot range.
    ///
    /// # Panics
    ///
    /// Panics if `start > end` or if `end >= SLOT_COUNT`.
    pub fn new(start: u16, end: u16) -> Self {
        assert!(start <= end, "SlotRange requires start <= end");
        assert!(end < SLOT_COUNT, "slot must be < {SLOT_COUNT}");
        Self { start, end }
    }

    /// Creates a new slot range with runtime validation.
    ///
    /// Returns an error if `start > end` or `end >= SLOT_COUNT`.
    /// Use this for untrusted input (e.g. network-decoded data).
    pub fn try_new(start: u16, end: u16) -> io::Result<Self> {
        if start > end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("SlotRange requires start <= end, got {start}..{end}"),
            ));
        }
        if end >= SLOT_COUNT {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("slot {end} out of range (max {})", SLOT_COUNT - 1),
            ));
        }
        Ok(Self { start, end })
    }

    /// Creates a range containing a single slot.
    pub fn single(slot: u16) -> Self {
        Self::new(slot, slot)
    }

    /// Returns the first slot in this range (inclusive).
    pub fn start(&self) -> u16 {
        self.start
    }

    /// Returns the last slot in this range (inclusive).
    pub fn end(&self) -> u16 {
        self.end
    }

    /// Returns the number of slots in this range (always at least 1).
    pub fn len(&self) -> u16 {
        self.end - self.start + 1
    }

    /// Returns `false`; valid slot ranges always contain at least one slot.
    pub fn is_empty(&self) -> bool {
        false
    }

    /// Returns `true` if this range contains `slot`.
    pub fn contains(&self, slot: u16) -> bool {
        (self.start..=self.end).contains(&slot)
    }

    /// Returns an iterator over all slots in this range.
    pub fn iter(&self) -> RangeInclusive<u16> {
        self.start..=self.end
    }
}

impl fmt::Display for SlotRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.start == self.end {
            write!(f, "{}", self.start)
        } else {
            write!(f, "{}-{}", self.start, self.end)
        }
    }
}

/// Maps each of the 16,384 slots to an owning node ID.
///
/// An unassigned slot (`None`) indicates an incomplete cluster configuration.
#[derive(Debug, Clone)]
pub struct SlotMap {
    /// Heap-allocated directly via `Vec::into_boxed_slice` to avoid placing
    /// `SLOT_COUNT * size_of::<Option<NodeId>>()` (~272 KiB) on the stack.
    slots: Box<[Option<NodeId>]>,
}

impl Default for SlotMap {
    fn default() -> Self {
        Self::new()
    }
}

impl SlotMap {
    /// Creates an empty slot map with no assignments.
    pub fn new() -> Self {
        Self {
            slots: vec![None; SLOT_COUNT as usize].into_boxed_slice(),
        }
    }

    /// Creates a slot map with all slots assigned to `node`.
    pub fn single_node(node: NodeId) -> Self {
        Self {
            slots: vec![Some(node); SLOT_COUNT as usize].into_boxed_slice(),
        }
    }

    /// Returns the node that owns `slot`, if assigned.
    pub fn owner(&self, slot: u16) -> Option<NodeId> {
        self.slots.get(slot as usize).copied().flatten()
    }

    /// Assigns `slot` to `node`.
    pub fn assign(&mut self, slot: u16, node: NodeId) {
        if let Some(entry) = self.slots.get_mut(slot as usize) {
            *entry = Some(node);
        }
    }

    /// Assigns every slot in `range` to `node`.
    pub fn assign_range(&mut self, range: SlotRange, node: NodeId) {
        let start = range.start() as usize;
        let end = range.end() as usize;
        self.slots[start..=end].fill(Some(node));
    }

    /// Clears the assignment for `slot`.
    pub fn unassign(&mut self, slot: u16) {
        if let Some(entry) = self.slots.get_mut(slot as usize) {
            *entry = None;
        }
    }

    /// Clears all slot assignments owned by `node`.
    pub fn unassign_node(&mut self, node: NodeId) {
        for entry in &mut self.slots {
            if *entry == Some(node) {
                *entry = None;
            }
        }
    }

    /// Returns `true` if all slots are assigned to some node.
    pub fn is_complete(&self) -> bool {
        self.slots.iter().all(Option::is_some)
    }

    /// Returns the number of unassigned slots.
    pub fn unassigned_count(&self) -> usize {
        self.slots.iter().filter(|s| s.is_none()).count()
    }

    /// Returns all slots owned by `node` merged into contiguous ranges.
    pub fn slots_for_node(&self, node: NodeId) -> Vec<SlotRange> {
        let mut ranges = Vec::new();
        let mut range_start: Option<u16> = None;

        for (slot_idx, owner) in self.slots.iter().enumerate() {
            let slot = slot_idx as u16;
            if *owner == Some(node) {
                range_start.get_or_insert(slot);
            } else if let Some(start) = range_start.take() {
                ranges.push(SlotRange::new(start, slot - 1));
            }
        }

        if let Some(start) = range_start {
            ranges.push(SlotRange::new(start, SLOT_COUNT - 1));
        }

        ranges
    }

    /// Groups all assigned slots by owner in a single O(SLOT_COUNT) pass.
    pub fn slots_by_node(&self) -> HashMap<NodeId, Vec<SlotRange>> {
        let mut by_node: HashMap<NodeId, Vec<SlotRange>> = HashMap::new();
        let mut current: Option<(NodeId, u16)> = None;

        for (slot_idx, &owner) in self.slots.iter().enumerate() {
            let slot = slot_idx as u16;
            match (current, owner) {
                (Some((cur, _)), Some(node)) if cur == node => {}
                (Some((cur, start)), next) => {
                    by_node
                        .entry(cur)
                        .or_default()
                        .push(SlotRange::new(start, slot - 1));
                    current = next.map(|node| (node, slot));
                }
                (None, Some(node)) => {
                    current = Some((node, slot));
                }
                (None, None) => {}
            }
        }

        if let Some((cur, start)) = current {
            by_node
                .entry(cur)
                .or_default()
                .push(SlotRange::new(start, SLOT_COUNT - 1));
        }

        by_node
    }

    /// Exposes the underlying slot array for single-pass scans within the crate.
    pub(crate) fn as_slice(&self) -> &[Option<NodeId>] {
        &self.slots
    }

    /// Reassigns all slots owned by `from` to `to`.
    pub(crate) fn transfer_owner(&mut self, from: NodeId, to: NodeId) {
        for entry in &mut self.slots {
            if *entry == Some(from) {
                *entry = Some(to);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_range_basics() {
        let range = SlotRange::new(0, 5460);
        assert_eq!(range.start(), 0);
        assert_eq!(range.end(), 5460);
        assert_eq!(range.len(), 5461);
        assert!(!range.is_empty());
        assert!(range.contains(0));
        assert!(range.contains(5460));
        assert!(!range.contains(5461));

        let single = SlotRange::single(100);
        assert_eq!(single.start(), 100);
        assert_eq!(single.end(), 100);
        assert_eq!(single.len(), 1);
        assert!(single.contains(100));
        assert!(!single.contains(99));
        assert!(!single.contains(101));
    }

    #[test]
    fn slot_range_display() {
        assert_eq!(SlotRange::new(0, 5460).to_string(), "0-5460");
        assert_eq!(SlotRange::single(100).to_string(), "100");
    }

    #[test]
    fn slot_range_try_new_validates() {
        assert!(SlotRange::try_new(0, 5460).is_ok());
        assert!(SlotRange::try_new(100, 100).is_ok());
        assert!(SlotRange::try_new(5000, 100).is_err());
        assert!(SlotRange::try_new(0, SLOT_COUNT).is_err());
        assert!(SlotRange::try_new(0, u16::MAX).is_err());
    }

    #[test]
    fn slot_map_single_node() {
        let node = NodeId::new();
        let map = SlotMap::single_node(node);

        assert!(map.is_complete());
        assert_eq!(map.unassigned_count(), 0);
        assert_eq!(map.owner(0), Some(node));
        assert_eq!(map.owner(SLOT_COUNT - 1), Some(node));
        assert_eq!(
            map.slots_for_node(node),
            [SlotRange::new(0, SLOT_COUNT - 1)]
        );
    }

    #[test]
    fn slot_map_multi_node_and_slots_by_node() {
        let node1 = NodeId::new();
        let node2 = NodeId::new();
        let node3 = NodeId::new();

        let mut map = SlotMap::new();
        assert!(!map.is_complete());
        assert_eq!(map.unassigned_count(), SLOT_COUNT as usize);

        map.assign_range(SlotRange::new(0, 5460), node1);
        map.assign_range(SlotRange::new(5461, 10922), node2);
        map.assign_range(SlotRange::new(10923, 16383), node3);

        assert!(map.is_complete());
        assert_eq!(map.owner(0), Some(node1));
        assert_eq!(map.owner(5460), Some(node1));
        assert_eq!(map.owner(5461), Some(node2));
        assert_eq!(map.owner(10922), Some(node2));
        assert_eq!(map.owner(10923), Some(node3));
        assert_eq!(map.owner(16383), Some(node3));

        let by_node = map.slots_by_node();
        assert_eq!(by_node[&node1], [SlotRange::new(0, 5460)]);
        assert_eq!(by_node[&node2], [SlotRange::new(5461, 10922)]);
        assert_eq!(by_node[&node3], [SlotRange::new(10923, 16383)]);
    }

    #[test]
    fn slot_map_unassign_and_unassign_node() {
        let node1 = NodeId::new();
        let node2 = NodeId::new();
        let mut map = SlotMap::new();
        map.assign_range(SlotRange::new(0, 99), node1);
        map.assign_range(SlotRange::new(100, 199), node2);

        map.unassign(50);
        assert_eq!(map.owner(50), None);
        assert_eq!(
            map.slots_for_node(node1),
            [SlotRange::new(0, 49), SlotRange::new(51, 99)]
        );

        map.unassign_node(node1);
        assert!(map.slots_for_node(node1).is_empty());
        assert_eq!(map.slots_for_node(node2), [SlotRange::new(100, 199)]);
    }

    #[test]
    fn slots_for_node_and_slots_by_node_non_contiguous() {
        let a = NodeId::new();
        let b = NodeId::new();
        let mut map = SlotMap::new();

        map.assign_range(SlotRange::new(0, 10), a);
        map.assign_range(SlotRange::new(50, 60), b);
        map.assign_range(SlotRange::new(100, 110), a);
        map.assign_range(SlotRange::single(SLOT_COUNT - 1), a);

        let expected_a = vec![
            SlotRange::new(0, 10),
            SlotRange::new(100, 110),
            SlotRange::single(SLOT_COUNT - 1),
        ];
        assert_eq!(map.slots_for_node(a), expected_a);

        let by_node = map.slots_by_node();
        assert_eq!(by_node[&a], expected_a);
        assert_eq!(by_node[&b], [SlotRange::new(50, 60)]);
    }
}
