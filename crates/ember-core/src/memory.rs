//! Memory tracking for the keyspace.
//!
//! Provides byte-level accounting of memory used by entries. Updated
//! on every mutation so the engine can enforce memory limits and
//! report stats without scanning the entire keyspace.
//!
//! # Platform notes
//!
//! Overhead constants are empirical estimates for 64-bit platforms (x86-64,
//! aarch64). On 32-bit systems these would be smaller; the effect is that
//! we'd overestimate memory usage, which triggers eviction earlier than
//! necessary but doesn't cause correctness issues.
//!
//! The constants assume Rust's standard library allocator. Custom allocators
//! (jemalloc, mimalloc) may have different per-allocation overhead.
//!
//! # Safety margin
//!
//! Because overhead constants are estimates and allocator fragmentation is
//! unpredictable, we apply a safety margin when enforcing memory limits.
//! The effective limit is set to [`MEMORY_SAFETY_MARGIN_PERCENT`]% of the
//! configured max, reserving headroom so the process doesn't OOM before
//! eviction has a chance to kick in.

use crate::types::Value;

/// Percentage of the configured `max_memory` that we actually use as the
/// effective write limit. The remaining headroom absorbs allocator overhead,
/// internal fragmentation, and estimation error in our per-entry constants.
///
/// 90% is conservative — it means a server configured with 1 GB will start
/// rejecting writes (or evicting) at ~922 MB of estimated usage, leaving
/// ~100 MB of breathing room for the allocator.
pub const MEMORY_SAFETY_MARGIN_PERCENT: usize = 90;

/// Computes the effective memory limit after applying the safety margin.
///
/// Returns the number of bytes at which writes should be rejected or
/// eviction should begin — always less than the raw configured limit.
#[inline]
pub fn effective_limit(max_bytes: usize) -> usize {
    // use u128 intermediate to avoid overflow on large max_bytes values
    // while preserving precision for small values
    ((max_bytes as u128) * (MEMORY_SAFETY_MARGIN_PERCENT as u128) / 100) as usize
}

/// Estimated per-entry overhead in the `IndexMap` keyspace on 64-bit platforms.
///
/// Covers the inline `CompactString` key (24 bytes), `Entry` struct (`Value`
/// enum + `expires_at_ms` + `last_access_secs`), and `IndexMap` bookkeeping
/// (8-byte stored hash + 8-byte index slot + 1 control byte, plus load-factor
/// headroom). Validated against `std::mem::size_of` by
/// `entry_overhead_not_too_small`.
pub(crate) const ENTRY_OVERHEAD: usize = 120;

/// Tracks memory usage for a single keyspace.
///
/// All updates are explicit — callers must call `add` / `remove` on every
/// mutation. This avoids any hidden scanning cost.
#[derive(Debug)]
pub(crate) struct MemoryTracker {
    used_bytes: usize,
    key_count: usize,
}

impl MemoryTracker {
    /// Creates a tracker with zero usage.
    #[inline]
    pub fn new() -> Self {
        Self {
            used_bytes: 0,
            key_count: 0,
        }
    }

    /// Resets tracking to zero. Used by FLUSHDB.
    #[inline]
    pub fn reset(&mut self) {
        self.used_bytes = 0;
        self.key_count = 0;
    }

    /// Returns the current estimated memory usage in bytes.
    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    /// Returns the number of tracked keys.
    #[inline]
    pub fn key_count(&self) -> usize {
        self.key_count
    }

    /// Records the addition of a new entry.
    #[inline]
    pub fn add(&mut self, key: &str, value: &Value) {
        self.used_bytes = self.used_bytes.saturating_add(entry_size(key, value));
        self.key_count += 1;
    }

    /// Records the removal of an entry.
    #[inline]
    pub fn remove(&mut self, key: &str, value: &Value) {
        let size = entry_size(key, value);
        self.used_bytes = self.used_bytes.saturating_sub(size);
        self.key_count = self.key_count.saturating_sub(1);
    }

    /// Adjusts used bytes for an in-place mutation (e.g. list push/pop)
    /// without changing the key count.
    ///
    /// `old_entry_size` and `new_entry_size` are the full entry sizes
    /// (as returned by `entry_size`) before and after the mutation.
    #[inline]
    pub fn adjust(&mut self, old_entry_size: usize, new_entry_size: usize) {
        self.used_bytes = self
            .used_bytes
            .saturating_sub(old_entry_size)
            .saturating_add(new_entry_size);
    }

    /// Removes an entry with an explicit size, useful when the value has
    /// already been mutated and the original size was captured beforehand.
    #[inline]
    pub fn remove_with_size(&mut self, size: usize) {
        self.used_bytes = self.used_bytes.saturating_sub(size);
        self.key_count = self.key_count.saturating_sub(1);
    }

    /// Adds auxiliary tracked bytes (such as expiry index overhead) without
    /// changing the key count.
    #[inline]
    pub fn add_bytes(&mut self, bytes: usize) {
        self.used_bytes = self.used_bytes.saturating_add(bytes);
    }

    /// Removes auxiliary tracked bytes without changing the key count.
    #[inline]
    pub fn remove_bytes(&mut self, bytes: usize) {
        self.used_bytes = self.used_bytes.saturating_sub(bytes);
    }
}

impl Default for MemoryTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Element count threshold below which values are dropped inline rather
/// than sent to the background drop thread. Strings are always inline
/// (Bytes::drop is O(1)), but collections with more than this many
/// elements get deferred.
pub const LAZY_FREE_THRESHOLD: usize = 64;

/// Returns `true` if dropping this value is expensive enough to justify
/// sending it to the background drop thread.
///
/// Strings are always cheap to drop (reference-counted `Bytes`).
/// Collections are considered large when they exceed [`LAZY_FREE_THRESHOLD`]
/// elements.
pub fn is_large_value(value: &Value) -> bool {
    match value {
        Value::String(_) => false,
        Value::List(d) => d.len() > LAZY_FREE_THRESHOLD,
        Value::SortedSet(ss) => ss.len() > LAZY_FREE_THRESHOLD,
        Value::Hash(m) => m.len() > LAZY_FREE_THRESHOLD,
        Value::Set(s) => s.len() > LAZY_FREE_THRESHOLD,
        // HyperLogLog holds at most two contiguous allocations (O(1) drop).
        Value::HyperLogLog(_) => false,
        // Vector sets contain usearch Index (C++ object) + hashmaps.
        // Large sets should be deferred.
        #[cfg(feature = "vector")]
        Value::Vector(vs) => vs.len() > LAZY_FREE_THRESHOLD,
        // Proto values use Bytes (ref-counted, O(1) drop) + a String.
        // Neither is expensive to drop.
        #[cfg(feature = "protobuf")]
        Value::Proto { .. } => false,
    }
}

/// Estimated per-entry overhead in the `expiring` `IndexSet` on 64-bit platforms.
///
/// Covers the `CompactString` key (24 bytes) plus `IndexSet` hash and bucket
/// bookkeeping (16 bytes).
pub(crate) const EXPIRY_ENTRY_OVERHEAD: usize = 40;

/// Estimates the memory footprint of tracking `key` in the `expiring` set.
#[inline]
pub(crate) fn expiry_entry_size(key: &str) -> usize {
    key.len() + EXPIRY_ENTRY_OVERHEAD
}

/// Estimates the total memory footprint of a single entry.
///
/// key heap allocation + value bytes + fixed per-entry overhead.
#[inline]
pub fn entry_size(key: &str, value: &Value) -> usize {
    key.len() + value_size(value) + ENTRY_OVERHEAD
}

/// Estimated overhead per element in a VecDeque.
///
/// Each slot holds a `Bytes` (pointer + len + capacity = 24 bytes on 64-bit)
/// plus VecDeque's internal bookkeeping per slot.
pub(crate) const VECDEQUE_ELEMENT_OVERHEAD: usize = 32;

/// Base overhead for an empty VecDeque (internal buffer pointer + head/len).
pub(crate) const VECDEQUE_BASE_OVERHEAD: usize = 24;

/// Estimated overhead per entry in the packed hash buffer.
///
/// Each field is framed with a 2-byte name length and 4-byte value length.
/// No per-field heap allocation — everything is contiguous in the buffer.
pub(crate) const PACKED_HASH_ENTRY_OVERHEAD: usize = 6;

/// Estimated overhead per entry in a HashMap (for large hashes).
///
/// Each entry has: key CompactString (24 bytes), value Bytes (24 bytes),
/// plus HashMap bucket overhead (~16 bytes for hash + next pointer).
pub(crate) const HASHMAP_ENTRY_OVERHEAD: usize = 64;

/// Base overhead for an empty HashMap (bucket array pointer + len + capacity).
pub(crate) const HASHMAP_BASE_OVERHEAD: usize = 48;

/// Estimated overhead per member in a HashSet.
///
/// Each member is a String (24 bytes ptr+len+cap) plus bucket overhead.
pub(crate) const HASHSET_MEMBER_OVERHEAD: usize = 40;

/// Base overhead for an empty HashSet (bucket array pointer + len + capacity).
pub(crate) const HASHSET_BASE_OVERHEAD: usize = 48;

/// Returns the byte size of a value's payload.
#[inline]
pub fn value_size(value: &Value) -> usize {
    match value {
        Value::String(data) => data.len(),
        Value::List(list) => list.memory_usage(),
        Value::SortedSet(ss) => ss.memory_usage(),
        Value::Hash(hash) => hash.memory_usage(),
        Value::Set(set) => set.memory_usage(),
        Value::HyperLogLog(hll) => hll.memory_usage(),
        #[cfg(feature = "vector")]
        Value::Vector(vs) => vs.memory_usage(),
        // type_name: String struct = 24 bytes (ptr+len+cap) on 64-bit.
        // data: Bytes struct = ~24 bytes (ptr+len+vtable/arc).
        #[cfg(feature = "protobuf")]
        Value::Proto { type_name, data } => type_name.len() + data.len() + 48,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn string_val(s: &str) -> Value {
        Value::String(Bytes::from(s.to_string()))
    }

    #[test]
    fn new_tracker_is_empty() {
        let t = MemoryTracker::new();
        assert_eq!(t.used_bytes(), 0);
        assert_eq!(t.key_count(), 0);
    }

    #[test]
    fn add_increases_usage() {
        let mut t = MemoryTracker::new();
        let val = string_val("hello");
        t.add("key", &val);
        assert_eq!(t.key_count(), 1);
        assert_eq!(t.used_bytes(), entry_size("key", &val));
    }

    #[test]
    fn remove_decreases_usage() {
        let mut t = MemoryTracker::new();
        let val = string_val("data");
        t.add("k", &val);
        t.remove("k", &val);
        assert_eq!(t.used_bytes(), 0);
        assert_eq!(t.key_count(), 0);
    }

    #[test]
    fn adjust_updates_usage() {
        let mut t = MemoryTracker::new();
        let old = string_val("short");
        let new = string_val("a much longer value here");
        t.add("k", &old);

        let before = t.used_bytes();
        t.adjust(entry_size("k", &old), entry_size("k", &new));

        assert_eq!(t.key_count(), 1);
        assert!(t.used_bytes() > before);
        assert_eq!(t.used_bytes(), entry_size("k", &new));
    }

    #[test]
    fn remove_saturates_at_zero() {
        let mut t = MemoryTracker::new();
        let val = string_val("x");
        // remove without add — should not underflow
        t.remove("k", &val);
        assert_eq!(t.used_bytes(), 0);
        assert_eq!(t.key_count(), 0);
    }

    #[test]
    fn entry_size_accounts_for_key_and_value() {
        let val = string_val("test");
        let size = entry_size("mykey", &val);
        // 5 (key) + 4 (value) + ENTRY_OVERHEAD
        assert_eq!(size, 5 + 4 + ENTRY_OVERHEAD);
    }

    /// Validates that ENTRY_OVERHEAD is at least as large as the actual
    /// struct sizes, so we never underestimate memory usage.
    #[test]
    fn entry_overhead_not_too_small() {
        use crate::keyspace::Entry;
        use compact_str::CompactString;

        let entry_size = std::mem::size_of::<Entry>();
        let key_struct_size = std::mem::size_of::<CompactString>();
        // IndexMap stores each entry's 8-byte hash beside it, plus an index
        // table of 8-byte slots with 1 control byte each
        let hashmap_per_entry = 17;
        let minimum = entry_size + key_struct_size + hashmap_per_entry;

        assert!(
            ENTRY_OVERHEAD >= minimum,
            "ENTRY_OVERHEAD ({ENTRY_OVERHEAD}) is less than measured minimum \
             ({minimum} = Entry({entry_size}) + CompactString({key_struct_size}) + \
             hashmap({hashmap_per_entry}))"
        );
    }

    #[test]
    fn list_value_size() {
        let mut deque = std::collections::VecDeque::new();
        deque.push_back(Bytes::from("hello"));
        deque.push_back(Bytes::from("world"));
        let val = Value::List(deque.into_iter().collect());

        let size = value_size(&val);
        // base overhead + 2 elements (each: data len + element overhead)
        let expected = VECDEQUE_BASE_OVERHEAD
            + (5 + VECDEQUE_ELEMENT_OVERHEAD)
            + (5 + VECDEQUE_ELEMENT_OVERHEAD);
        assert_eq!(size, expected);
    }

    #[test]
    fn empty_list_value_size() {
        let val = Value::List(Default::default());
        assert_eq!(value_size(&val), VECDEQUE_BASE_OVERHEAD);
    }

    #[test]
    fn multiple_entries() {
        let mut t = MemoryTracker::new();
        let v1 = string_val("aaa");
        let v2 = string_val("bbbbb");
        t.add("k1", &v1);
        t.add("k2", &v2);

        assert_eq!(t.key_count(), 2);
        assert_eq!(
            t.used_bytes(),
            entry_size("k1", &v1) + entry_size("k2", &v2),
        );

        t.remove("k1", &v1);
        assert_eq!(t.key_count(), 1);
        assert_eq!(t.used_bytes(), entry_size("k2", &v2));
    }

    #[test]
    fn effective_limit_applies_margin() {
        // 1000 bytes configured → 900 effective at 90%
        assert_eq!(effective_limit(1000), 900);
    }

    #[test]
    fn effective_limit_rounds_down() {
        // 1001 * 90 / 100 = 900 (integer division truncates)
        assert_eq!(effective_limit(1001), 900);
    }

    #[test]
    fn effective_limit_zero() {
        assert_eq!(effective_limit(0), 0);
    }

    #[test]
    fn string_is_never_large() {
        let val = Value::String(Bytes::from(vec![0u8; 10_000]));
        assert!(!is_large_value(&val));
    }

    #[test]
    fn small_list_is_not_large() {
        let mut d = std::collections::VecDeque::new();
        for _ in 0..LAZY_FREE_THRESHOLD {
            d.push_back(Bytes::from("x"));
        }
        assert!(!is_large_value(&Value::List(d.into_iter().collect())));
    }

    #[test]
    fn big_list_is_large() {
        let mut d = std::collections::VecDeque::new();
        for _ in 0..=LAZY_FREE_THRESHOLD {
            d.push_back(Bytes::from("x"));
        }
        assert!(is_large_value(&Value::List(d.into_iter().collect())));
    }

    #[test]
    fn big_hash_is_large() {
        use crate::types::hash::HashValue;
        let mut h = HashValue::default();
        for i in 0..=LAZY_FREE_THRESHOLD {
            h.insert(format!("f{i}").into(), Bytes::from("v"));
        }
        assert!(is_large_value(&Value::Hash(Box::new(h))));
    }

    #[test]
    fn big_set_is_large() {
        let mut s = crate::types::set::SetValue::default();
        for i in 0..=LAZY_FREE_THRESHOLD {
            s.insert(format!("m{i}"));
        }
        assert!(is_large_value(&Value::Set(Box::new(s))));
    }
}
