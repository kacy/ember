//! The set type.
//!
//! Members live in an `IndexSet`, so a random member is one index away
//! (SPOP, SRANDMEMBER) and SSCAN can resume from a position. The set keeps
//! a running count of member bytes, so its memory estimate is O(1).

use indexmap::set::Iter as IndexSetIter;
use indexmap::IndexSet;

use crate::memory::{HASHSET_BASE_OVERHEAD, HASHSET_MEMBER_OVERHEAD};

type Members = IndexSet<String, ahash::RandomState>;

/// A set of unique string members with O(1) memory accounting.
#[derive(Debug, Clone, Default)]
pub struct SetValue {
    members: Members,
    /// Total length of all members.
    data_bytes: usize,
}

impl SetValue {
    #[inline]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    #[inline]
    pub fn contains(&self, member: &str) -> bool {
        self.members.contains(member)
    }

    #[inline]
    pub fn get_index(&self, index: usize) -> Option<&String> {
        self.members.get_index(index)
    }

    #[inline]
    pub fn iter(&self) -> IndexSetIter<'_, String> {
        self.members.iter()
    }

    /// Adds `member`. Returns `true` if it was not already present.
    pub fn insert(&mut self, member: String) -> bool {
        let len = member.len();
        let added = self.members.insert(member);
        if added {
            self.data_bytes += len;
        }
        added
    }

    /// Removes `member`. Returns `true` if it was present. The last member
    /// takes the removed member's position.
    pub fn remove(&mut self, member: &str) -> bool {
        let removed = self.members.swap_remove(member);
        if removed {
            self.data_bytes -= member.len();
            self.shrink_if_sparse();
        }
        removed
    }

    /// Removes and returns the member at `index`. The last member takes
    /// its position.
    pub fn swap_remove_index(&mut self, index: usize) -> Option<String> {
        let member = self.members.swap_remove_index(index)?;
        self.data_bytes -= member.len();
        self.shrink_if_sparse();
        Some(member)
    }

    #[inline]
    fn shrink_if_sparse(&mut self) {
        let cap = self.members.capacity();
        let len = self.members.len();
        if cap > 64 && len * 4 < cap {
            self.members.shrink_to(len.max(16));
        }
    }

    /// Estimated memory used by the set, excluding the keyspace entry.
    #[inline]
    pub fn memory_usage(&self) -> usize {
        HASHSET_BASE_OVERHEAD + self.members.len() * HASHSET_MEMBER_OVERHEAD + self.data_bytes
    }
}

impl PartialEq for SetValue {
    /// Sets are equal when they hold the same members, in any order.
    fn eq(&self, other: &Self) -> bool {
        self.members.len() == other.members.len()
            && self.members.iter().all(|m| other.members.contains(m))
    }
}

impl FromIterator<String> for SetValue {
    fn from_iter<I: IntoIterator<Item = String>>(iter: I) -> Self {
        let mut set = SetValue::default();
        for member in iter {
            set.insert(member);
        }
        set
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_count_follows_inserts_and_removes() {
        let mut set = SetValue::default();
        let empty = set.memory_usage();
        assert!(set.insert("abc".into()));
        assert!(!set.insert("abc".into()));
        assert!(set.insert("de".into()));
        assert_eq!(set.memory_usage(), empty + 2 * HASHSET_MEMBER_OVERHEAD + 5);
        assert!(set.remove("abc"));
        assert!(!set.remove("abc"));
        assert_eq!(set.swap_remove_index(0).as_deref(), Some("de"));
        assert_eq!(set.memory_usage(), empty);
    }

    #[test]
    fn equality_ignores_order() {
        let a: SetValue = ["x", "y"].map(String::from).into_iter().collect();
        let b: SetValue = ["y", "x"].map(String::from).into_iter().collect();
        let c: SetValue = ["x"].map(String::from).into_iter().collect();
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn shrinks_backing_set_when_sparse() {
        let mut set = SetValue::default();
        for i in 0..500 {
            set.insert(format!("m{i}"));
        }
        let peak_cap = set.members.capacity();
        assert!(peak_cap >= 500);
        for i in 0..490 {
            assert!(set.remove(&format!("m{i}")));
        }
        assert!(
            set.members.capacity() < peak_cap / 2,
            "set should shrink: peak={peak_cap}, now={}",
            set.members.capacity()
        );
    }
}
