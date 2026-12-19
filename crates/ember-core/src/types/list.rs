//! The list type.
//!
//! A `VecDeque` of elements that keeps a running count of element bytes,
//! so its memory estimate is O(1).

use std::collections::{vec_deque, VecDeque};

use bytes::Bytes;

use crate::memory::{VECDEQUE_BASE_OVERHEAD, VECDEQUE_ELEMENT_OVERHEAD};

/// End of a list to push onto or pop from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListSide {
    /// Head of the list (`LPUSH`, `LPOP`).
    Left,
    /// Tail of the list (`RPUSH`, `RPOP`).
    Right,
}

/// Placement relative to a pivot element in `LINSERT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertPosition {
    /// Insert immediately before the pivot.
    Before,
    /// Insert immediately after the pivot.
    After,
}

/// A list of binary-safe elements with O(1) memory accounting.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ListValue {
    items: VecDeque<Bytes>,
    /// Total length of all elements.
    data_bytes: usize,
}

impl ListValue {
    #[inline]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    #[inline]
    pub fn get(&self, index: usize) -> Option<&Bytes> {
        self.items.get(index)
    }

    #[inline]
    pub fn iter(&self) -> vec_deque::Iter<'_, Bytes> {
        self.items.iter()
    }

    /// Returns a borrowed view of the underlying deque (for snapshot serialization).
    #[inline]
    pub(crate) fn as_deque(&self) -> &VecDeque<Bytes> {
        &self.items
    }

    pub fn push(&mut self, side: ListSide, value: Bytes) {
        match side {
            ListSide::Left => self.push_front(value),
            ListSide::Right => self.push_back(value),
        }
    }

    pub fn pop(&mut self, side: ListSide) -> Option<Bytes> {
        match side {
            ListSide::Left => self.pop_front(),
            ListSide::Right => self.pop_back(),
        }
    }

    pub fn push_front(&mut self, value: Bytes) {
        self.data_bytes += value.len();
        self.items.push_front(value);
    }

    pub fn push_back(&mut self, value: Bytes) {
        self.data_bytes += value.len();
        self.items.push_back(value);
    }

    pub fn pop_front(&mut self) -> Option<Bytes> {
        let value = self.items.pop_front()?;
        self.data_bytes -= value.len();
        self.shrink_if_sparse();
        Some(value)
    }

    pub fn pop_back(&mut self) -> Option<Bytes> {
        let value = self.items.pop_back()?;
        self.data_bytes -= value.len();
        self.shrink_if_sparse();
        Some(value)
    }

    /// Inserts `value` at `index`, shifting later elements back.
    pub fn insert(&mut self, index: usize, value: Bytes) {
        self.data_bytes += value.len();
        self.items.insert(index, value);
    }

    /// Removes and returns the element at `index`.
    pub fn remove(&mut self, index: usize) -> Option<Bytes> {
        let value = self.items.remove(index)?;
        self.data_bytes -= value.len();
        self.shrink_if_sparse();
        Some(value)
    }

    /// Removes elements equal to `value` in O(N) time with no auxiliary allocation.
    ///
    /// - `count > 0`: remove the first `count` matches from the head.
    /// - `count < 0`: remove the last `|count|` matches from the tail.
    /// - `count == 0`: remove all matches.
    pub fn remove_matching(&mut self, count: i64, value: &[u8]) -> usize {
        let mut removed = 0usize;
        let mut removed_bytes = 0usize;

        if count == 0 {
            self.items.retain(|e| {
                if e.as_ref() == value {
                    removed += 1;
                    removed_bytes += e.len();
                    false
                } else {
                    true
                }
            });
        } else if count > 0 {
            let mut remaining = count as usize;
            self.items.retain(|e| {
                if remaining > 0 && e.as_ref() == value {
                    remaining -= 1;
                    removed += 1;
                    removed_bytes += e.len();
                    false
                } else {
                    true
                }
            });
        } else {
            let limit = count.unsigned_abs() as usize;
            let total_matches = self.items.iter().filter(|e| e.as_ref() == value).count();
            if total_matches == 0 {
                return 0;
            }
            let mut skip = total_matches.saturating_sub(limit);
            self.items.retain(|e| {
                if e.as_ref() == value {
                    if skip > 0 {
                        skip -= 1;
                        true
                    } else {
                        removed += 1;
                        removed_bytes += e.len();
                        false
                    }
                } else {
                    true
                }
            });
        }

        self.data_bytes -= removed_bytes;
        if removed > 0 {
            self.shrink_if_sparse();
        }
        removed
    }

    /// Replaces the element at `index`. Returns `false` if `index` is out
    /// of range.
    pub fn set(&mut self, index: usize, value: Bytes) -> bool {
        let Some(slot) = self.items.get_mut(index) else {
            return false;
        };
        self.data_bytes = self.data_bytes - slot.len() + value.len();
        *slot = value;
        true
    }

    /// Keeps only the elements from `start` to `end`, inclusive. An empty
    /// or out-of-range span empties the list.
    pub fn keep_range(&mut self, start: usize, end: usize) {
        if start > end || start >= self.items.len() {
            self.items.clear();
            self.data_bytes = 0;
            self.shrink_if_sparse();
            return;
        }
        let dropped_tail = self
            .items
            .drain(end.saturating_add(1).min(self.items.len())..);
        let tail_bytes: usize = dropped_tail.map(|v| v.len()).sum();
        let head_bytes: usize = self.items.drain(..start).map(|v| v.len()).sum();
        self.data_bytes -= tail_bytes + head_bytes;
        self.shrink_if_sparse();
    }

    #[inline]
    fn shrink_if_sparse(&mut self) {
        let cap = self.items.capacity();
        let len = self.items.len();
        if cap > 64 && len * 4 < cap {
            self.items.shrink_to(len.max(16));
        }
    }

    /// Estimated memory used by the list, excluding the keyspace entry.
    #[inline]
    pub fn memory_usage(&self) -> usize {
        VECDEQUE_BASE_OVERHEAD + self.items.len() * VECDEQUE_ELEMENT_OVERHEAD + self.data_bytes
    }
}

impl FromIterator<Bytes> for ListValue {
    fn from_iter<I: IntoIterator<Item = Bytes>>(iter: I) -> Self {
        let items: VecDeque<Bytes> = iter.into_iter().collect();
        let data_bytes = items.iter().map(Bytes::len).sum();
        Self { items, data_bytes }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(items: &[&'static str]) -> ListValue {
        items
            .iter()
            .map(|s| Bytes::from_static(s.as_bytes()))
            .collect()
    }

    fn data_bytes(list: &ListValue) -> usize {
        list.iter().map(Bytes::len).sum()
    }

    #[test]
    fn byte_count_follows_every_write() {
        let mut l = list(&["a", "bb", "ccc"]);
        l.push_front(Bytes::from_static(b"dddd"));
        l.push_back(Bytes::from_static(b"e"));
        l.insert(2, Bytes::from_static(b"ff"));
        assert!(l.set(0, Bytes::from_static(b"g")));
        assert!(!l.set(99, Bytes::from_static(b"g")));
        assert_eq!(l.remove(1).as_deref(), Some(&b"a"[..]));
        l.pop_front();
        l.pop_back();
        assert_eq!(l.data_bytes, data_bytes(&l));
        assert_eq!(
            l.memory_usage(),
            VECDEQUE_BASE_OVERHEAD + l.len() * VECDEQUE_ELEMENT_OVERHEAD + data_bytes(&l)
        );
    }

    #[test]
    fn keep_range_trims_both_ends() {
        let mut l = list(&["a", "bb", "ccc", "dddd"]);
        l.keep_range(1, 2);
        assert_eq!(l, list(&["bb", "ccc"]));
        assert_eq!(l.data_bytes, 5);
        l.keep_range(0, 10);
        assert_eq!(l, list(&["bb", "ccc"]));
        l.keep_range(1, 0);
        assert!(l.is_empty());
        assert_eq!(l.data_bytes, 0);
    }

    #[test]
    fn remove_matching_tracks_bytes_for_all_directions() {
        let mut l = list(&["aa", "b", "aa", "ccc", "aa"]);
        assert_eq!(l.remove_matching(2, b"aa"), 2);
        assert_eq!(l, list(&["b", "ccc", "aa"]));
        assert_eq!(l.data_bytes, data_bytes(&l));

        let mut l = list(&["aa", "b", "aa", "ccc", "aa"]);
        assert_eq!(l.remove_matching(-2, b"aa"), 2);
        assert_eq!(l, list(&["aa", "b", "ccc"]));
        assert_eq!(l.data_bytes, data_bytes(&l));

        let mut l = list(&["aa", "b", "aa"]);
        assert_eq!(l.remove_matching(0, b"aa"), 2);
        assert_eq!(l, list(&["b"]));
        assert_eq!(l.data_bytes, data_bytes(&l));
    }

    #[test]
    fn shrinks_backing_deque_when_sparse() {
        let mut l = ListValue::default();
        for _ in 0..500 {
            l.push_back(Bytes::from_static(b"x"));
        }
        let peak_cap = l.items.capacity();
        assert!(peak_cap >= 500);
        l.keep_range(0, 9);
        assert_eq!(l.len(), 10);
        assert!(
            l.items.capacity() < peak_cap / 2,
            "deque should shrink: peak={peak_cap}, now={}",
            l.items.capacity()
        );
    }
}
