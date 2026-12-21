//! Sorted set data structure: dual-indexed by score and member.
//!
//! Each member has a unique name and an associated `f64` score. Members
//! are ordered by (score, member) — ties in score are broken
//! lexicographically, matching Redis semantics.
//!
//! Members are kept in order in a [`BlockList`] of `(score, member)` pairs,
//! plus an `AHashMap<Arc<str>, OrderedFloat<f64>>` for O(1) member→score
//! lookups. Member strings are shared via `Arc<str>` between both
//! structures, so each string is stored once on the heap.
//!
//! The block list keeps the contiguous layout and small per-member cost of
//! a sorted `Vec`, but an insert or remove shifts one block of at most 1024
//! entries instead of every later member. Finding a rank sums block
//! lengths, which is O(n / 1024).

use std::sync::Arc;

use ahash::AHashMap;
use ordered_float::OrderedFloat;

use super::block_list::BlockList;

pub use ember_protocol::command::{LexBound, ScoreBound};

/// Flags that control ZADD behavior.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ZAddFlags {
    /// Only add new members, don't update existing scores.
    pub nx: bool,
    /// Only update existing members, don't add new ones.
    pub xx: bool,
    /// Only update when new score > current score.
    pub gt: bool,
    /// Only update when new score < current score.
    pub lt: bool,
    /// Return count of changed members (added + updated) instead of just added.
    pub ch: bool,
}

/// Outcome of adding or updating a single sorted-set member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddOutcome {
    /// A new member was inserted.
    Added,
    /// An existing member's score was changed.
    Updated,
    /// No change (blocked by flags or score was identical).
    Unchanged,
}

/// A sorted set of unique string members, each with a floating-point score.
///
/// Members are ordered by `(score, member_name)`. Rank is determined by
/// position in this ordering (0-based, lowest score first).
///
/// Member strings are shared between the score index and the sorted index
/// via `Arc<str>`, so each string is stored once on the heap.
#[derive(Debug, Clone)]
pub struct SortedSet {
    /// Score-ordered index for rank queries and iteration.
    /// Kept sorted by `(score, member_name)` at all times.
    sorted: BlockList<(OrderedFloat<f64>, Arc<str>)>,
    /// Member→score index for O(1) lookups.
    scores: AHashMap<Arc<str>, OrderedFloat<f64>>,
    /// Cached sum of member string lengths for O(1) `memory_usage()`.
    data_bytes: usize,
}

impl SortedSet {
    /// Creates an empty sorted set.
    pub fn new() -> Self {
        Self {
            sorted: BlockList::default(),
            scores: AHashMap::new(),
            data_bytes: 0,
        }
    }

    /// Adds or updates a member with the given score.
    pub fn add(&mut self, member: &str, score: f64) -> AddOutcome {
        self.add_with_flags(member, score, &ZAddFlags::default())
    }

    /// Adds or updates a member with ZADD flag semantics.
    pub fn add_with_flags(&mut self, member: &str, score: f64, flags: &ZAddFlags) -> AddOutcome {
        debug_assert_eq!(self.scores.len(), self.sorted.len());
        let new_score = OrderedFloat(score);

        if let Some(old_score_ref) = self.scores.get_mut(member) {
            let old_score = *old_score_ref;
            if flags.nx
                || (flags.gt && new_score <= old_score)
                || (flags.lt && new_score >= old_score)
                || new_score == old_score
            {
                return AddOutcome::Unchanged;
            }
            *old_score_ref = new_score;
            self.reposition_sorted(old_score, new_score, member);
            AddOutcome::Updated
        } else {
            if flags.xx {
                return AddOutcome::Unchanged;
            }
            self.insert_new(member, new_score);
            AddOutcome::Added
        }
    }

    /// Removes a member from the sorted set. Returns `true` if it existed.
    pub fn remove(&mut self, member: &str) -> bool {
        debug_assert_eq!(self.scores.len(), self.sorted.len());
        if let Some((name, score)) = self.scores.remove_entry(member) {
            if let Ok(idx) = self.search_idx(score, &name) {
                self.sorted.remove(idx);
            }
            self.data_bytes -= name.len();
            self.shrink_scores_if_sparse();
            true
        } else {
            false
        }
    }

    /// Returns the score for a member, or `None` if not present.
    #[inline]
    pub fn score(&self, member: &str) -> Option<f64> {
        self.scores.get(member).map(|s| s.0)
    }

    /// Returns the 0-based rank of a member (lowest score = rank 0).
    /// Returns `None` if the member is not present.
    ///
    /// O(n / 1024): see [`BlockList`].
    pub fn rank(&self, member: &str) -> Option<usize> {
        let &score = self.scores.get(member)?;
        self.search_idx(score, member).ok()
    }

    /// Returns the reverse rank of a member (highest score = rank 0).
    /// Returns `None` if the member is not present.
    pub fn rev_rank(&self, member: &str) -> Option<usize> {
        let rank = self.rank(member)?;
        Some(self.sorted.len() - 1 - rank)
    }

    /// Returns the `(member, score)` at 0-based ascending rank `index`,
    /// or `None` if out of bounds. O(n / 1024).
    pub fn get_by_rank(&self, index: usize) -> Option<(&str, f64)> {
        self.sorted
            .get(index)
            .map(|(score, member)| (&**member, score.0))
    }

    /// Iterates over `(member, score)` pairs in ascending rank range `start..end`.
    pub fn range_iter(
        &self,
        start: usize,
        end: usize,
    ) -> impl DoubleEndedIterator<Item = (&str, f64)> {
        self.sorted
            .range(start, end)
            .map(|(score, member)| (&**member, score.0))
    }

    /// Returns members in the given rank range, inclusive on both ends.
    /// Supports negative indices: -1 = last, -2 = second to last, etc.
    pub fn range_by_rank(&self, start: i64, stop: i64) -> Vec<(&str, f64)> {
        let len = self.sorted.len() as i64;
        let (s, e) = super::normalize_range(start, stop, len);
        if s > e {
            return Vec::new();
        }
        self.range_iter(s as usize, e as usize + 1).collect()
    }

    /// Returns members in the given reverse rank range, highest first. Rank 0
    /// is the highest score, and negative indices count from the lowest:
    /// -1 = lowest, -2 = second lowest, etc.
    pub fn rev_range_by_rank(&self, start: i64, stop: i64) -> Vec<(&str, f64)> {
        let len = self.sorted.len() as i64;
        let (s, e) = super::normalize_range(start, stop, len);
        if s > e {
            return Vec::new();
        }
        // Reverse rank r is ascending position len - 1 - r.
        let lo = (len - 1 - e) as usize;
        let hi = (len - 1 - s) as usize;
        self.range_iter(lo, hi + 1).rev().collect()
    }

    /// Returns members whose scores fall within `[min, max]` in ascending score order.
    ///
    /// Supports inclusive, exclusive, and infinity bounds via [`ScoreBound`].
    /// If `offset` and `count` are provided (LIMIT), skips `offset` results
    /// and returns at most `count`.
    pub fn range_by_score(
        &self,
        min: ScoreBound,
        max: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Vec<(&str, f64)> {
        let (start, end) = self.score_range(&min, &max);
        collect_limited(self.range_iter(start, end), offset, count)
    }

    /// Returns members whose scores fall within the given bounds, in
    /// reverse (descending) score order.
    pub fn rev_range_by_score(
        &self,
        min: ScoreBound,
        max: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Vec<(&str, f64)> {
        let (start, end) = self.score_range(&min, &max);
        collect_limited(self.range_iter(start, end).rev(), offset, count)
    }

    /// Counts members whose scores fall within the given bounds.
    pub fn count_by_score(&self, min: ScoreBound, max: ScoreBound) -> usize {
        let (start, end) = self.score_range(&min, &max);
        end - start
    }

    /// Returns members whose names fall within the lexicographical range `[min, max]`.
    ///
    /// When all members share the same score (the standard Redis precondition for
    /// lex queries), runs in O(log n + k) using binary search over the block list.
    /// When scores differ, falls back to filtering in sorted order.
    pub fn range_by_lex(
        &self,
        min: &LexBound,
        max: &LexBound,
        offset: usize,
        count: Option<usize>,
    ) -> Vec<&str> {
        if self.is_empty() || lex_bounds_empty(min, max) {
            return Vec::new();
        }
        if self.all_scores_equal() {
            let (start, end) = self.lex_range(min, max);
            collect_limited_members(
                self.sorted.range(start, end).map(|(_, m)| &**m),
                offset,
                count,
            )
        } else {
            collect_limited_members(
                self.sorted
                    .iter()
                    .map(|(_, m)| &**m)
                    .filter(|m| matches_lex(m, min, max)),
                offset,
                count,
            )
        }
    }

    /// Counts members whose names fall within the lexicographical range `[min, max]`.
    ///
    /// Runs in O(log n) when all members share the same score.
    pub fn count_by_lex(&self, min: &LexBound, max: &LexBound) -> usize {
        if self.is_empty() || lex_bounds_empty(min, max) {
            return 0;
        }
        if self.all_scores_equal() {
            let (start, end) = self.lex_range(min, max);
            end - start
        } else {
            self.sorted
                .iter()
                .filter(|(_, m)| matches_lex(m, min, max))
                .count()
        }
    }

    /// Increments the score of a member by `delta`. If the member doesn't
    /// exist, it is added with `delta` as its score.
    ///
    /// Returns the new score.
    pub fn incr(&mut self, member: &str, delta: f64) -> f64 {
        debug_assert_eq!(self.scores.len(), self.sorted.len());
        if let Some(score_ref) = self.scores.get_mut(member) {
            let old_score = *score_ref;
            let new_score = OrderedFloat(old_score.0 + delta);
            if new_score != old_score {
                *score_ref = new_score;
                self.reposition_sorted(old_score, new_score, member);
            }
            new_score.0
        } else {
            self.insert_new(member, OrderedFloat(delta));
            delta
        }
    }

    /// Removes and returns up to `count` members with the lowest scores
    /// in ascending score order.
    pub fn pop_min(&mut self, count: usize) -> Vec<(String, f64)> {
        let drained = self.sorted.drain_front(count);
        self.untrack_popped(drained.into_iter())
    }

    /// Removes and returns up to `count` members with the highest scores
    /// in descending score order.
    pub fn pop_max(&mut self, count: usize) -> Vec<(String, f64)> {
        let drained = self.sorted.drain_back(count);
        self.untrack_popped(drained.into_iter().rev())
    }

    /// Removes drained entries from the score index and updates `data_bytes`.
    fn untrack_popped(
        &mut self,
        iter: impl ExactSizeIterator<Item = (OrderedFloat<f64>, Arc<str>)>,
    ) -> Vec<(String, f64)> {
        let mut result = Vec::with_capacity(iter.len());
        for (score, member) in iter {
            self.scores.remove(&*member);
            self.data_bytes -= member.len();
            result.push((member.to_string(), score.0));
        }
        self.shrink_scores_if_sparse();
        result
    }

    #[inline]
    fn shrink_scores_if_sparse(&mut self) {
        let cap = self.scores.capacity();
        let len = self.scores.len();
        if cap > 64 && len * 4 < cap {
            self.scores.shrink_to(len.max(16));
        }
    }

    /// Returns the number of members.
    #[inline]
    pub fn len(&self) -> usize {
        self.scores.len()
    }

    /// Returns `true` if the sorted set has no members.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    /// Returns an iterator over `(member, score)` pairs in ascending score order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, f64)> {
        self.sorted
            .iter()
            .map(|(score, member)| (&**member, score.0))
    }

    /// Estimates memory usage in bytes.
    ///
    /// Accounts for the backing [`BlockList`] slot capacity, score map
    /// entries, shared `Arc<str>` headers, and cached `data_bytes`.
    #[inline]
    pub fn memory_usage(&self) -> usize {
        let block_bytes = self
            .sorted
            .allocated_slots()
            .saturating_mul(Self::BLOCK_SLOT_BYTES);
        let member_bytes = self
            .scores
            .len()
            .saturating_mul(Self::NON_BLOCK_MEMBER_OVERHEAD);
        Self::BASE_OVERHEAD
            .saturating_add(block_bytes)
            .saturating_add(member_bytes)
            .saturating_add(self.data_bytes)
    }

    /// Base overhead of an empty sorted set (BlockList shell + HashMap shell + usize).
    pub const BASE_OVERHEAD: usize = 24 + 48 + 8;

    /// Size of one `(OrderedFloat<f64>, Arc<str>)` slot inside `BlockList`.
    const BLOCK_SLOT_BYTES: usize = std::mem::size_of::<(OrderedFloat<f64>, Arc<str>)>();

    /// Per-member overhead outside the `BlockList` slots (HashMap entry +
    /// shared `Arc` header + second `Arc` pointer).
    const NON_BLOCK_MEMBER_OVERHEAD: usize = 56 + 16 + 8;

    /// Fixed per-member overhead, excluding the variable-length string data.
    ///
    /// Accounts for:
    /// - BlockList entry: `(OrderedFloat<f64>, Arc<str>)` = 24 bytes
    /// - HashMap entry: Arc<str> key + OrderedFloat value + bucket overhead = 56 bytes
    /// - Arc heap header: 16 bytes (strong + weak counts, stored once)
    /// - Second Arc pointer: 8 bytes (Arc<str> clone shared between sorted and scores)
    const MEMBER_FIXED_OVERHEAD: usize = Self::BLOCK_SLOT_BYTES + Self::NON_BLOCK_MEMBER_OVERHEAD;

    /// Estimates the memory cost of storing a single member.
    ///
    /// Includes fixed structural overhead plus the variable string length.
    /// Used for worst-case memory reservation during ZADD.
    #[inline]
    pub fn estimated_member_cost(member: &str) -> usize {
        Self::MEMBER_FIXED_OVERHEAD + member.len()
    }

    /// Moves an existing member from `old_score` to `new_score` in the block list,
    /// reusing the `Arc<str>` removed from the old position without extra allocation.
    fn reposition_sorted(
        &mut self,
        old_score: OrderedFloat<f64>,
        new_score: OrderedFloat<f64>,
        member: &str,
    ) {
        if let Ok(old_idx) = self.search_idx(old_score, member) {
            let (_, name) = self.sorted.remove(old_idx);
            let new_idx = self.search_idx(new_score, &name).unwrap_or_else(|i| i);
            self.sorted.insert(new_idx, (new_score, name));
        }
    }

    /// Inserts a brand-new member into both indexes.
    fn insert_new(&mut self, member: &str, score: OrderedFloat<f64>) {
        let name: Arc<str> = Arc::from(member);
        self.data_bytes += member.len();
        self.scores.insert(Arc::clone(&name), score);
        let idx = self.search_idx(score, &name).unwrap_or_else(|i| i);
        self.sorted.insert(idx, (score, name));
    }

    /// Finds the position of `(score, name)` in the sorted order.
    ///
    /// Returns `Ok(idx)` if found, `Err(insertion_point)` if not found.
    fn search_idx(&self, score: OrderedFloat<f64>, name: &str) -> Result<usize, usize> {
        self.sorted
            .binary_search_by(|(s, m)| s.cmp(&score).then_with(|| (**m).cmp(name)))
    }

    /// Returns the half-open rank range `start..end` of entries matching `[min, max]`.
    /// Returns `(0, 0)` when no elements fall within the bounds.
    fn score_range(&self, min: &ScoreBound, max: &ScoreBound) -> (usize, usize) {
        let start = self.lower_bound_idx(min);
        let end = self.upper_bound_end(max);
        if start >= end {
            (0, 0)
        } else {
            (start, end)
        }
    }

    /// Returns the first index whose score satisfies the lower bound.
    fn lower_bound_idx(&self, bound: &ScoreBound) -> usize {
        match *bound {
            ScoreBound::NegInf => 0,
            ScoreBound::PosInf => {
                let target = OrderedFloat(f64::INFINITY);
                self.sorted.partition_point(|(s, _)| *s < target)
            }
            ScoreBound::Inclusive(v) => {
                let target = OrderedFloat(v);
                self.sorted.partition_point(|(s, _)| *s < target)
            }
            ScoreBound::Exclusive(v) => {
                let target = OrderedFloat(v);
                self.sorted.partition_point(|(s, _)| *s <= target)
            }
        }
    }

    /// Returns the exclusive end index (`0..=len`) for the upper bound.
    fn upper_bound_end(&self, bound: &ScoreBound) -> usize {
        match *bound {
            ScoreBound::NegInf => {
                let target = OrderedFloat(f64::NEG_INFINITY);
                self.sorted.partition_point(|(s, _)| *s <= target)
            }
            ScoreBound::PosInf => self.sorted.len(),
            ScoreBound::Inclusive(v) => {
                let target = OrderedFloat(v);
                self.sorted.partition_point(|(s, _)| *s <= target)
            }
            ScoreBound::Exclusive(v) => {
                let target = OrderedFloat(v);
                self.sorted.partition_point(|(s, _)| *s < target)
            }
        }
    }

    /// Returns `true` when every entry in `self.sorted` has the same score.
    /// Because `self.sorted` is ordered by `(score, member)`, checking the
    /// first and last elements is O(1).
    fn all_scores_equal(&self) -> bool {
        let len = self.sorted.len();
        if len <= 1 {
            return true;
        }
        self.sorted.get(0).map(|(s, _)| *s) == self.sorted.get(len - 1).map(|(s, _)| *s)
    }

    /// Returns the half-open rank range `start..end` matching `[min, max]`
    /// under the precondition that all scores are equal.
    fn lex_range(&self, min: &LexBound, max: &LexBound) -> (usize, usize) {
        let start = match min {
            LexBound::NegInf => 0,
            LexBound::PosInf => self.sorted.len(),
            LexBound::Inclusive(v) => self.sorted.partition_point(|(_, m)| &**m < v.as_str()),
            LexBound::Exclusive(v) => self.sorted.partition_point(|(_, m)| &**m <= v.as_str()),
        };
        let end = match max {
            LexBound::NegInf => 0,
            LexBound::PosInf => self.sorted.len(),
            LexBound::Inclusive(v) => self.sorted.partition_point(|(_, m)| &**m <= v.as_str()),
            LexBound::Exclusive(v) => self.sorted.partition_point(|(_, m)| &**m < v.as_str()),
        };
        if start >= end {
            (0, 0)
        } else {
            (start, end)
        }
    }
}

fn lex_bounds_empty(min: &LexBound, max: &LexBound) -> bool {
    match (min, max) {
        (LexBound::PosInf, _) | (_, LexBound::NegInf) => true,
        (LexBound::Inclusive(a), LexBound::Inclusive(b)) => a > b,
        (LexBound::Inclusive(a), LexBound::Exclusive(b))
        | (LexBound::Exclusive(a), LexBound::Inclusive(b))
        | (LexBound::Exclusive(a), LexBound::Exclusive(b)) => a >= b,
        _ => false,
    }
}

fn matches_lex(member: &str, min: &LexBound, max: &LexBound) -> bool {
    let ge_min = match min {
        LexBound::NegInf => true,
        LexBound::PosInf => false,
        LexBound::Inclusive(v) => member >= v.as_str(),
        LexBound::Exclusive(v) => member > v.as_str(),
    };
    if !ge_min {
        return false;
    }
    match max {
        LexBound::NegInf => false,
        LexBound::PosInf => true,
        LexBound::Inclusive(v) => member <= v.as_str(),
        LexBound::Exclusive(v) => member < v.as_str(),
    }
}

fn collect_limited_members<'a>(
    iter: impl Iterator<Item = &'a str>,
    offset: usize,
    count: Option<usize>,
) -> Vec<&'a str> {
    let iter = iter.skip(offset);
    match count {
        Some(n) => iter.take(n).collect(),
        None => iter.collect(),
    }
}

fn collect_limited<'a>(
    iter: impl Iterator<Item = (&'a str, f64)>,
    offset: usize,
    count: Option<usize>,
) -> Vec<(&'a str, f64)> {
    let iter = iter.skip(offset);
    match count {
        Some(n) => iter.take(n).collect(),
        None => iter.collect(),
    }
}

impl Default for SortedSet {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_and_score() {
        let mut ss = SortedSet::new();
        let result = ss.add("alice", 100.0);
        assert_eq!(result, AddOutcome::Added);
        assert_eq!(ss.score("alice"), Some(100.0));
        assert_eq!(ss.len(), 1);
    }

    #[test]
    fn update_existing_score() {
        let mut ss = SortedSet::new();
        ss.add("alice", 100.0);
        let result = ss.add("alice", 200.0);
        assert_eq!(result, AddOutcome::Updated);
        assert_eq!(ss.score("alice"), Some(200.0));
        assert_eq!(ss.len(), 1);
    }

    #[test]
    fn same_score_no_update() {
        let mut ss = SortedSet::new();
        ss.add("alice", 100.0);
        let result = ss.add("alice", 100.0);
        assert_eq!(result, AddOutcome::Unchanged);
    }

    #[test]
    fn remove_existing() {
        let mut ss = SortedSet::new();
        ss.add("alice", 100.0);
        assert!(ss.remove("alice"));
        assert!(ss.is_empty());
        assert_eq!(ss.score("alice"), None);
    }

    #[test]
    fn remove_nonexistent() {
        let mut ss = SortedSet::new();
        assert!(!ss.remove("nobody"));
    }

    #[test]
    fn rank_ordering() {
        let mut ss = SortedSet::new();
        ss.add("c", 300.0);
        ss.add("a", 100.0);
        ss.add("b", 200.0);

        assert_eq!(ss.rank("a"), Some(0));
        assert_eq!(ss.rank("b"), Some(1));
        assert_eq!(ss.rank("c"), Some(2));
        assert_eq!(ss.rank("d"), None);
    }

    #[test]
    fn equal_scores_lexicographic_order() {
        let mut ss = SortedSet::new();
        ss.add("charlie", 100.0);
        ss.add("alice", 100.0);
        ss.add("bob", 100.0);

        // same score: should be alphabetical
        assert_eq!(ss.rank("alice"), Some(0));
        assert_eq!(ss.rank("bob"), Some(1));
        assert_eq!(ss.rank("charlie"), Some(2));
    }

    #[test]
    fn range_by_rank_basic() {
        let mut ss = SortedSet::new();
        ss.add("a", 10.0);
        ss.add("b", 20.0);
        ss.add("c", 30.0);

        let result = ss.range_by_rank(0, -1);
        assert_eq!(result, vec![("a", 10.0), ("b", 20.0), ("c", 30.0)]);

        let result = ss.range_by_rank(1, 1);
        assert_eq!(result, vec![("b", 20.0)]);

        let result = ss.range_by_rank(-2, -1);
        assert_eq!(result, vec![("b", 20.0), ("c", 30.0)]);
    }

    #[test]
    fn range_by_rank_out_of_bounds() {
        let mut ss = SortedSet::new();
        ss.add("a", 10.0);

        // start > stop
        assert!(ss.range_by_rank(2, 1).is_empty());
        // start beyond length
        assert!(ss.range_by_rank(5, 10).is_empty());
        // empty set
        let empty = SortedSet::new();
        assert!(empty.range_by_rank(0, -1).is_empty());
    }

    #[test]
    fn nx_flag_skips_existing() {
        let mut ss = SortedSet::new();
        ss.add("alice", 100.0);

        let flags = ZAddFlags {
            nx: true,
            ..Default::default()
        };
        let result = ss.add_with_flags("alice", 999.0, &flags);
        assert_eq!(result, AddOutcome::Unchanged);
        assert_eq!(ss.score("alice"), Some(100.0));

        // but adding a new member works
        let result = ss.add_with_flags("bob", 50.0, &flags);
        assert_eq!(result, AddOutcome::Added);
    }

    #[test]
    fn xx_flag_skips_new() {
        let mut ss = SortedSet::new();
        let flags = ZAddFlags {
            xx: true,
            ..Default::default()
        };

        let result = ss.add_with_flags("alice", 100.0, &flags);
        assert_eq!(result, AddOutcome::Unchanged);
        assert!(ss.is_empty());

        // but updating an existing member works
        ss.add("bob", 50.0);
        let result = ss.add_with_flags("bob", 75.0, &flags);
        assert_eq!(result, AddOutcome::Updated);
        assert_eq!(ss.score("bob"), Some(75.0));
    }

    #[test]
    fn gt_flag_only_increases() {
        let mut ss = SortedSet::new();
        ss.add("alice", 100.0);

        let flags = ZAddFlags {
            gt: true,
            ..Default::default()
        };

        // lower score — skip
        let result = ss.add_with_flags("alice", 50.0, &flags);
        assert_eq!(result, AddOutcome::Unchanged);
        assert_eq!(ss.score("alice"), Some(100.0));

        // higher score — update
        let result = ss.add_with_flags("alice", 200.0, &flags);
        assert_eq!(result, AddOutcome::Updated);
        assert_eq!(ss.score("alice"), Some(200.0));
    }

    #[test]
    fn lt_flag_only_decreases() {
        let mut ss = SortedSet::new();
        ss.add("alice", 100.0);

        let flags = ZAddFlags {
            lt: true,
            ..Default::default()
        };

        // higher score — skip
        let result = ss.add_with_flags("alice", 200.0, &flags);
        assert_eq!(result, AddOutcome::Unchanged);
        assert_eq!(ss.score("alice"), Some(100.0));

        // lower score — update
        let result = ss.add_with_flags("alice", 50.0, &flags);
        assert_eq!(result, AddOutcome::Updated);
        assert_eq!(ss.score("alice"), Some(50.0));
    }

    #[test]
    fn memory_usage_grows_with_members() {
        let mut ss = SortedSet::new();
        let base = ss.memory_usage();
        ss.add("alice", 100.0);
        let with_one = ss.memory_usage();
        assert!(with_one > base);
        ss.add("bob", 200.0);
        assert!(ss.memory_usage() > with_one);
    }

    #[test]
    fn memory_usage_shrinks_on_remove() {
        let mut ss = SortedSet::new();
        ss.add("alice", 100.0);
        ss.add("bob", 200.0);
        let before = ss.memory_usage();
        ss.remove("alice");
        assert!(ss.memory_usage() < before);
    }

    #[test]
    fn iter_sorted_order() {
        let mut ss = SortedSet::new();
        ss.add("c", 3.0);
        ss.add("a", 1.0);
        ss.add("b", 2.0);

        let items: Vec<_> = ss.iter().collect();
        assert_eq!(items, vec![("a", 1.0), ("b", 2.0), ("c", 3.0)]);
    }

    #[test]
    fn update_score_changes_rank() {
        let mut ss = SortedSet::new();
        ss.add("a", 10.0);
        ss.add("b", 20.0);
        ss.add("c", 30.0);

        assert_eq!(ss.rank("a"), Some(0));

        // move "a" to the top
        ss.add("a", 50.0);
        assert_eq!(ss.rank("a"), Some(2));
        assert_eq!(ss.rank("b"), Some(0));
    }

    #[test]
    fn positive_infinity_score() {
        let mut ss = SortedSet::new();
        ss.add("normal", 100.0);
        ss.add("infinite", f64::INFINITY);
        ss.add("large", 1e308);

        // infinity should sort after everything
        assert_eq!(ss.rank("infinite"), Some(2));
        assert_eq!(ss.rank("large"), Some(1));
        assert_eq!(ss.rank("normal"), Some(0));
    }

    #[test]
    fn negative_infinity_score() {
        let mut ss = SortedSet::new();
        ss.add("normal", 100.0);
        ss.add("neg_inf", f64::NEG_INFINITY);
        ss.add("small", -1e308);

        // negative infinity should sort before everything
        assert_eq!(ss.rank("neg_inf"), Some(0));
        assert_eq!(ss.rank("small"), Some(1));
        assert_eq!(ss.rank("normal"), Some(2));
    }

    #[test]
    fn zero_score() {
        let mut ss = SortedSet::new();
        ss.add("positive", 1.0);
        ss.add("zero", 0.0);
        ss.add("negative", -1.0);

        assert_eq!(ss.rank("negative"), Some(0));
        assert_eq!(ss.rank("zero"), Some(1));
        assert_eq!(ss.rank("positive"), Some(2));
    }

    #[test]
    fn range_by_rank_on_empty_set() {
        let ss = SortedSet::new();
        assert!(ss.range_by_rank(0, -1).is_empty());
        assert!(ss.range_by_rank(0, 100).is_empty());
    }

    #[test]
    fn range_by_rank_inverted_indices() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);

        // start > stop with positive indices should return empty
        let result = ss.range_by_rank(2, 0);
        assert!(result.is_empty());
    }

    #[test]
    fn remove_all_members_leaves_empty() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);

        ss.remove("a");
        ss.remove("b");

        assert_eq!(ss.len(), 0);
        assert!(ss.range_by_rank(0, -1).is_empty());
    }

    #[test]
    fn data_bytes_stays_consistent() {
        let mut ss = SortedSet::new();
        assert_eq!(ss.data_bytes, 0);

        ss.add("hello", 1.0); // len = 5
        assert_eq!(ss.data_bytes, 5);

        ss.add("world", 2.0); // len = 5
        assert_eq!(ss.data_bytes, 10);

        // update doesn't change data_bytes
        ss.add("hello", 99.0);
        assert_eq!(ss.data_bytes, 10);

        ss.remove("hello");
        assert_eq!(ss.data_bytes, 5);

        ss.remove("world");
        assert_eq!(ss.data_bytes, 0);
    }

    #[test]
    fn ranks_and_ranges_span_blocks() {
        // enough members for several blocks, added out of order
        let n = 5000;
        let mut ss = SortedSet::new();
        for i in (0..n).rev() {
            ss.add(&format!("member:{i:05}"), i as f64);
        }
        for i in [0, 1, 1023, 1024, 2500, n - 1] {
            assert_eq!(ss.rank(&format!("member:{i:05}")), Some(i));
            assert_eq!(ss.rev_rank(&format!("member:{i:05}")), Some(n - 1 - i));
        }
        let mid = ss.range_by_rank(1020, 1030);
        assert_eq!(mid.len(), 11);
        assert_eq!(mid[0], ("member:01020", 1020.0));
        let rev = ss.rev_range_by_rank(0, 2);
        assert_eq!(rev[0].0, "member:04999");
        let by_score = ss.range_by_score(
            ScoreBound::Inclusive(2000.0),
            ScoreBound::Exclusive(3100.0),
            0,
            None,
        );
        assert_eq!(by_score.len(), 1100);
        assert_eq!(
            ss.count_by_score(ScoreBound::Inclusive(2000.0), ScoreBound::Exclusive(3100.0)),
            1100
        );
        assert_eq!(ss.pop_min(1500).last().unwrap().0, "member:01499");
        assert_eq!(ss.pop_max(1500).last().unwrap().0, "member:03500");
        assert_eq!(ss.len(), 2000);
        assert_eq!(ss.rank("member:01500"), Some(0));
    }

    #[test]
    fn rev_rank_ordering() {
        let mut ss = SortedSet::new();
        ss.add("a", 100.0);
        ss.add("b", 200.0);
        ss.add("c", 300.0);

        assert_eq!(ss.rev_rank("c"), Some(0));
        assert_eq!(ss.rev_rank("b"), Some(1));
        assert_eq!(ss.rev_rank("a"), Some(2));
        assert_eq!(ss.rev_rank("d"), None);
    }

    #[test]
    fn rev_range_by_rank_basic() {
        let mut ss = SortedSet::new();
        ss.add("a", 10.0);
        ss.add("b", 20.0);
        ss.add("c", 30.0);

        let result = ss.rev_range_by_rank(0, -1);
        assert_eq!(result, vec![("c", 30.0), ("b", 20.0), ("a", 10.0)]);

        let result = ss.rev_range_by_rank(0, 1);
        assert_eq!(result, vec![("c", 30.0), ("b", 20.0)]);

        let result = ss.rev_range_by_rank(1, 1);
        assert_eq!(result, vec![("b", 20.0)]);

        let result = ss.rev_range_by_rank(-2, -1);
        assert_eq!(result, vec![("b", 20.0), ("a", 10.0)]);

        assert!(ss.rev_range_by_rank(3, 5).is_empty());
        assert!(ss.rev_range_by_rank(2, 1).is_empty());
    }

    #[test]
    fn range_by_score_inclusive() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);
        ss.add("d", 4.0);

        let result = ss.range_by_score(
            ScoreBound::Inclusive(2.0),
            ScoreBound::Inclusive(3.0),
            0,
            None,
        );
        assert_eq!(result, vec![("b", 2.0), ("c", 3.0)]);
    }

    #[test]
    fn range_by_score_exclusive() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);
        ss.add("d", 4.0);

        let result = ss.range_by_score(
            ScoreBound::Exclusive(1.0),
            ScoreBound::Exclusive(4.0),
            0,
            None,
        );
        assert_eq!(result, vec![("b", 2.0), ("c", 3.0)]);
    }

    #[test]
    fn range_by_score_infinity() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);

        let all = ss.range_by_score(ScoreBound::NegInf, ScoreBound::PosInf, 0, None);
        assert_eq!(all.len(), 3);

        let up_to_2 = ss.range_by_score(ScoreBound::NegInf, ScoreBound::Inclusive(2.0), 0, None);
        assert_eq!(up_to_2, vec![("a", 1.0), ("b", 2.0)]);

        let from_2 = ss.range_by_score(ScoreBound::Inclusive(2.0), ScoreBound::PosInf, 0, None);
        assert_eq!(from_2, vec![("b", 2.0), ("c", 3.0)]);
    }

    #[test]
    fn range_by_score_with_limit() {
        let mut ss = SortedSet::new();
        for i in 0..10 {
            ss.add(&format!("m{i}"), i as f64);
        }

        let result = ss.range_by_score(ScoreBound::NegInf, ScoreBound::PosInf, 2, Some(3));
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].0, "m2");
        assert_eq!(result[2].0, "m4");
    }

    #[test]
    fn range_by_score_empty_range() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 5.0);

        let result = ss.range_by_score(
            ScoreBound::Inclusive(2.0),
            ScoreBound::Inclusive(4.0),
            0,
            None,
        );
        assert!(result.is_empty());
    }

    #[test]
    fn rev_range_by_score_basic() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);

        let result = ss.rev_range_by_score(
            ScoreBound::Inclusive(1.0),
            ScoreBound::Inclusive(3.0),
            0,
            None,
        );
        assert_eq!(result, vec![("c", 3.0), ("b", 2.0), ("a", 1.0)]);
    }

    #[test]
    fn count_by_score_basic() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);
        ss.add("d", 4.0);

        assert_eq!(ss.count_by_score(ScoreBound::NegInf, ScoreBound::PosInf), 4);
        assert_eq!(
            ss.count_by_score(ScoreBound::Inclusive(2.0), ScoreBound::Inclusive(3.0)),
            2
        );
        assert_eq!(
            ss.count_by_score(ScoreBound::Exclusive(1.0), ScoreBound::Exclusive(4.0)),
            2
        );
        assert_eq!(
            ss.count_by_score(ScoreBound::Inclusive(5.0), ScoreBound::Inclusive(10.0)),
            0
        );
    }

    #[test]
    fn count_by_score_on_empty_set() {
        let ss = SortedSet::new();
        assert_eq!(ss.count_by_score(ScoreBound::NegInf, ScoreBound::PosInf), 0);
    }

    #[test]
    fn incr_new_member() {
        let mut ss = SortedSet::new();
        let score = ss.incr("alice", 5.0);
        assert_eq!(score, 5.0);
        assert_eq!(ss.score("alice"), Some(5.0));
        assert_eq!(ss.len(), 1);
    }

    #[test]
    fn incr_existing_member() {
        let mut ss = SortedSet::new();
        ss.add("alice", 10.0);
        let score = ss.incr("alice", 5.0);
        assert_eq!(score, 15.0);
        assert_eq!(ss.score("alice"), Some(15.0));
        assert_eq!(ss.len(), 1);
    }

    #[test]
    fn incr_negative_delta() {
        let mut ss = SortedSet::new();
        ss.add("alice", 10.0);
        let score = ss.incr("alice", -3.0);
        assert_eq!(score, 7.0);
    }

    #[test]
    fn pop_min_basic() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);

        let popped = ss.pop_min(2);
        assert_eq!(popped, vec![("a".into(), 1.0), ("b".into(), 2.0)]);
        assert_eq!(ss.len(), 1);
        assert_eq!(ss.score("c"), Some(3.0));
        assert_eq!(ss.score("a"), None);
    }

    #[test]
    fn pop_max_basic() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        ss.add("b", 2.0);
        ss.add("c", 3.0);

        let popped = ss.pop_max(2);
        assert_eq!(popped, vec![("c".into(), 3.0), ("b".into(), 2.0)]);
        assert_eq!(ss.len(), 1);
        assert_eq!(ss.score("a"), Some(1.0));
        assert_eq!(ss.score("c"), None);
    }

    #[test]
    fn pop_min_more_than_available() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        let popped = ss.pop_min(5);
        assert_eq!(popped.len(), 1);
        assert!(ss.is_empty());
    }

    #[test]
    fn pop_max_more_than_available() {
        let mut ss = SortedSet::new();
        ss.add("a", 1.0);
        let popped = ss.pop_max(5);
        assert_eq!(popped.len(), 1);
        assert!(ss.is_empty());
    }

    #[test]
    fn pop_min_empty() {
        let mut ss = SortedSet::new();
        assert!(ss.pop_min(1).is_empty());
    }

    #[test]
    fn pop_max_empty() {
        let mut ss = SortedSet::new();
        assert!(ss.pop_max(1).is_empty());
    }

    #[test]
    fn pop_min_data_bytes_consistent() {
        let mut ss = SortedSet::new();
        ss.add("hello", 1.0);
        ss.add("world", 2.0);
        assert_eq!(ss.data_bytes, 10);

        ss.pop_min(1);
        assert_eq!(ss.data_bytes, 5);

        ss.pop_min(1);
        assert_eq!(ss.data_bytes, 0);
    }

    #[test]
    fn pop_max_data_bytes_consistent() {
        let mut ss = SortedSet::new();
        ss.add("hello", 1.0);
        ss.add("world", 2.0);
        assert_eq!(ss.data_bytes, 10);

        ss.pop_max(1);
        assert_eq!(ss.data_bytes, 5);

        ss.pop_max(1);
        assert_eq!(ss.data_bytes, 0);
    }

    #[test]
    fn score_bounds_include_infinite_member_scores() {
        let mut ss = SortedSet::new();
        ss.add("neg", f64::NEG_INFINITY);
        ss.add("mid", 1.0);
        ss.add("pos", f64::INFINITY);

        assert_eq!(
            ss.range_by_score(ScoreBound::PosInf, ScoreBound::PosInf, 0, None),
            vec![("pos", f64::INFINITY)]
        );
        assert_eq!(
            ss.range_by_score(ScoreBound::NegInf, ScoreBound::NegInf, 0, None),
            vec![("neg", f64::NEG_INFINITY)]
        );
        assert_eq!(ss.count_by_score(ScoreBound::PosInf, ScoreBound::PosInf), 1);
        assert_eq!(ss.count_by_score(ScoreBound::NegInf, ScoreBound::NegInf), 1);
    }

    #[test]
    fn heavy_pop_shrinks_scores_map_capacity() {
        let mut ss = SortedSet::new();
        for i in 0..500 {
            ss.add(&format!("m{i}"), i as f64);
        }
        let peak_cap = ss.scores.capacity();
        assert!(peak_cap >= 500);
        ss.pop_min(490);
        assert!(
            ss.scores.capacity() < peak_cap / 2,
            "scores map should shrink: peak={peak_cap}, now={}",
            ss.scores.capacity()
        );
    }

    #[test]
    fn range_and_count_by_lex_equal_scores() {
        let mut ss = SortedSet::new();
        for m in ["a", "b", "c", "d", "e", "f", "g"] {
            ss.add(m, 0.0);
        }

        assert_eq!(
            ss.range_by_lex(&LexBound::NegInf, &LexBound::PosInf, 0, None),
            vec!["a", "b", "c", "d", "e", "f", "g"]
        );
        assert_eq!(
            ss.range_by_lex(
                &LexBound::Inclusive("b".into()),
                &LexBound::Exclusive("f".into()),
                0,
                None
            ),
            vec!["b", "c", "d", "e"]
        );
        assert_eq!(
            ss.range_by_lex(
                &LexBound::Exclusive("b".into()),
                &LexBound::Inclusive("f".into()),
                1,
                Some(2)
            ),
            vec!["d", "e"]
        );
        assert_eq!(
            ss.count_by_lex(
                &LexBound::Inclusive("b".into()),
                &LexBound::Inclusive("e".into())
            ),
            4
        );
        assert!(ss
            .range_by_lex(&LexBound::NegInf, &LexBound::NegInf, 0, None)
            .is_empty());
        assert!(ss
            .range_by_lex(&LexBound::PosInf, &LexBound::PosInf, 0, None)
            .is_empty());
        assert_eq!(
            ss.count_by_lex(
                &LexBound::Exclusive("c".into()),
                &LexBound::Inclusive("c".into())
            ),
            0
        );
    }

    #[test]
    fn range_and_count_by_lex_mixed_scores() {
        let mut ss = SortedSet::new();
        ss.add("delta", 1.0);
        ss.add("alpha", 2.0);
        ss.add("charlie", 3.0);
        ss.add("bravo", 4.0);

        let res = ss.range_by_lex(
            &LexBound::Inclusive("b".into()),
            &LexBound::Inclusive("d".into()),
            0,
            None,
        );
        assert_eq!(res, vec!["charlie", "bravo"]);
        assert_eq!(
            ss.count_by_lex(
                &LexBound::Inclusive("b".into()),
                &LexBound::Inclusive("d".into())
            ),
            2
        );
    }
}
