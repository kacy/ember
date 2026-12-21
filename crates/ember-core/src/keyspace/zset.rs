//! Sorted set operations on [`Keyspace`].

use ahash::AHashMap;
use compact_str::CompactString;
use rand::Rng;
use smallvec::SmallVec;

use crate::glob::glob_match;
use crate::time;
use crate::types::sorted_set::{AddOutcome, LexBound, ScoreBound, SortedSet, ZAddFlags};
use crate::types::Value;

use super::{
    Entry, IncrFloatError, Keyspace, RandomSampleError, WriteError, WrongType, ZAddError,
    ZAddResult,
};

/// Outcome of [`Keyspace::pop_zset_if`].
pub(crate) enum ZPopIfOutcome {
    /// Key is missing, expired, or holds an empty sorted set.
    Empty,
    /// Sorted set has elements, but the caller declined to pop.
    Skipped,
    /// One `(member, score)` pair was popped, alongside the key's prior
    /// monotonic expiry deadline (so a rolled-back pop on a 1-member set can
    /// restore the key's TTL too).
    Popped {
        member: String,
        score: f64,
        expires_at_ms: u64,
    },
}

fn empty_zset() -> Value {
    Value::SortedSet(Box::default())
}

/// Normalizes `NaN` score sums (e.g. `+inf + -inf`) to `0.0`, matching Redis.
#[inline]
fn normalize_score(score: f64) -> f64 {
    if score.is_nan() {
        0.0
    } else {
        score
    }
}

impl Keyspace {
    /// Adds members with scores to a sorted set, with optional ZADD flags.
    ///
    /// Creates the sorted set if the key doesn't exist (unless `XX` is set).
    /// Returns a [`ZAddResult`] containing the count for the client response
    /// and the list of members that were actually applied (for AOF correctness).
    pub fn zadd(
        &mut self,
        key: &str,
        members: &[(f64, String)],
        flags: &ZAddFlags,
    ) -> Result<ZAddResult, ZAddError> {
        if members.iter().any(|(score, _)| score.is_nan()) {
            return Err(ZAddError::InvalidScore);
        }
        let existing_idx = self.live_index(key);
        if let Some(idx) = existing_idx {
            if self.entries[idx].value.as_zset().is_none() {
                return Err(ZAddError::WrongType);
            }
        }
        if members.is_empty() || (existing_idx.is_none() && flags.xx) {
            return Ok(ZAddResult {
                count: 0,
                applied: Vec::new(),
            });
        }

        // XX only updates existing members (zero growth); otherwise worst-case all are new
        let increase = if flags.xx {
            0
        } else {
            members
                .iter()
                .map(|(_, m)| SortedSet::estimated_member_cost(m))
                .sum()
        };

        self.edit_or_create(key, Value::as_zset_mut, empty_zset, increase, |zset| {
            let mut count = 0;
            let mut applied = Vec::new();
            for (score, member) in members {
                match zset.add_with_flags(member, *score, flags) {
                    AddOutcome::Added => {
                        applied.push((*score, member.clone()));
                        count += 1;
                    }
                    AddOutcome::Updated => {
                        applied.push((*score, member.clone()));
                        if flags.ch {
                            count += 1;
                        }
                    }
                    AddOutcome::Unchanged => {}
                }
            }
            let changed = !applied.is_empty();
            (ZAddResult { count, applied }, changed)
        })
        .map_err(ZAddError::from)
    }

    /// Removes members from a sorted set. Returns the names of members
    /// that were actually removed (for AOF correctness). Deletes the key
    /// if the set becomes empty.
    pub fn zrem(&mut self, key: &str, members: &[String]) -> Result<Vec<String>, WrongType> {
        let removed = self.edit(key, Value::as_zset_mut, |zset| {
            let removed: Vec<String> = members.iter().filter(|m| zset.remove(m)).cloned().collect();
            let changed = !removed.is_empty();
            (removed, changed)
        })?;
        Ok(removed.unwrap_or_default())
    }

    /// Returns the score for a member in a sorted set.
    pub fn zscore(&mut self, key: &str, member: &str) -> Result<Option<f64>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| ss.score(member))?
            .flatten())
    }

    /// Returns the scores for multiple members in a sorted set.
    ///
    /// Missing members (and missing keys) produce `None` in the corresponding
    /// position. Returns `Err(WrongType)` if `key` holds another type.
    pub fn zmscore(
        &mut self,
        key: &str,
        members: &[String],
    ) -> Result<Vec<Option<f64>>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| {
                members.iter().map(|m| ss.score(m)).collect()
            })?
            .unwrap_or_else(|| vec![None; members.len()]))
    }

    /// Returns the 0-based rank of a member in a sorted set (lowest score = 0).
    pub fn zrank(&mut self, key: &str, member: &str) -> Result<Option<usize>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| ss.rank(member))?
            .flatten())
    }

    /// Returns `(member, score)` pairs from a sorted set by rank range.
    ///
    /// Supports negative indices (`-1` is the highest-scoring member).
    pub fn zrange(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(String, f64)>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| {
                ss.range_by_rank(start, stop)
                    .into_iter()
                    .map(|(m, s)| (m.to_owned(), s))
                    .collect()
            })?
            .unwrap_or_default())
    }

    /// Incrementally iterates members of a sorted set.
    ///
    /// Returns the next cursor and a batch of member-score pairs. A returned
    /// cursor of `0` means the iteration is complete. Pattern matching
    /// (`MATCH`) filters on member names.
    pub fn scan_sorted_set(
        &mut self,
        key: &str,
        cursor: u64,
        count: usize,
        pattern: Option<&str>,
    ) -> Result<(u64, Vec<(String, f64)>), WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| {
                let target = if count == 0 { 10 } else { count };
                let start = usize::try_from(cursor).unwrap_or(usize::MAX);
                if start >= ss.len() {
                    return (0, Vec::new());
                }
                let mut result = Vec::with_capacity(target.min(ss.len() - start));
                let mut pos = start;
                for (member, score) in ss.range_iter(start, ss.len()) {
                    pos += 1;
                    if pattern.is_none_or(|pat| glob_match(pat, member)) {
                        result.push((member.to_owned(), score));
                        if result.len() >= target {
                            break;
                        }
                    }
                }
                let next = if pos >= ss.len() { 0 } else { pos as u64 };
                (next, result)
            })?
            .unwrap_or_else(|| (0, Vec::new())))
    }

    /// Returns the reverse rank of a member (highest score = 0).
    pub fn zrevrank(&mut self, key: &str, member: &str) -> Result<Option<usize>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| ss.rev_rank(member))?
            .flatten())
    }

    /// Returns a range of members in reverse rank order (highest first).
    pub fn zrevrange(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(String, f64)>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| {
                ss.rev_range_by_rank(start, stop)
                    .into_iter()
                    .map(|(m, s)| (m.to_owned(), s))
                    .collect()
            })?
            .unwrap_or_default())
    }

    /// Counts members with scores in the given bounds.
    pub fn zcount(
        &mut self,
        key: &str,
        min: ScoreBound,
        max: ScoreBound,
    ) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| ss.count_by_score(min, max))?
            .unwrap_or(0))
    }

    /// Increments the score of a member in a sorted set. If the member
    /// doesn't exist, it is added with the increment as its score.
    /// If the key doesn't exist, a new sorted set is created.
    ///
    /// Validates finiteness before enforcing memory limits or mutating.
    pub fn zincrby(
        &mut self,
        key: &str,
        increment: f64,
        member: &str,
    ) -> Result<f64, IncrFloatError> {
        let (existing_score, member_exists) = match self.live_index(key) {
            None => (0.0, false),
            Some(idx) => {
                let Some(zset) = self.entries[idx].value.as_zset() else {
                    return Err(IncrFloatError::WrongType);
                };
                match zset.score(member) {
                    Some(score) => (score, true),
                    None => (0.0, false),
                }
            }
        };
        if !increment.is_finite() || !(existing_score + increment).is_finite() {
            return Err(IncrFloatError::NanOrInfinity);
        }

        let increase = if member_exists {
            0
        } else {
            SortedSet::estimated_member_cost(member)
        };
        let score = self.edit_or_create(key, Value::as_zset_mut, empty_zset, increase, |zset| {
            (zset.incr(member, increment), true)
        })?;
        Ok(score)
    }

    /// Returns members with scores in the given range, in ascending order.
    pub fn zrangebyscore(
        &mut self,
        key: &str,
        min: ScoreBound,
        max: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Result<Vec<(String, f64)>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| {
                ss.range_by_score(min, max, offset, count)
                    .into_iter()
                    .map(|(m, s)| (m.to_owned(), s))
                    .collect()
            })?
            .unwrap_or_default())
    }

    /// Returns members with scores in the given range, in descending order.
    pub fn zrevrangebyscore(
        &mut self,
        key: &str,
        min: ScoreBound,
        max: ScoreBound,
        offset: usize,
        count: Option<usize>,
    ) -> Result<Vec<(String, f64)>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| {
                ss.rev_range_by_score(min, max, offset, count)
                    .into_iter()
                    .map(|(m, s)| (m.to_owned(), s))
                    .collect()
            })?
            .unwrap_or_default())
    }

    /// Returns members in the lexicographical range `[min, max]`, optionally sliced by `offset`/`count`.
    pub fn zrangebylex(
        &mut self,
        key: &str,
        min: &LexBound,
        max: &LexBound,
        offset: usize,
        count: Option<usize>,
    ) -> Result<Vec<String>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| {
                ss.range_by_lex(min, max, offset, count)
                    .into_iter()
                    .map(str::to_owned)
                    .collect()
            })?
            .unwrap_or_default())
    }

    /// Counts members in the lexicographical range `[min, max]`.
    pub fn zlexcount(
        &mut self,
        key: &str,
        min: &LexBound,
        max: &LexBound,
    ) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, |ss| ss.count_by_lex(min, max))?
            .unwrap_or(0))
    }

    /// Pops one member from the min (`min == true`) or max (`min == false`) end
    /// of the sorted set at `key` only if `can_pop` returns `true`.
    ///
    /// Mirrors [`Keyspace::pop_list_if`]: checks existence, expiry, type, and
    /// non-emptiness once before calling `can_pop`, avoiding any TOCTOU window
    /// between claiming a blocking waiter and popping.
    pub(crate) fn pop_zset_if(
        &mut self,
        key: &str,
        min: bool,
        can_pop: impl FnOnce() -> bool,
    ) -> Result<ZPopIfOutcome, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(ZPopIfOutcome::Empty);
        };
        let Some(zset) = self.entries[idx].value.as_zset_mut() else {
            return Err(WrongType);
        };
        if zset.is_empty() {
            return Ok(ZPopIfOutcome::Empty);
        }
        if !can_pop() {
            return Ok(ZPopIfOutcome::Skipped);
        }
        let track_access = self.track_access;
        let entry = &mut self.entries[idx];
        let old_size = entry.entry_size(key);
        let expires_at_ms = entry.expires_at_ms;
        let zset = entry.value.as_zset_mut().ok_or(WrongType)?;
        let mut popped = if min {
            zset.pop_min(1)
        } else {
            zset.pop_max(1)
        };
        let Some((member, score)) = popped.pop() else {
            return Ok(ZPopIfOutcome::Empty);
        };
        entry.touch(track_access);
        if entry.value.is_empty_collection() {
            if let Some((_, removed)) = self.entries.swap_remove_index(idx) {
                self.untrack_expiry(key, &removed);
            }
            self.memory.remove_with_size(old_size);
            self.remove_version(key);
        } else {
            let new_size = entry.entry_size(key);
            self.memory.adjust(old_size, new_size);
            self.bump_version(key);
        }
        Ok(ZPopIfOutcome::Popped {
            member,
            score,
            expires_at_ms,
        })
    }

    /// Restores a member popped by `BZPOPMIN`/`BZPOPMAX` after an AOF write/flush
    /// failure, bypassing `max_memory` so rollback cannot fail with OOM.
    /// Re-creates the key (with its original `expires_at_ms`) if popping had
    /// auto-deleted a single-member sorted set.
    pub(crate) fn rollback_zset_pop(
        &mut self,
        key: &str,
        member: String,
        score: f64,
        expires_at_ms: u64,
    ) {
        if let Some(idx) = self.entries.get_index_of(key) {
            let entry = &mut self.entries[idx];
            let old_size = entry.entry_size(key);
            if let Some(zset) = entry.value.as_zset_mut() {
                zset.add(&member, score);
                let new_size = entry.entry_size(key);
                self.memory.adjust(old_size, new_size);
                self.bump_version(key);
            }
            return;
        }
        let mut zset = SortedSet::new();
        zset.add(&member, score);
        let val = Value::SortedSet(Box::new(zset));
        self.memory.add(key, &val);
        self.track_expiry(key, false, expires_at_ms != time::NO_EXPIRY);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(val, expires_at_ms, self.track_access),
        );
        self.bump_version(key);
    }

    /// Removes and returns up to `count` members with the lowest scores.
    /// Deletes the key if the set becomes empty.
    pub fn zpopmin(&mut self, key: &str, count: usize) -> Result<Vec<(String, f64)>, WrongType> {
        self.zpop(key, count, SortedSet::pop_min)
    }

    /// Removes and returns up to `count` members with the highest scores.
    /// Deletes the key if the set becomes empty.
    pub fn zpopmax(&mut self, key: &str, count: usize) -> Result<Vec<(String, f64)>, WrongType> {
        self.zpop(key, count, SortedSet::pop_max)
    }

    fn zpop(
        &mut self,
        key: &str,
        count: usize,
        pop: fn(&mut SortedSet, usize) -> Vec<(String, f64)>,
    ) -> Result<Vec<(String, f64)>, WrongType> {
        let popped = self.edit(key, Value::as_zset_mut, |zset| {
            let popped = pop(zset, count);
            let changed = !popped.is_empty();
            (popped, changed)
        })?;
        Ok(popped.unwrap_or_default())
    }

    /// Returns the number of members in a sorted set, or 0 if the key doesn't exist.
    pub fn zcard(&mut self, key: &str) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_zset, SortedSet::len)?
            .unwrap_or(0))
    }

    /// Returns members in the first sorted set that are not in any of the others.
    ///
    /// Missing keys are treated as empty sets. All keys are checked for
    /// `WrongType`. Results are ordered by score then by member name.
    pub fn zdiff(&mut self, keys: &[String]) -> Result<Vec<(String, f64)>, WrongType> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        for key in keys {
            self.remove_if_expired(key);
        }

        let first_idx = match self.entries.get_full(keys[0].as_str()) {
            None => None,
            Some((idx, _, entry)) => {
                if entry.value.as_zset().is_none() {
                    return Err(WrongType);
                }
                Some(idx)
            }
        };

        let mut other_indices: SmallVec<[usize; 8]> = SmallVec::with_capacity(keys.len() - 1);
        for key in &keys[1..] {
            if let Some((idx, _, entry)) = self.entries.get_full(key.as_str()) {
                if entry.value.as_zset().is_none() {
                    return Err(WrongType);
                }
                other_indices.push(idx);
            }
        }

        let Some(first_idx) = first_idx else {
            return Ok(Vec::new());
        };
        if self.track_access {
            self.entries[first_idx].touch(true);
            for &idx in &other_indices {
                self.entries[idx].touch(true);
            }
        }

        let Some(base) = self.entries[first_idx].value.as_zset() else {
            return Ok(Vec::new());
        };
        let others: SmallVec<[&SortedSet; 8]> = other_indices
            .iter()
            .filter_map(|&idx| self.entries[idx].value.as_zset())
            .collect();

        Ok(base
            .iter()
            .filter(|(member, _)| !others.iter().any(|ss| ss.score(member).is_some()))
            .map(|(member, score)| (member.to_owned(), score))
            .collect())
    }

    /// Returns members present in all of the given sorted sets, with scores summed.
    ///
    /// If any key is missing the result is empty; all keys are still checked
    /// for `WrongType`. Results are ordered by score then member name.
    pub fn zinter(&mut self, keys: &[String]) -> Result<Vec<(String, f64)>, WrongType> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        for key in keys {
            self.remove_if_expired(key);
        }

        let mut indices: SmallVec<[usize; 8]> = SmallVec::with_capacity(keys.len());
        let mut any_missing = false;
        for key in keys {
            match self.entries.get_full(key.as_str()) {
                None => any_missing = true,
                Some((idx, _, entry)) => {
                    if entry.value.as_zset().is_none() {
                        return Err(WrongType);
                    }
                    indices.push(idx);
                }
            }
        }
        if any_missing {
            return Ok(Vec::new());
        }
        if self.track_access {
            for &idx in &indices {
                self.entries[idx].touch(true);
            }
        }

        let sets: SmallVec<[&SortedSet; 8]> = indices
            .iter()
            .filter_map(|&idx| self.entries[idx].value.as_zset())
            .collect();
        let Some((min_pos, &smallest)) = sets.iter().enumerate().min_by_key(|(_, s)| s.len())
        else {
            return Ok(Vec::new());
        };

        let mut result = Vec::new();
        'outer: for (member, base_score) in smallest.iter() {
            let mut sum = base_score;
            for (i, other) in sets.iter().enumerate() {
                if i == min_pos {
                    continue;
                }
                let Some(score) = other.score(member) else {
                    continue 'outer;
                };
                sum += score;
            }
            result.push((member.to_owned(), normalize_score(sum)));
        }
        result.sort_by(|(am, as_), (bm, bs)| as_.total_cmp(bs).then_with(|| am.cmp(bm)));
        Ok(result)
    }

    /// Returns the union of all given sorted sets, with scores summed across keys.
    ///
    /// Missing keys contribute no members. All keys are checked for `WrongType`.
    /// Results are ordered by score then member name.
    pub fn zunion(&mut self, keys: &[String]) -> Result<Vec<(String, f64)>, WrongType> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        for key in keys {
            self.remove_if_expired(key);
        }

        let mut indices: SmallVec<[usize; 8]> = SmallVec::with_capacity(keys.len());
        for key in keys {
            if let Some((idx, _, entry)) = self.entries.get_full(key.as_str()) {
                if entry.value.as_zset().is_none() {
                    return Err(WrongType);
                }
                indices.push(idx);
            }
        }
        if indices.is_empty() {
            return Ok(Vec::new());
        }
        if self.track_access {
            for &idx in &indices {
                self.entries[idx].touch(true);
            }
        }

        let mut totals: AHashMap<&str, f64> = AHashMap::new();
        for &idx in &indices {
            if let Some(ss) = self.entries[idx].value.as_zset() {
                for (member, score) in ss.iter() {
                    *totals.entry(member).or_insert(0.0) += score;
                }
            }
        }

        let mut result: Vec<(String, f64)> = totals
            .into_iter()
            .map(|(member, score)| (member.to_owned(), normalize_score(score)))
            .collect();
        result.sort_by(|(am, as_), (bm, bs)| as_.total_cmp(bs).then_with(|| am.cmp(bm)));
        Ok(result)
    }

    /// Computes the diff of sorted sets and stores the result in `dest`.
    pub fn zdiffstore(
        &mut self,
        dest: &str,
        keys: &[String],
    ) -> Result<(usize, Vec<(f64, String)>), WriteError> {
        let members = self.zdiff(keys)?;
        self.zstore_result(dest, members)
    }

    /// Computes the intersection of sorted sets and stores the result in `dest`.
    pub fn zinterstore(
        &mut self,
        dest: &str,
        keys: &[String],
    ) -> Result<(usize, Vec<(f64, String)>), WriteError> {
        let members = self.zinter(keys)?;
        self.zstore_result(dest, members)
    }

    /// Computes the union of sorted sets and stores the result in `dest`.
    pub fn zunionstore(
        &mut self,
        dest: &str,
        keys: &[String],
    ) -> Result<(usize, Vec<(f64, String)>), WriteError> {
        let members = self.zunion(keys)?;
        self.zstore_result(dest, members)
    }

    /// Writes a computed sorted set result to `dest`, replacing any existing key.
    ///
    /// Normalizes any `NaN` scores to `0.0` (matching Redis) and returns the
    /// cardinality and stored `(score, member)` pairs for AOF persistence.
    fn zstore_result(
        &mut self,
        dest: &str,
        members: Vec<(String, f64)>,
    ) -> Result<(usize, Vec<(f64, String)>), WriteError> {
        let count = members.len();
        if count == 0 {
            self.store_result(dest, None)?;
            return Ok((0, Vec::new()));
        }

        let mut ss = SortedSet::default();
        let flags = ZAddFlags::default();
        let mut stored = Vec::with_capacity(count);
        for (member, score) in members {
            let score = normalize_score(score);
            ss.add_with_flags(&member, score, &flags);
            stored.push((score, member));
        }
        self.store_result(dest, Some(Value::SortedSet(Box::new(ss))))?;

        Ok((count, stored))
    }

    /// Returns random member(s) from a sorted set.
    ///
    /// - `count = None`: return one random member as a single string (no score)
    /// - `count > 0`: return up to count distinct members
    /// - `count < 0`: return `|count|` members, allowing duplicates
    /// - `count = Some(0)`: return empty (still type-checks the key)
    ///
    /// If `with_scores` is true and count is `Some`, returns `(member, Some(score))` pairs.
    /// When `count` is `None`, the score field is always `None`.
    pub fn zrandmember(
        &mut self,
        key: &str,
        count: Option<i64>,
        with_scores: bool,
    ) -> Result<Vec<(String, Option<f64>)>, WrongType> {
        match self.zrandmember_bounded(key, count, with_scores, usize::MAX) {
            Ok(v) => Ok(v),
            Err(RandomSampleError::WrongType) => Err(WrongType),
            Err(RandomSampleError::ReplyTooLarge) => Ok(Vec::new()),
        }
    }

    /// Like [`zrandmember`](Self::zrandmember), enforcing a `max_bytes` reply
    /// budget on negative-count (with-replacement) sampling.
    pub(crate) fn zrandmember_bounded(
        &mut self,
        key: &str,
        count: Option<i64>,
        with_scores: bool,
        max_bytes: usize,
    ) -> Result<Vec<(String, Option<f64>)>, RandomSampleError> {
        const ENTRY_OVERHEAD: usize = std::mem::size_of::<(String, Option<f64>)>();
        const SCORE_WIRE_ESTIMATE: usize = 16;

        let res = self.read_typed(key, Value::as_zset, |zset| {
            let len = zset.len();
            if len == 0 || count == Some(0) {
                return Ok(Vec::new());
            }

            let mut rng = rand::rng();
            match count {
                None => Ok(zset
                    .get_by_rank(rng.random_range(0..len))
                    .map(|(m, _)| (m.to_owned(), None))
                    .into_iter()
                    .collect()),
                Some(n) if n > 0 => {
                    let take = (n as usize).min(len);
                    Ok(rand::seq::index::sample(&mut rng, len, take)
                        .into_iter()
                        .filter_map(|idx| {
                            zset.get_by_rank(idx)
                                .map(|(m, s)| (m.to_owned(), with_scores.then_some(s)))
                        })
                        .collect())
                }
                Some(n) => {
                    let take = n.unsigned_abs() as usize;
                    let base_item = ENTRY_OVERHEAD.saturating_add(if with_scores {
                        SCORE_WIRE_ESTIMATE
                    } else {
                        0
                    });
                    if take.saturating_mul(base_item) > max_bytes {
                        return Err(RandomSampleError::ReplyTooLarge);
                    }
                    let mut out = Vec::with_capacity(take.min(4096));
                    let mut total_bytes = 0usize;
                    for _ in 0..take {
                        if let Some((m, s)) = zset.get_by_rank(rng.random_range(0..len)) {
                            let item_bytes = base_item.saturating_add(m.len());
                            total_bytes = total_bytes.saturating_add(item_bytes);
                            if total_bytes > max_bytes {
                                return Err(RandomSampleError::ReplyTooLarge);
                            }
                            out.push((m.to_owned(), with_scores.then_some(s)));
                        }
                    }
                    Ok(out)
                }
            }
        })?;
        match res {
            Some(inner) => inner,
            None => Ok(Vec::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyspace::{EvictionPolicy, SetCondition, SetResult, ShardConfig};
    use bytes::Bytes;

    #[test]
    fn zadd_creates_sorted_set() {
        let mut ks = Keyspace::new();
        let result = ks
            .zadd(
                "board",
                &[(100.0, "alice".into()), (200.0, "bob".into())],
                &ZAddFlags::default(),
            )
            .unwrap();
        assert_eq!(result.count, 2);
        assert_eq!(result.applied.len(), 2);
        assert_eq!(ks.value_type("board"), "zset");
    }

    #[test]
    fn zadd_updates_existing_score() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(100.0, "alice".into())], &ZAddFlags::default())
            .unwrap();
        // update score — default flags don't count updates
        let result = ks
            .zadd("z", &[(200.0, "alice".into())], &ZAddFlags::default())
            .unwrap();
        assert_eq!(result.count, 0);
        // score was updated, so applied should have the member
        assert_eq!(result.applied.len(), 1);
        assert_eq!(ks.zscore("z", "alice").unwrap(), Some(200.0));
    }

    #[test]
    fn zadd_ch_flag_counts_changes() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(100.0, "alice".into())], &ZAddFlags::default())
            .unwrap();
        let flags = ZAddFlags {
            ch: true,
            ..Default::default()
        };
        let result = ks
            .zadd(
                "z",
                &[(200.0, "alice".into()), (50.0, "bob".into())],
                &flags,
            )
            .unwrap();
        // 1 updated + 1 added = 2
        assert_eq!(result.count, 2);
        assert_eq!(result.applied.len(), 2);
    }

    #[test]
    fn zadd_nx_skips_existing() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(100.0, "alice".into())], &ZAddFlags::default())
            .unwrap();
        let flags = ZAddFlags {
            nx: true,
            ..Default::default()
        };
        let result = ks.zadd("z", &[(999.0, "alice".into())], &flags).unwrap();
        assert_eq!(result.count, 0);
        assert!(result.applied.is_empty());
        assert_eq!(ks.zscore("z", "alice").unwrap(), Some(100.0));
    }

    #[test]
    fn zadd_xx_skips_new() {
        let mut ks = Keyspace::new();
        let flags = ZAddFlags {
            xx: true,
            ..Default::default()
        };
        let result = ks.zadd("z", &[(100.0, "alice".into())], &flags).unwrap();
        assert_eq!(result.count, 0);
        assert!(result.applied.is_empty());
        // key should be cleaned up since nothing was added
        assert_eq!(ks.value_type("z"), "none");
    }

    #[test]
    fn zadd_gt_only_increases() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(100.0, "alice".into())], &ZAddFlags::default())
            .unwrap();
        let flags = ZAddFlags {
            gt: true,
            ..Default::default()
        };
        ks.zadd("z", &[(50.0, "alice".into())], &flags).unwrap();
        assert_eq!(ks.zscore("z", "alice").unwrap(), Some(100.0));
        ks.zadd("z", &[(200.0, "alice".into())], &flags).unwrap();
        assert_eq!(ks.zscore("z", "alice").unwrap(), Some(200.0));
    }

    #[test]
    fn zadd_lt_only_decreases() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(100.0, "alice".into())], &ZAddFlags::default())
            .unwrap();
        let flags = ZAddFlags {
            lt: true,
            ..Default::default()
        };
        ks.zadd("z", &[(200.0, "alice".into())], &flags).unwrap();
        assert_eq!(ks.zscore("z", "alice").unwrap(), Some(100.0));
        ks.zadd("z", &[(50.0, "alice".into())], &flags).unwrap();
        assert_eq!(ks.zscore("z", "alice").unwrap(), Some(50.0));
    }

    #[test]
    fn zrem_removes_members() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into()), (3.0, "c".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        let removed = ks
            .zrem("z", &["a".into(), "c".into(), "nonexistent".into()])
            .unwrap();
        assert_eq!(removed.len(), 2);
        assert!(removed.contains(&"a".to_owned()));
        assert!(removed.contains(&"c".to_owned()));
        assert_eq!(ks.zscore("z", "a").unwrap(), None);
        assert_eq!(ks.zscore("z", "b").unwrap(), Some(2.0));
    }

    #[test]
    fn zrem_auto_deletes_empty() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(1.0, "only".into())], &ZAddFlags::default())
            .unwrap();
        ks.zrem("z", &["only".into()]).unwrap();
        assert!(!ks.exists("z"));
        assert_eq!(ks.stats().key_count, 0);
    }

    #[test]
    fn zrem_missing_key() {
        let mut ks = Keyspace::new();
        assert!(ks.zrem("nope", &["a".into()]).unwrap().is_empty());
    }

    #[test]
    fn zscore_returns_score() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(42.5, "member".into())], &ZAddFlags::default())
            .unwrap();
        assert_eq!(ks.zscore("z", "member").unwrap(), Some(42.5));
        assert_eq!(ks.zscore("z", "missing").unwrap(), None);
    }

    #[test]
    fn zscore_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.zscore("nope", "m").unwrap(), None);
    }

    #[test]
    fn zrank_returns_rank() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[
                (300.0, "c".into()),
                (100.0, "a".into()),
                (200.0, "b".into()),
            ],
            &ZAddFlags::default(),
        )
        .unwrap();
        assert_eq!(ks.zrank("z", "a").unwrap(), Some(0));
        assert_eq!(ks.zrank("z", "b").unwrap(), Some(1));
        assert_eq!(ks.zrank("z", "c").unwrap(), Some(2));
        assert_eq!(ks.zrank("z", "d").unwrap(), None);
    }

    #[test]
    fn zrange_returns_range() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into()), (3.0, "c".into())],
            &ZAddFlags::default(),
        )
        .unwrap();

        let all = ks.zrange("z", 0, -1).unwrap();
        assert_eq!(
            all,
            vec![
                ("a".to_owned(), 1.0),
                ("b".to_owned(), 2.0),
                ("c".to_owned(), 3.0),
            ]
        );

        let middle = ks.zrange("z", 1, 1).unwrap();
        assert_eq!(middle, vec![("b".to_owned(), 2.0)]);

        let last_two = ks.zrange("z", -2, -1).unwrap();
        assert_eq!(last_two, vec![("b".to_owned(), 2.0), ("c".to_owned(), 3.0)]);
    }

    #[test]
    fn zrange_missing_key() {
        let mut ks = Keyspace::new();
        assert!(ks.zrange("nope", 0, -1).unwrap().is_empty());
    }

    #[test]
    fn zadd_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks
            .zadd("s", &[(1.0, "m".into())], &ZAddFlags::default())
            .is_err());
    }

    #[test]
    fn zrem_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.zrem("s", &["m".into()]).is_err());
    }

    #[test]
    fn zscore_on_list_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.rpush("l", &[Bytes::from("item")]).unwrap();
        assert!(ks.zscore("l", "m").is_err());
    }

    #[test]
    fn zrank_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.zrank("s", "m").is_err());
    }

    #[test]
    fn zrange_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.zrange("s", 0, -1).is_err());
    }

    #[test]
    fn sorted_set_memory_tracked() {
        let mut ks = Keyspace::new();
        let before = ks.stats().used_bytes;
        ks.zadd("z", &[(1.0, "alice".into())], &ZAddFlags::default())
            .unwrap();
        let after_add = ks.stats().used_bytes;
        assert!(after_add > before);

        ks.zadd("z", &[(2.0, "bob".into())], &ZAddFlags::default())
            .unwrap();
        let after_second = ks.stats().used_bytes;
        assert!(after_second > after_add);

        ks.zrem("z", &["alice".into()]).unwrap();
        let after_remove = ks.stats().used_bytes;
        assert!(after_remove < after_second);
    }

    #[test]
    fn zrem_returns_actually_removed_members() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        // "a" exists, "ghost" doesn't — only "a" should be in the result
        let removed = ks.zrem("z", &["a".into(), "ghost".into()]).unwrap();
        assert_eq!(removed, vec!["a".to_owned()]);
    }

    #[test]
    fn zcard_returns_count() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        assert_eq!(ks.zcard("z").unwrap(), 2);
    }

    #[test]
    fn zcard_missing_key_returns_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.zcard("missing").unwrap(), 0);
    }

    #[test]
    fn zcard_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.zcard("s").is_err());
    }

    // --- scan_sorted_set ---

    #[test]
    fn scan_zset_returns_all() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into()), (3.0, "c".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        let (cursor, members) = ks.scan_sorted_set("z", 0, 100, None).unwrap();
        assert_eq!(cursor, 0);
        assert_eq!(members.len(), 3);
        // sorted set iteration is score-ordered
        assert_eq!(members[0].0, "a");
        assert_eq!(members[2].0, "c");
    }

    #[test]
    fn scan_zset_missing_key() {
        let mut ks = Keyspace::new();
        let (cursor, members) = ks.scan_sorted_set("missing", 0, 10, None).unwrap();
        assert_eq!(cursor, 0);
        assert!(members.is_empty());
    }

    #[test]
    fn scan_zset_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set(
            "z".into(),
            Bytes::from("string"),
            None,
            SetCondition::Always,
        );
        assert!(ks.scan_sorted_set("z", 0, 10, None).is_err());
    }

    #[test]
    fn scan_zset_with_pattern() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[
                (1.0, "player:1".into()),
                (2.0, "player:2".into()),
                (3.0, "enemy:1".into()),
            ],
            &ZAddFlags::default(),
        )
        .unwrap();
        let (_, members) = ks.scan_sorted_set("z", 0, 100, Some("player:*")).unwrap();
        assert_eq!(members.len(), 2);
        assert!(members.iter().all(|(m, _)| m.starts_with("player:")));
    }

    #[test]
    fn scan_zset_pagination() {
        let mut ks = Keyspace::new();
        let items: Vec<(f64, String)> = (0..20).map(|i| (i as f64, format!("m{i}"))).collect();
        ks.zadd("z", &items, &ZAddFlags::default()).unwrap();

        let mut collected = Vec::new();
        let mut cursor = 0u64;
        loop {
            let (next, batch) = ks.scan_sorted_set("z", cursor, 5, None).unwrap();
            collected.extend(batch);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        assert_eq!(collected.len(), 20);
    }

    #[test]
    fn zadd_rejects_when_memory_full() {
        let config = ShardConfig {
            max_memory: Some(150),
            eviction_policy: EvictionPolicy::NoEviction,
            ..ShardConfig::default()
        };
        let mut ks = Keyspace::with_config(config);

        assert_eq!(
            ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
            SetResult::Ok
        );

        let result = ks.zadd("z", &[(1.0, "member".into())], &ZAddFlags::default());
        assert!(matches!(result, Err(ZAddError::OutOfMemory)));

        // original key should be untouched
        assert!(ks.exists("a"));
    }

    #[test]
    fn zdiff_returns_members_unique_to_first() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "a",
            &[(1.0, "x".into()), (2.0, "y".into()), (3.0, "z".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        ks.zadd(
            "b",
            &[(1.0, "y".into()), (1.0, "w".into())],
            &ZAddFlags::default(),
        )
        .unwrap();

        let keys = vec!["a".to_owned(), "b".to_owned()];
        let diff = ks.zdiff(&keys).unwrap();
        let members: Vec<&str> = diff.iter().map(|(m, _)| m.as_str()).collect();
        assert!(members.contains(&"x"));
        assert!(members.contains(&"z"));
        assert!(!members.contains(&"y"));
    }

    #[test]
    fn zdiff_with_missing_second_key_returns_all() {
        let mut ks = Keyspace::new();
        ks.zadd("a", &[(1.0, "x".into())], &ZAddFlags::default())
            .unwrap();
        let keys = vec!["a".to_owned(), "missing".to_owned()];
        let diff = ks.zdiff(&keys).unwrap();
        assert_eq!(diff.len(), 1);
        assert_eq!(diff[0].0, "x");
    }

    #[test]
    fn zinter_returns_common_members_with_summed_scores() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "a",
            &[(1.0, "x".into()), (2.0, "y".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        ks.zadd(
            "b",
            &[(3.0, "x".into()), (4.0, "z".into())],
            &ZAddFlags::default(),
        )
        .unwrap();

        let keys = vec!["a".to_owned(), "b".to_owned()];
        let inter = ks.zinter(&keys).unwrap();
        assert_eq!(inter.len(), 1);
        assert_eq!(inter[0].0, "x");
        assert!((inter[0].1 - 4.0).abs() < f64::EPSILON); // 1.0 + 3.0
    }

    #[test]
    fn zinter_empty_when_no_common_members() {
        let mut ks = Keyspace::new();
        ks.zadd("a", &[(1.0, "x".into())], &ZAddFlags::default())
            .unwrap();
        ks.zadd("b", &[(1.0, "y".into())], &ZAddFlags::default())
            .unwrap();
        let keys = vec!["a".to_owned(), "b".to_owned()];
        assert!(ks.zinter(&keys).unwrap().is_empty());
    }

    #[test]
    fn zincrby_refuses_a_score_that_overflows() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(f64::MAX, "m".into())], &ZAddFlags::default())
            .unwrap();
        assert_eq!(
            ks.zincrby("z", f64::MAX, "m"),
            Err(IncrFloatError::NanOrInfinity)
        );
        assert_eq!(ks.zscore("z", "m").unwrap(), Some(f64::MAX));
    }

    #[test]
    fn zunion_and_zinter_sort_nan_sums_without_panicking() {
        let mut ks = Keyspace::new();
        // every third member sums to inf + -inf = NaN, among ordinary scores
        let scores = |inf: f64| -> Vec<(f64, String)> {
            (0..200)
                .map(|i| {
                    (
                        if i % 3 == 0 {
                            inf
                        } else {
                            f64::from(i * 7919 % 211)
                        },
                        format!("m{i}"),
                    )
                })
                .collect()
        };
        let (pos, neg) = (scores(f64::INFINITY), scores(f64::NEG_INFINITY));
        ks.zadd("a", &pos, &ZAddFlags::default()).unwrap();
        ks.zadd("b", &neg, &ZAddFlags::default()).unwrap();
        let keys = vec!["a".to_owned(), "b".to_owned()];
        assert_eq!(ks.zunion(&keys).unwrap().len(), 200);
        assert_eq!(ks.zinter(&keys).unwrap().len(), 200);
    }

    #[test]
    fn zunion_combines_all_members_with_summed_scores() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "a",
            &[(1.0, "x".into()), (2.0, "y".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        ks.zadd(
            "b",
            &[(3.0, "x".into()), (4.0, "z".into())],
            &ZAddFlags::default(),
        )
        .unwrap();

        let keys = vec!["a".to_owned(), "b".to_owned()];
        let union = ks.zunion(&keys).unwrap();
        assert_eq!(union.len(), 3); // x, y, z
        let x = union.iter().find(|(m, _)| m == "x").unwrap();
        assert!((x.1 - 4.0).abs() < f64::EPSILON); // 1.0 + 3.0
    }

    #[test]
    fn zdiff_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("v"), None, SetCondition::Always);
        let keys = vec!["s".to_owned()];
        assert!(ks.zdiff(&keys).is_err());
    }

    // --- zrandmember ---

    #[test]
    fn zrandmember_no_count_returns_single_member() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into()), (3.0, "c".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        let result = ks.zrandmember("z", None, false).unwrap();
        assert_eq!(result.len(), 1);
        assert!(["a", "b", "c"].contains(&result[0].0.as_str()));
        // no count means no score
        assert!(result[0].1.is_none());
    }

    #[test]
    fn zrandmember_positive_count_distinct() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into()), (3.0, "c".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        let result = ks.zrandmember("z", Some(2), false).unwrap();
        assert_eq!(result.len(), 2);
        for (m, s) in &result {
            assert!(["a", "b", "c"].contains(&m.as_str()));
            assert!(s.is_none());
        }
        // distinct
        let unique: std::collections::HashSet<_> = result.iter().map(|(m, _)| m).collect();
        assert_eq!(unique.len(), 2);
    }

    #[test]
    fn zrandmember_positive_count_capped_at_set_size() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        let result = ks.zrandmember("z", Some(10), false).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn zrandmember_negative_count_allows_duplicates() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(1.0, "only".into())], &ZAddFlags::default())
            .unwrap();
        let result = ks.zrandmember("z", Some(-5), false).unwrap();
        assert_eq!(result.len(), 5);
        assert!(result.iter().all(|(m, _)| m == "only"));
    }

    #[test]
    fn zrandmember_with_scores() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "z",
            &[(1.0, "a".into()), (2.0, "b".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        let result = ks.zrandmember("z", Some(2), true).unwrap();
        assert_eq!(result.len(), 2);
        for (m, s) in &result {
            assert!(["a", "b"].contains(&m.as_str()));
            assert!(s.is_some());
        }
    }

    #[test]
    fn zrandmember_missing_key_returns_empty() {
        let mut ks = Keyspace::new();
        assert!(ks.zrandmember("missing", None, false).unwrap().is_empty());
        assert!(ks.zrandmember("missing", Some(5), true).unwrap().is_empty());
    }

    #[test]
    fn zrandmember_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.zrandmember("s", None, false).is_err());
    }

    // --- zdiffstore / zinterstore / zunionstore ---

    #[test]
    fn zdiffstore_basic() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "a",
            &[(1.0, "x".into()), (2.0, "y".into()), (3.0, "z".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        ks.zadd("b", &[(1.0, "y".into())], &ZAddFlags::default())
            .unwrap();

        let keys = vec!["a".to_owned(), "b".to_owned()];
        let (count, _stored) = ks.zdiffstore("dest", &keys).unwrap();
        assert_eq!(count, 2); // x, z

        // dest key should now hold a sorted set
        assert_eq!(ks.value_type("dest"), "zset");
        let members = ks.zrange("dest", 0, -1).unwrap();
        let names: Vec<&str> = members.iter().map(|(m, _)| m.as_str()).collect();
        assert!(names.contains(&"x"));
        assert!(names.contains(&"z"));
        assert!(!names.contains(&"y"));
    }

    #[test]
    fn zinterstore_basic() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "a",
            &[(1.0, "x".into()), (2.0, "y".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        ks.zadd(
            "b",
            &[(3.0, "x".into()), (4.0, "z".into())],
            &ZAddFlags::default(),
        )
        .unwrap();

        let keys = vec!["a".to_owned(), "b".to_owned()];
        let (count, _stored) = ks.zinterstore("dest", &keys).unwrap();
        assert_eq!(count, 1); // only x is in both

        let members = ks.zrange("dest", 0, -1).unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].0, "x");
        // score is summed: 1.0 + 3.0 = 4.0
        assert!((members[0].1 - 4.0).abs() < f64::EPSILON);
    }

    #[test]
    fn zunionstore_basic() {
        let mut ks = Keyspace::new();
        ks.zadd(
            "a",
            &[(1.0, "x".into()), (2.0, "y".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        ks.zadd(
            "b",
            &[(3.0, "x".into()), (4.0, "z".into())],
            &ZAddFlags::default(),
        )
        .unwrap();

        let keys = vec!["a".to_owned(), "b".to_owned()];
        let (count, _stored) = ks.zunionstore("dest", &keys).unwrap();
        assert_eq!(count, 3); // x, y, z

        let members = ks.zrange("dest", 0, -1).unwrap();
        assert_eq!(members.len(), 3);
        let x = members.iter().find(|(m, _)| m == "x").unwrap();
        // score is summed: 1.0 + 3.0 = 4.0
        assert!((x.1 - 4.0).abs() < f64::EPSILON);
    }

    #[test]
    fn zstore_overwrites_existing_dest() {
        let mut ks = Keyspace::new();
        ks.zadd("a", &[(1.0, "x".into())], &ZAddFlags::default())
            .unwrap();
        // put something at dest first
        ks.set(
            "dest".into(),
            Bytes::from("old"),
            None,
            SetCondition::Always,
        );

        let keys = vec!["a".to_owned()];
        let (count, _) = ks.zunionstore("dest", &keys).unwrap();
        assert_eq!(count, 1);
        assert_eq!(ks.value_type("dest"), "zset");
    }

    #[test]
    fn zstore_empty_result_removes_dest() {
        let mut ks = Keyspace::new();
        ks.zadd("a", &[(1.0, "x".into())], &ZAddFlags::default())
            .unwrap();
        ks.zadd("b", &[(1.0, "x".into())], &ZAddFlags::default())
            .unwrap();
        // intersection of disjoint sets is empty
        ks.zadd("dest", &[(5.0, "old".into())], &ZAddFlags::default())
            .unwrap();

        let keys = vec!["a".to_owned(), "b".to_owned()];
        // zdiff of a and b where b has all of a's members → empty
        let keys_diff = vec!["a".to_owned(), "b".to_owned()];
        let (count, _) = ks.zdiffstore("dest", &keys_diff).unwrap();
        assert_eq!(count, 0);
        // dest should be removed when result is empty
        assert_eq!(ks.value_type("dest"), "none");

        // also check zinterstore on disjoint sets
        ks.zadd("c", &[(1.0, "p".into())], &ZAddFlags::default())
            .unwrap();
        ks.zadd("d", &[(1.0, "q".into())], &ZAddFlags::default())
            .unwrap();
        ks.zadd("dest2", &[(5.0, "old".into())], &ZAddFlags::default())
            .unwrap();
        let keys_inter = vec!["c".to_owned(), "d".to_owned()];
        let (count2, _) = ks.zinterstore("dest2", &keys_inter).unwrap();
        assert_eq!(count2, 0);
        assert_eq!(ks.value_type("dest2"), "none");
        _ = keys;
    }

    #[test]
    fn zstore_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        let keys = vec!["s".to_owned()];
        assert!(ks.zunionstore("dest", &keys).is_err());
        assert!(ks.zinterstore("dest", &keys).is_err());
        assert!(ks.zdiffstore("dest", &keys).is_err());
    }

    #[test]
    fn zdiff_and_zinter_check_wrong_type_after_missing_key() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("v"), None, SetCondition::Always);
        let keys = vec!["missing".to_owned(), "str".to_owned()];
        assert!(ks.zdiff(&keys).is_err());
        assert!(ks.zinter(&keys).is_err());
    }

    #[test]
    fn zstore_normalizes_nan_sums_to_zero() {
        let mut ks = Keyspace::new();
        ks.zadd("a", &[(f64::INFINITY, "m".into())], &ZAddFlags::default())
            .unwrap();
        ks.zadd(
            "b",
            &[(f64::NEG_INFINITY, "m".into())],
            &ZAddFlags::default(),
        )
        .unwrap();
        let keys = vec!["a".to_owned(), "b".to_owned()];
        let (count, stored) = ks.zinterstore("dest", &keys).unwrap();
        assert_eq!(count, 1);
        assert_eq!(stored, vec![(0.0, "m".to_owned())]);
        assert_eq!(ks.zscore("dest", "m").unwrap(), Some(0.0));
    }

    #[test]
    fn zadd_xx_missing_and_zincrby_nan_do_not_oom() {
        let mut ks = Keyspace::new();
        ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always);
        let used = ks.stats().used_bytes;
        ks.update_memory_config(Some(used * 100 / 90 + 1), EvictionPolicy::NoEviction);

        let xx = ZAddFlags {
            xx: true,
            ..Default::default()
        };
        let res = ks.zadd("missing", &[(1.0, "m".into())], &xx).unwrap();
        assert_eq!(res.count, 0);

        assert_eq!(
            ks.zincrby("missing", f64::NAN, "m"),
            Err(IncrFloatError::NanOrInfinity)
        );
        assert_eq!(
            ks.zincrby("missing", f64::INFINITY, "m"),
            Err(IncrFloatError::NanOrInfinity)
        );
        assert!(ks.exists("a"));
    }

    #[test]
    fn zrandmember_zero_count_checks_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("v"), None, SetCondition::Always);
        assert!(ks.zrandmember("str", Some(0), false).is_err());
    }

    #[test]
    fn zadd_rejects_nan_and_allows_infinities() {
        let mut ks = Keyspace::new();
        assert_eq!(
            ks.zadd("z", &[(f64::NAN, "bad".into())], &ZAddFlags::default())
                .unwrap_err(),
            ZAddError::InvalidScore
        );
        assert!(!ks.exists("z"));

        let res = ks
            .zadd(
                "z",
                &[
                    (f64::NEG_INFINITY, "lo".into()),
                    (1.0, "mid".into()),
                    (f64::INFINITY, "hi".into()),
                ],
                &ZAddFlags::default(),
            )
            .unwrap();
        assert_eq!(res.count, 3);
        assert_eq!(ks.zscore("z", "lo").unwrap(), Some(f64::NEG_INFINITY));
        assert_eq!(ks.zscore("z", "hi").unwrap(), Some(f64::INFINITY));
    }

    #[test]
    fn zrandmember_bounded_rejects_oversized_negative_sample() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(1.0, "x".repeat(1024))], &ZAddFlags::default())
            .unwrap();
        assert_eq!(
            ks.zrandmember_bounded("z", Some(-100), false, 4096),
            Err(RandomSampleError::ReplyTooLarge)
        );
        assert_eq!(
            ks.zrandmember_bounded("z", Some(-2), false, 4096)
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn zmscore_and_lex_queries() {
        let mut ks = Keyspace::new();
        assert_eq!(
            ks.zmscore("missing", &["a".into(), "b".into()]).unwrap(),
            vec![None, None]
        );
        ks.zadd(
            "z",
            &[
                (0.0, "alpha".into()),
                (0.0, "bravo".into()),
                (0.0, "charlie".into()),
                (0.0, "delta".into()),
            ],
            &ZAddFlags::default(),
        )
        .unwrap();
        assert_eq!(
            ks.zmscore("z", &["alpha".into(), "missing".into(), "delta".into()])
                .unwrap(),
            vec![Some(0.0), None, Some(0.0)]
        );
        assert_eq!(
            ks.zrangebylex(
                "z",
                &LexBound::Inclusive("bravo".into()),
                &LexBound::Exclusive("delta".into()),
                0,
                None
            )
            .unwrap(),
            vec!["bravo".to_owned(), "charlie".to_owned()]
        );
        assert_eq!(
            ks.zlexcount("z", &LexBound::NegInf, &LexBound::Inclusive("c".into()))
                .unwrap(),
            2
        );

        ks.set("s".into(), Bytes::from("str"), None, SetCondition::Always);
        assert!(ks.zmscore("s", &["a".into()]).is_err());
        assert!(ks
            .zrangebylex("s", &LexBound::NegInf, &LexBound::PosInf, 0, None)
            .is_err());
        assert!(ks
            .zlexcount("s", &LexBound::NegInf, &LexBound::PosInf)
            .is_err());
    }
}
