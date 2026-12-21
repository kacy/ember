//! List operations: LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN, LINDEX, LSET,
//! LTRIM, LINSERT, LREM, LPOS, and LMOVE.

use bytes::Bytes;
use compact_str::CompactString;

use crate::memory;
use crate::time;
use crate::types::list::{InsertPosition, ListSide, ListValue};
use crate::types::{normalize_range, Value};

use super::{Entry, Keyspace, LsetError, WriteError, WrongType};

/// Resolves a signed index into a list position.
/// Negative indices count from the end (-1 = last element).
/// Returns `None` if the resolved index is out of bounds.
fn resolve_index(index: i64, len: usize) -> Option<usize> {
    let resolved = if index < 0 {
        (len as i64).checked_add(index)?
    } else {
        index
    };
    if resolved < 0 || resolved >= len as i64 {
        None
    } else {
        Some(resolved as usize)
    }
}

/// Outcome of [`Keyspace::pop_list_if`].
pub(crate) enum PopIfOutcome {
    /// Key is missing, expired, or holds an empty list.
    Empty,
    /// List has elements, but the caller declined to pop.
    Skipped,
    /// One element was popped from the list, alongside the key's prior
    /// monotonic expiry deadline (so a rolled-back pop on a 1-element list can
    /// restore the key's TTL too).
    Popped { data: Bytes, expires_at_ms: u64 },
}

fn empty_list() -> Value {
    Value::List(ListValue::default())
}

impl Keyspace {
    /// Pushes one or more values to the head (left) of a list.
    pub fn lpush(&mut self, key: &str, values: &[Bytes]) -> Result<usize, WriteError> {
        self.list_push(key, values, ListSide::Left)
    }

    /// Pushes one or more values to the head (left) of a list only if `key`
    /// already exists as a list. Returns `0` when the key does not exist.
    pub fn lpushx(&mut self, key: &str, values: &[Bytes]) -> Result<usize, WriteError> {
        self.list_push_existing(key, values, ListSide::Left)
    }

    /// Pushes one or more values to the tail (right) of a list.
    pub fn rpush(&mut self, key: &str, values: &[Bytes]) -> Result<usize, WriteError> {
        self.list_push(key, values, ListSide::Right)
    }

    /// Pushes one or more values to the tail (right) of a list only if `key`
    /// already exists as a list. Returns `0` when the key does not exist.
    pub fn rpushx(&mut self, key: &str, values: &[Bytes]) -> Result<usize, WriteError> {
        self.list_push_existing(key, values, ListSide::Right)
    }

    /// Pops a value from the head (left) of a list.
    pub fn lpop(&mut self, key: &str) -> Result<Option<Bytes>, WrongType> {
        self.list_pop(key, ListSide::Left)
    }

    /// Pops a value from the tail (right) of a list.
    pub fn rpop(&mut self, key: &str) -> Result<Option<Bytes>, WrongType> {
        self.list_pop(key, ListSide::Right)
    }

    /// Pops one element from `side` of the list at `key` only if `can_pop`
    /// returns `true`.
    ///
    /// Checks existence, expiry, type, and non-emptiness once before calling
    /// `can_pop`. Once `can_pop` returns `true`, the pop runs against the
    /// already-validated entry without re-checking expiry, eliminating any
    /// TOCTOU window between claiming a blocking waiter and popping.
    pub(crate) fn pop_list_if(
        &mut self,
        key: &str,
        side: ListSide,
        can_pop: impl FnOnce() -> bool,
    ) -> Result<PopIfOutcome, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(PopIfOutcome::Empty);
        };
        let Some(list) = self.entries[idx].value.as_list_mut() else {
            return Err(WrongType);
        };
        if list.is_empty() {
            return Ok(PopIfOutcome::Empty);
        }
        if !can_pop() {
            return Ok(PopIfOutcome::Skipped);
        }
        let track_access = self.track_access;
        let entry = &mut self.entries[idx];
        let old_size = entry.entry_size(key);
        let expires_at_ms = entry.expires_at_ms;
        let list = entry.value.as_list_mut().ok_or(WrongType)?;
        let Some(data) = list.pop(side) else {
            return Ok(PopIfOutcome::Empty);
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
        Ok(PopIfOutcome::Popped {
            data,
            expires_at_ms,
        })
    }

    /// Restores an element popped by `BLPOP`/`BRPOP` after an AOF write/flush
    /// failure, bypassing `max_memory` so rollback cannot fail with OOM.
    /// Re-creates the key (with its original `expires_at_ms`) if popping had
    /// auto-deleted a single-element list.
    pub(crate) fn rollback_list_pop(
        &mut self,
        key: &str,
        side: ListSide,
        value: Bytes,
        expires_at_ms: u64,
    ) {
        if let Some(idx) = self.entries.get_index_of(key) {
            let entry = &mut self.entries[idx];
            let old_size = entry.entry_size(key);
            if let Some(list) = entry.value.as_list_mut() {
                list.push(side, value);
                let new_size = entry.entry_size(key);
                self.memory.adjust(old_size, new_size);
                self.bump_version(key);
            }
            return;
        }
        let mut list = ListValue::default();
        list.push(side, value);
        let val = Value::List(list);
        self.memory.add(key, &val);
        self.track_expiry(key, false, expires_at_ms != time::NO_EXPIRY);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(val, expires_at_ms, self.track_access),
        );
        self.bump_version(key);
    }

    /// Pops up to `count` values from the head of a list.
    pub fn lpop_count(&mut self, key: &str, count: usize) -> Result<Option<Vec<Bytes>>, WrongType> {
        self.pop_count(key, count, ListSide::Left)
    }

    /// Pops up to `count` values from the tail of a list.
    pub fn rpop_count(&mut self, key: &str, count: usize) -> Result<Option<Vec<Bytes>>, WrongType> {
        self.pop_count(key, count, ListSide::Right)
    }

    /// Pops up to `count` elements from `side` in a single `edit` pass.
    /// Validates `WrongType` even when `count == 0`.
    fn pop_count(
        &mut self,
        key: &str,
        count: usize,
        side: ListSide,
    ) -> Result<Option<Vec<Bytes>>, WrongType> {
        let popped = self.edit(key, Value::as_list_mut, |list| {
            let n = count.min(list.len());
            let mut items = Vec::with_capacity(n);
            for _ in 0..n {
                if let Some(v) = list.pop(side) {
                    items.push(v);
                }
            }
            let changed = !items.is_empty();
            (items, changed)
        })?;
        Ok(popped.filter(|items| !items.is_empty()))
    }

    /// Returns a range of elements from a list by index.
    pub fn lrange(&mut self, key: &str, start: i64, stop: i64) -> Result<Vec<Bytes>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_list, |list| {
                let (s, e) = normalize_range(start, stop, list.len() as i64);
                if s > e {
                    return Vec::new();
                }
                list.iter()
                    .skip(s as usize)
                    .take((e - s + 1) as usize)
                    .cloned()
                    .collect()
            })?
            .unwrap_or_default())
    }

    /// Returns the length of a list, or 0 if the key doesn't exist.
    pub fn llen(&mut self, key: &str) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_list, ListValue::len)?
            .unwrap_or(0))
    }

    /// Returns the element at `index` in the list, or `None` if out of bounds.
    pub fn lindex(&mut self, key: &str, index: i64) -> Result<Option<Bytes>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_list, |list| {
                resolve_index(index, list.len()).and_then(|i| list.get(i).cloned())
            })?
            .flatten())
    }

    /// Sets the element at `index` to `value`.
    ///
    /// Checks existence, type, and index bounds before enforcing memory
    /// limits so invalid requests never trigger eviction.
    pub fn lset(&mut self, key: &str, index: i64, value: Bytes) -> Result<(), LsetError> {
        let Some(idx) = self.live_index(key) else {
            return Err(LsetError::NoSuchKey);
        };
        let Value::List(ref list) = self.entries[idx].value else {
            return Err(LsetError::WrongType);
        };
        let Some(pos) = resolve_index(index, list.len()) else {
            return Err(LsetError::IndexOutOfRange);
        };
        let old_len = list.get(pos).map_or(0, Bytes::len);

        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, value.len().saturating_sub(old_len)) {
            return Err(LsetError::OutOfMemory);
        }

        let idx = if self.evicted_total == evicted_before {
            idx
        } else {
            self.entries.get_index_of(key).ok_or(LsetError::NoSuchKey)?
        };
        let track_access = self.track_access;
        let entry = &mut self.entries[idx];
        let old_entry_size = entry.entry_size(key);
        let Value::List(ref mut list) = entry.value else {
            return Err(LsetError::WrongType);
        };
        list.set(pos, value);
        entry.touch(track_access);
        let new_entry_size = entry.entry_size(key);
        self.memory.adjust(old_entry_size, new_entry_size);
        self.bump_version(key);
        Ok(())
    }

    /// Trims a list to keep only elements in the range [start, stop].
    ///
    /// Supports negative indices. If the range is empty or inverted, the
    /// key is deleted. Missing keys are a no-op.
    pub fn ltrim(&mut self, key: &str, start: i64, stop: i64) -> Result<(), WrongType> {
        self.edit(key, Value::as_list_mut, |list| {
            let len = list.len();
            let (s, e) = normalize_range(start, stop, len as i64);
            let (s, e) = if s > e {
                (1, 0)
            } else {
                (s as usize, e as usize)
            };
            list.keep_range(s, e);
            ((), list.len() != len)
        })?;
        Ok(())
    }

    /// Inserts `value` before or after the first occurrence of `pivot`.
    ///
    /// Returns the new list length on success, `-1` if the pivot was not
    /// found, or `0` if the key doesn't exist.
    pub fn linsert(
        &mut self,
        key: &str,
        position: InsertPosition,
        pivot: &[u8],
        value: Bytes,
    ) -> Result<i64, WriteError> {
        let Some(idx) = self.live_index(key) else {
            return Ok(0);
        };
        let Value::List(ref list) = self.entries[idx].value else {
            return Err(WriteError::WrongType);
        };
        let Some(pos) = list.iter().position(|e| e.as_ref() == pivot) else {
            self.entries[idx].touch(self.track_access);
            return Ok(-1);
        };

        let increase = memory::VECDEQUE_ELEMENT_OVERHEAD.saturating_add(value.len());
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, increase) {
            return Err(WriteError::OutOfMemory);
        }

        let idx = if self.evicted_total == evicted_before {
            idx
        } else {
            self.entries
                .get_index_of(key)
                .ok_or(WriteError::WrongType)?
        };
        let track_access = self.track_access;
        let entry = &mut self.entries[idx];
        let old_size = entry.entry_size(key);
        let Value::List(ref mut list) = entry.value else {
            return Err(WriteError::WrongType);
        };
        let insert_idx = match position {
            InsertPosition::Before => pos,
            InsertPosition::After => pos + 1,
        };
        list.insert(insert_idx, value);
        let new_len = list.len() as i64;
        entry.touch(track_access);
        let new_size = entry.entry_size(key);
        self.memory.adjust(old_size, new_size);
        self.bump_version(key);
        Ok(new_len)
    }

    /// Removes elements equal to `value` from the list in O(N) time.
    ///
    /// - `count > 0`: remove first `count` matches from head
    /// - `count < 0`: remove last `|count|` matches from tail
    /// - `count == 0`: remove all matches
    pub fn lrem(&mut self, key: &str, count: i64, value: &[u8]) -> Result<usize, WrongType> {
        let removed = self.edit(key, Value::as_list_mut, |list| {
            let n = list.remove_matching(count, value);
            (n, n > 0)
        })?;
        Ok(removed.unwrap_or(0))
    }

    /// Finds the positions of elements matching `element` in the list.
    ///
    /// - `rank`: 1-based. Positive scans from head, negative from tail.
    /// - `count`: 0 returns all matches, N returns at most N.
    /// - `maxlen`: limits the scan to the first (or last) N entries.
    pub fn lpos(
        &mut self,
        key: &str,
        element: &[u8],
        rank: i64,
        count: usize,
        maxlen: usize,
    ) -> Result<Vec<i64>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_list, |list| {
                let len = list.len();
                let rank = if rank == 0 { 1 } else { rank };
                let skip = (rank.unsigned_abs() as usize).saturating_sub(1);

                let mut skipped = 0usize;
                let mut results = Vec::new();
                let mut visit = |i: usize| -> bool {
                    if list.get(i).is_some_and(|e| e.as_ref() == element) {
                        if skipped < skip {
                            skipped += 1;
                        } else {
                            results.push(i as i64);
                            if count > 0 && results.len() >= count {
                                return true;
                            }
                        }
                    }
                    false
                };

                if rank > 0 {
                    let limit = if maxlen == 0 { len } else { maxlen.min(len) };
                    for i in 0..limit {
                        if visit(i) {
                            break;
                        }
                    }
                } else {
                    let start = if maxlen == 0 {
                        0
                    } else {
                        len.saturating_sub(maxlen)
                    };
                    for i in (start..len).rev() {
                        if visit(i) {
                            break;
                        }
                    }
                }

                results
            })?
            .unwrap_or_default())
    }

    /// Internal push implementation shared by lpush/rpush.
    fn list_push(
        &mut self,
        key: &str,
        values: &[Bytes],
        side: ListSide,
    ) -> Result<usize, WriteError> {
        let increase: usize = values.iter().fold(0usize, |acc, v| {
            acc.saturating_add(memory::VECDEQUE_ELEMENT_OVERHEAD)
                .saturating_add(v.len())
        });
        self.edit_or_create(key, Value::as_list_mut, empty_list, increase, |list| {
            for value in values {
                list.push(side, value.clone());
            }
            (list.len(), !values.is_empty())
        })
    }

    /// Internal push implementation shared by lpushx/rpushx.
    fn list_push_existing(
        &mut self,
        key: &str,
        values: &[Bytes],
        side: ListSide,
    ) -> Result<usize, WriteError> {
        let Some(idx) = self.live_index(key) else {
            return Ok(0);
        };
        if self.entries[idx].value.as_list().is_none() {
            return Err(WriteError::WrongType);
        }
        if values.is_empty() {
            return Ok(self.entries[idx].value.as_list().map_or(0, ListValue::len));
        }
        let increase: usize = values.iter().fold(0usize, |acc, v| {
            acc.saturating_add(memory::VECDEQUE_ELEMENT_OVERHEAD)
                .saturating_add(v.len())
        });
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, increase) {
            return Err(WriteError::OutOfMemory);
        }
        let idx = if self.evicted_total == evicted_before {
            idx
        } else {
            let Some(i) = self.entries.get_index_of(key) else {
                return Ok(0);
            };
            i
        };
        let track_access = self.track_access;
        let entry = &mut self.entries[idx];
        let old_size = entry.entry_size(key);
        let list = entry.value.as_list_mut().ok_or(WriteError::WrongType)?;
        for value in values {
            list.push(side, value.clone());
        }
        let new_len = list.len();
        entry.touch(track_access);
        let new_size = entry.entry_size(key);
        self.memory.adjust(old_size, new_size);
        self.bump_version(key);
        Ok(new_len)
    }

    /// Atomically pops a value from `source` and pushes it to `destination`.
    ///
    /// Source and destination may be the same key (rotate). Returns `Ok(None)`
    /// if the source list is missing.
    pub fn lmove(
        &mut self,
        source: &str,
        destination: &str,
        src_side: ListSide,
        dst_side: ListSide,
    ) -> Result<Option<Bytes>, WriteError> {
        let Some(src_idx) = self.live_index(source) else {
            return Ok(None);
        };
        if !matches!(self.entries[src_idx].value, Value::List(_)) {
            return Err(WriteError::WrongType);
        }

        // A rotation within one list moves the element in place, preserving
        // the key and its TTL even for a single-element list.
        if source == destination {
            let moved = self.edit(source, Value::as_list_mut, |list| {
                let value = list.pop(src_side);
                if let Some(ref value) = value {
                    list.push(dst_side, value.clone());
                }
                let moved = value.is_some();
                (value, moved)
            })?;
            return Ok(moved.flatten());
        }

        let dest_is_new = match self.live_index(destination) {
            None => true,
            Some(idx) if matches!(self.entries[idx].value, Value::List(_)) => false,
            Some(_) => return Err(WriteError::WrongType),
        };

        // The element only moves, so the write adds at most a new destination
        // key. Reserve room before popping while protecting both keys.
        let increase = if dest_is_new {
            memory::entry_size(destination, &empty_list())
        } else {
            0
        };
        if !self.enforce_memory_limit_for(&[source, destination], increase) {
            return Err(WriteError::OutOfMemory);
        }

        let popped = self.list_pop(source, src_side).map_err(WriteError::from)?;
        let Some(value) = popped else {
            return Ok(None);
        };
        self.list_push(destination, std::slice::from_ref(&value), dst_side)?;
        Ok(Some(value))
    }

    /// Internal pop implementation shared by lpop/rpop.
    fn list_pop(&mut self, key: &str, side: ListSide) -> Result<Option<Bytes>, WrongType> {
        let popped = self.edit(key, Value::as_list_mut, |list| {
            let popped = list.pop(side);
            let changed = popped.is_some();
            (popped, changed)
        })?;
        Ok(popped.flatten())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use crate::keyspace::{
        EvictionPolicy, InsertPosition, Keyspace, ListSide, LsetError, SetCondition, SetResult,
        ShardConfig, WriteError,
    };

    #[test]
    fn lpush_creates_list() {
        let mut ks = Keyspace::new();
        let len = ks
            .lpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        assert_eq!(len, 2);
        // lpush pushes each to front, so order is b, a
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(items, vec![Bytes::from("b"), Bytes::from("a")]);
    }

    #[test]
    fn rpush_creates_list() {
        let mut ks = Keyspace::new();
        let len = ks
            .rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        assert_eq!(len, 2);
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(items, vec![Bytes::from("a"), Bytes::from("b")]);
    }

    #[test]
    fn push_to_existing_list() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a")]).unwrap();
        let len = ks.rpush("list", &[Bytes::from("b")]).unwrap();
        assert_eq!(len, 2);
    }

    #[test]
    fn lpop_returns_front() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        assert_eq!(ks.lpop("list").unwrap(), Some(Bytes::from("a")));
        assert_eq!(ks.lpop("list").unwrap(), Some(Bytes::from("b")));
        assert_eq!(ks.lpop("list").unwrap(), None); // empty, key deleted
    }

    #[test]
    fn rpop_returns_back() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        assert_eq!(ks.rpop("list").unwrap(), Some(Bytes::from("b")));
    }

    #[test]
    fn pop_from_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.lpop("nope").unwrap(), None);
        assert_eq!(ks.rpop("nope").unwrap(), None);
    }

    #[test]
    fn empty_list_auto_deletes_key() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("only")]).unwrap();
        ks.lpop("list").unwrap();
        assert!(!ks.exists("list"));
        assert_eq!(ks.stats().key_count, 0);
        assert_eq!(ks.stats().used_bytes, 0);
    }

    #[test]
    fn lrange_negative_indices() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")],
        )
        .unwrap();
        // -2 to -1 => last two elements
        let items = ks.lrange("list", -2, -1).unwrap();
        assert_eq!(items, vec![Bytes::from("b"), Bytes::from("c")]);
    }

    #[test]
    fn lrange_out_of_bounds_clamps() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        let items = ks.lrange("list", -100, 100).unwrap();
        assert_eq!(items, vec![Bytes::from("a"), Bytes::from("b")]);
    }

    #[test]
    fn lrange_missing_key_returns_empty() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.lrange("nope", 0, -1).unwrap(), Vec::<Bytes>::new());
    }

    #[test]
    fn llen_returns_length() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.llen("nope").unwrap(), 0);
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        assert_eq!(ks.llen("list").unwrap(), 2);
    }

    #[test]
    fn list_memory_tracked_on_push_pop() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("hello")]).unwrap();
        let after_push = ks.stats().used_bytes;
        assert!(after_push > 0);

        ks.rpush("list", &[Bytes::from("world")]).unwrap();
        let after_second = ks.stats().used_bytes;
        assert!(after_second > after_push);

        ks.lpop("list").unwrap();
        let after_pop = ks.stats().used_bytes;
        assert!(after_pop < after_second);
    }

    #[test]
    fn lpush_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.lpush("s", &[Bytes::from("nope")]).is_err());
    }

    #[test]
    fn lrange_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.lrange("s", 0, -1).is_err());
    }

    #[test]
    fn llen_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.llen("s").is_err());
    }

    #[test]
    fn lpush_rejects_when_memory_full() {
        let config = ShardConfig {
            max_memory: Some(150),
            eviction_policy: EvictionPolicy::NoEviction,
            ..ShardConfig::default()
        };
        let mut ks = Keyspace::with_config(config);

        // first key eats up most of the budget
        assert_eq!(
            ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
            SetResult::Ok
        );

        // lpush should be rejected — not enough room
        let result = ks.lpush("list", &[Bytes::from("big-value-here")]);
        assert_eq!(result, Err(WriteError::OutOfMemory));

        // original key should be untouched
        assert!(ks.exists("a"));
    }

    #[test]
    fn rpush_rejects_when_memory_full() {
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

        let result = ks.rpush("list", &[Bytes::from("big-value-here")]);
        assert_eq!(result, Err(WriteError::OutOfMemory));
    }

    #[test]
    fn lpush_evicts_under_lru_policy() {
        // "a" entry = 1 + 3 + 128 = 132 bytes.
        // list entry = 4 + 24 + (4 + 32) + 128 = 192 bytes.
        // effective limit = 250 * 90 / 100 = 225. fits one entry but not both,
        // so lpush should evict "a" to make room for the list.
        let config = ShardConfig {
            max_memory: Some(250),
            eviction_policy: EvictionPolicy::AllKeysLru,
            ..ShardConfig::default()
        };
        let mut ks = Keyspace::with_config(config);

        assert_eq!(
            ks.set("a".into(), Bytes::from("val"), None, SetCondition::Always),
            SetResult::Ok
        );

        // should evict "a" to make room for the list
        assert!(ks.lpush("list", &[Bytes::from("item")]).is_ok());
        assert!(!ks.exists("a"));
    }

    #[test]
    fn list_auto_deleted_when_empty() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        assert_eq!(ks.len(), 1);

        // pop all elements
        let _ = ks.lpop("list");
        let _ = ks.lpop("list");

        // list should be auto-deleted
        assert_eq!(ks.len(), 0);
        assert!(!ks.exists("list"));
    }

    #[test]
    fn lrange_inverted_start_stop_returns_empty() {
        let mut ks = Keyspace::new();
        ks.lpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")],
        )
        .unwrap();

        // start > stop with positive indices
        let result = ks.lrange("list", 2, 0).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn lrange_large_stop_clamps_to_len() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();

        // large indices should clamp to list bounds
        let result = ks.lrange("list", 0, 1000).unwrap();
        assert_eq!(result.len(), 2);
    }

    // --- lindex ---

    #[test]
    fn lindex_returns_element() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")],
        )
        .unwrap();
        assert_eq!(ks.lindex("list", 0).unwrap(), Some(Bytes::from("a")));
        assert_eq!(ks.lindex("list", 2).unwrap(), Some(Bytes::from("c")));
    }

    #[test]
    fn lindex_negative() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")],
        )
        .unwrap();
        assert_eq!(ks.lindex("list", -1).unwrap(), Some(Bytes::from("c")));
        assert_eq!(ks.lindex("list", -3).unwrap(), Some(Bytes::from("a")));
    }

    #[test]
    fn lindex_out_of_bounds() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a")]).unwrap();
        assert_eq!(ks.lindex("list", 1).unwrap(), None);
        assert_eq!(ks.lindex("list", -2).unwrap(), None);
        assert_eq!(ks.lindex("list", 100).unwrap(), None);
    }

    #[test]
    fn lindex_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.lindex("nope", 0).unwrap(), None);
    }

    #[test]
    fn lindex_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.lindex("s", 0).is_err());
    }

    // --- lset ---

    #[test]
    fn lset_replaces_element() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")],
        )
        .unwrap();
        ks.lset("list", 1, Bytes::from("B")).unwrap();
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(
            items,
            vec![Bytes::from("a"), Bytes::from("B"), Bytes::from("c")]
        );
    }

    #[test]
    fn lset_negative_index() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        ks.lset("list", -1, Bytes::from("B")).unwrap();
        assert_eq!(ks.lindex("list", 1).unwrap(), Some(Bytes::from("B")));
    }

    #[test]
    fn lset_out_of_range() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a")]).unwrap();
        assert_eq!(
            ks.lset("list", 5, Bytes::from("x")),
            Err(LsetError::IndexOutOfRange)
        );
    }

    #[test]
    fn lset_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(
            ks.lset("nope", 0, Bytes::from("x")),
            Err(LsetError::NoSuchKey)
        );
    }

    #[test]
    fn lset_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert_eq!(ks.lset("s", 0, Bytes::from("x")), Err(LsetError::WrongType));
    }

    #[test]
    fn lset_tracks_memory() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("short")]).unwrap();
        let before = ks.stats().used_bytes;
        ks.lset("list", 0, Bytes::from("a much longer value"))
            .unwrap();
        let after = ks.stats().used_bytes;
        assert!(after > before);
    }

    // --- ltrim ---

    #[test]
    fn ltrim_keeps_range() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("c"),
                Bytes::from("d"),
            ],
        )
        .unwrap();
        ks.ltrim("list", 1, 2).unwrap();
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(items, vec![Bytes::from("b"), Bytes::from("c")]);
    }

    #[test]
    fn ltrim_negative_indices() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")],
        )
        .unwrap();
        ks.ltrim("list", -2, -1).unwrap();
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(items, vec![Bytes::from("b"), Bytes::from("c")]);
    }

    #[test]
    fn ltrim_inverted_range_deletes() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        ks.ltrim("list", 2, 0).unwrap();
        assert!(!ks.exists("list"));
        assert_eq!(ks.stats().key_count, 0);
    }

    #[test]
    fn ltrim_out_of_bounds_clamps() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        ks.ltrim("list", -100, 100).unwrap();
        assert_eq!(ks.llen("list").unwrap(), 2);
    }

    #[test]
    fn ltrim_missing_key_noop() {
        let mut ks = Keyspace::new();
        ks.ltrim("nope", 0, 1).unwrap();
    }

    #[test]
    fn ltrim_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.ltrim("s", 0, 1).is_err());
    }

    #[test]
    fn ltrim_tracks_memory() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("c"),
                Bytes::from("d"),
            ],
        )
        .unwrap();
        let before = ks.stats().used_bytes;
        ks.ltrim("list", 0, 0).unwrap(); // keep only first element
        let after = ks.stats().used_bytes;
        assert!(after < before);
    }

    // --- linsert ---

    #[test]
    fn linsert_before() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("c")])
            .unwrap();
        let len = ks
            .linsert("list", InsertPosition::Before, b"c", Bytes::from("b"))
            .unwrap();
        assert_eq!(len, 3);
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(
            items,
            vec![Bytes::from("a"), Bytes::from("b"), Bytes::from("c")]
        );
    }

    #[test]
    fn linsert_after() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("c")])
            .unwrap();
        let len = ks
            .linsert("list", InsertPosition::After, b"a", Bytes::from("b"))
            .unwrap();
        assert_eq!(len, 3);
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(
            items,
            vec![Bytes::from("a"), Bytes::from("b"), Bytes::from("c")]
        );
    }

    #[test]
    fn linsert_pivot_not_found() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a")]).unwrap();
        assert_eq!(
            ks.linsert("list", InsertPosition::Before, b"missing", Bytes::from("x"))
                .unwrap(),
            -1
        );
    }

    #[test]
    fn linsert_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(
            ks.linsert("nope", InsertPosition::Before, b"a", Bytes::from("x"))
                .unwrap(),
            0
        );
    }

    #[test]
    fn linsert_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks
            .linsert("s", InsertPosition::Before, b"a", Bytes::from("x"))
            .is_err());
    }

    // --- lrem ---

    #[test]
    fn lrem_positive_count_from_head() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("a"),
                Bytes::from("c"),
                Bytes::from("a"),
            ],
        )
        .unwrap();
        let removed = ks.lrem("list", 2, b"a").unwrap();
        assert_eq!(removed, 2);
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(
            items,
            vec![Bytes::from("b"), Bytes::from("c"), Bytes::from("a")]
        );
    }

    #[test]
    fn lrem_negative_count_from_tail() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("a"),
                Bytes::from("c"),
                Bytes::from("a"),
            ],
        )
        .unwrap();
        let removed = ks.lrem("list", -2, b"a").unwrap();
        assert_eq!(removed, 2);
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(
            items,
            vec![Bytes::from("a"), Bytes::from("b"), Bytes::from("c")]
        );
    }

    #[test]
    fn lrem_zero_removes_all() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("a")],
        )
        .unwrap();
        let removed = ks.lrem("list", 0, b"a").unwrap();
        assert_eq!(removed, 2);
        let items = ks.lrange("list", 0, -1).unwrap();
        assert_eq!(items, vec![Bytes::from("b")]);
    }

    #[test]
    fn lrem_no_matches() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        assert_eq!(ks.lrem("list", 0, b"x").unwrap(), 0);
    }

    #[test]
    fn lrem_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.lrem("nope", 0, b"x").unwrap(), 0);
    }

    #[test]
    fn lrem_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.lrem("s", 0, b"x").is_err());
    }

    #[test]
    fn lrem_empties_list_deletes_key() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a"), Bytes::from("a")])
            .unwrap();
        ks.lrem("list", 0, b"a").unwrap();
        assert!(!ks.exists("list"));
        assert_eq!(ks.stats().key_count, 0);
        assert_eq!(ks.stats().used_bytes, 0);
    }

    // --- lpos ---

    #[test]
    fn lpos_finds_first_match() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("a")],
        )
        .unwrap();
        let result = ks.lpos("list", b"a", 1, 1, 0).unwrap();
        assert_eq!(result, vec![0]);
    }

    #[test]
    fn lpos_with_count_all() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("a"),
                Bytes::from("c"),
                Bytes::from("a"),
            ],
        )
        .unwrap();
        let result = ks.lpos("list", b"a", 1, 0, 0).unwrap();
        assert_eq!(result, vec![0, 2, 4]);
    }

    #[test]
    fn lpos_with_rank() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("a")],
        )
        .unwrap();
        // rank 2 = second match from head
        let result = ks.lpos("list", b"a", 2, 1, 0).unwrap();
        assert_eq!(result, vec![2]);
    }

    #[test]
    fn lpos_negative_rank() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("a")],
        )
        .unwrap();
        // rank -1 = last match
        let result = ks.lpos("list", b"a", -1, 1, 0).unwrap();
        assert_eq!(result, vec![2]);
    }

    #[test]
    fn lpos_with_maxlen() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "list",
            &[
                Bytes::from("b"),
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("a"),
            ],
        )
        .unwrap();
        // maxlen=2: only scan first 2 elements
        let result = ks.lpos("list", b"a", 1, 0, 2).unwrap();
        assert_eq!(result, vec![1]);
    }

    #[test]
    fn lpos_no_match() {
        let mut ks = Keyspace::new();
        ks.rpush("list", &[Bytes::from("a")]).unwrap();
        let result = ks.lpos("list", b"x", 1, 1, 0).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn lpos_missing_key() {
        let mut ks = Keyspace::new();
        let result = ks.lpos("nope", b"a", 1, 1, 0).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn lpos_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.lpos("s", b"a", 1, 1, 0).is_err());
    }

    #[test]
    fn lmove_left_to_right() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "src",
            &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")],
        )
        .unwrap();
        let moved = ks
            .lmove("src", "dst", ListSide::Left, ListSide::Right)
            .unwrap();
        assert_eq!(moved, Some(Bytes::from("a")));
        // src should now be [b, c]
        assert_eq!(
            ks.lrange("src", 0, -1).unwrap(),
            vec![Bytes::from("b"), Bytes::from("c")]
        );
        // dst should be [a]
        assert_eq!(ks.lrange("dst", 0, -1).unwrap(), vec![Bytes::from("a")]);
    }

    #[test]
    fn lmove_rotate_same_key() {
        let mut ks = Keyspace::new();
        ks.rpush("q", &[Bytes::from("1"), Bytes::from("2"), Bytes::from("3")])
            .unwrap();
        // rotate: pop from left, push to right
        let moved = ks.lmove("q", "q", ListSide::Left, ListSide::Right).unwrap();
        assert_eq!(moved, Some(Bytes::from("1")));
        let items = ks.lrange("q", 0, -1).unwrap();
        assert_eq!(
            items,
            vec![Bytes::from("2"), Bytes::from("3"), Bytes::from("1")]
        );
    }

    #[test]
    fn lmove_missing_source() {
        let mut ks = Keyspace::new();
        let moved = ks
            .lmove("missing", "dst", ListSide::Left, ListSide::Left)
            .unwrap();
        assert_eq!(moved, None);
        assert!(!ks.exists("dst"));
    }

    #[test]
    fn lmove_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("hello"), None, SetCondition::Always);
        assert!(ks
            .lmove("s", "dst", ListSide::Left, ListSide::Left)
            .is_err());
    }

    #[test]
    fn lpop_count_pops_multiple_from_head() {
        let mut ks = Keyspace::new();
        ks.rpush(
            "l",
            &[
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("c"),
                Bytes::from("d"),
            ],
        )
        .unwrap();
        let result = ks.lpop_count("l", 3).unwrap();
        assert_eq!(
            result,
            Some(vec![Bytes::from("a"), Bytes::from("b"), Bytes::from("c")])
        );
        // one item left
        assert_eq!(ks.llen("l").unwrap(), 1);
    }

    #[test]
    fn rpop_count_pops_multiple_from_tail() {
        let mut ks = Keyspace::new();
        ks.rpush("l", &[Bytes::from("a"), Bytes::from("b"), Bytes::from("c")])
            .unwrap();
        let result = ks.rpop_count("l", 2).unwrap();
        assert_eq!(result, Some(vec![Bytes::from("c"), Bytes::from("b")]));
        assert_eq!(ks.llen("l").unwrap(), 1);
    }

    #[test]
    fn lpop_count_missing_key_returns_none() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.lpop_count("missing", 5).unwrap(), None);
    }

    #[test]
    fn lpop_count_capped_at_list_size() {
        let mut ks = Keyspace::new();
        ks.rpush("l", &[Bytes::from("x"), Bytes::from("y")])
            .unwrap();
        // request more than available
        let result = ks.lpop_count("l", 10).unwrap();
        assert_eq!(result, Some(vec![Bytes::from("x"), Bytes::from("y")]));
        // key deleted after emptied
        assert!(!ks.exists("l"));
    }

    #[test]
    fn pop_count_accepts_counts_far_beyond_list_size() {
        let mut ks = Keyspace::new();
        ks.rpush("l", &[Bytes::from("x"), Bytes::from("y")])
            .unwrap();
        assert_eq!(
            ks.lpop_count("l", usize::MAX).unwrap(),
            Some(vec![Bytes::from("x"), Bytes::from("y")])
        );
        ks.rpush("l", &[Bytes::from("z")]).unwrap();
        assert_eq!(
            ks.rpop_count("l", usize::MAX).unwrap(),
            Some(vec![Bytes::from("z")])
        );
    }

    #[test]
    fn push_under_lru_never_evicts_the_target_list() {
        // with one list and allkeys-lru, eviction's only candidate is the
        // list being pushed to. the push must fail with OOM instead.
        let config = ShardConfig {
            max_memory: Some(2048),
            eviction_policy: EvictionPolicy::AllKeysLru,
            ..ShardConfig::default()
        };
        let mut ks = Keyspace::with_config(config);
        let value = Bytes::from(vec![b'x'; 64]);
        let mut pushed = 0;
        while ks.rpush("q", std::slice::from_ref(&value)).is_ok() {
            pushed += 1;
            assert!(pushed < 1000, "memory limit never reached");
        }
        assert_eq!(ks.llen("q").unwrap(), pushed);
    }

    #[test]
    fn lmove_that_runs_out_of_memory_keeps_the_element() {
        let mut ks = Keyspace::new();
        ks.rpush("src", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap();
        // room for the existing list, but not for a new destination key
        let used = ks.stats().used_bytes;
        ks.update_memory_config(Some(used * 100 / 90 + 1), EvictionPolicy::NoEviction);

        let result = ks.lmove("src", "dst", ListSide::Left, ListSide::Right);
        assert!(matches!(result, Err(WriteError::OutOfMemory)));
        assert_eq!(
            ks.lrange("src", 0, -1).unwrap(),
            vec![Bytes::from("a"), Bytes::from("b")]
        );
        assert!(!ks.exists("dst"));
    }

    #[test]
    fn lpop_count_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("hello"), None, SetCondition::Always);
        assert!(ks.lpop_count("s", 1).is_err());
        assert!(ks.lpop_count("s", 0).is_err());
    }

    #[test]
    fn lpushx_and_rpushx_behavior() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.lpushx("missing", &[Bytes::from("a")]).unwrap(), 0);
        assert_eq!(ks.rpushx("missing", &[Bytes::from("a")]).unwrap(), 0);
        assert!(!ks.exists("missing"));

        ks.set("s".into(), Bytes::from("str"), None, SetCondition::Always);
        assert_eq!(
            ks.lpushx("s", &[Bytes::from("a")]),
            Err(WriteError::WrongType)
        );
        assert_eq!(
            ks.rpushx("s", &[Bytes::from("a")]),
            Err(WriteError::WrongType)
        );

        ks.rpush("l", &[Bytes::from("m")]).unwrap();
        assert_eq!(
            ks.lpushx("l", &[Bytes::from("b"), Bytes::from("a")])
                .unwrap(),
            3
        );
        assert_eq!(
            ks.rpushx("l", &[Bytes::from("c"), Bytes::from("d")])
                .unwrap(),
            5
        );
        assert_eq!(
            ks.lrange("l", 0, -1).unwrap(),
            vec![
                Bytes::from("a"),
                Bytes::from("b"),
                Bytes::from("m"),
                Bytes::from("c"),
                Bytes::from("d")
            ]
        );
    }
}
