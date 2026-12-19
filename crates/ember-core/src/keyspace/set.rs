//! Set operations on [`Keyspace`].

use ahash::AHashSet;
use rand::Rng;
use smallvec::SmallVec;

use crate::glob::glob_match;
use crate::memory;
use crate::types::{SetValue, Value};

use super::{Keyspace, RandomSampleError, WriteError, WrongType};

fn empty_set() -> Value {
    Value::Set(Box::default())
}

impl Keyspace {
    /// Adds one or more members to a set.
    ///
    /// Creates the set if the key doesn't exist. Returns the number of
    /// new members added (existing members don't count).
    pub fn sadd(&mut self, key: &str, members: &[String]) -> Result<usize, WriteError> {
        if members.is_empty() {
            return Ok(0);
        }
        let increase = members
            .iter()
            .map(|m| m.len() + memory::HASHSET_MEMBER_OVERHEAD)
            .sum();
        self.edit_or_create(key, Value::as_set_mut, empty_set, increase, |set| {
            let added = members.iter().filter(|m| set.insert((*m).clone())).count();
            (added, added > 0)
        })
    }

    /// Removes one or more members from a set.
    ///
    /// Returns the number of members that were actually removed.
    pub fn srem(&mut self, key: &str, members: &[String]) -> Result<usize, WrongType> {
        let removed = self.edit(key, Value::as_set_mut, |set| {
            let removed = members.iter().filter(|m| set.remove(m)).count();
            (removed, removed > 0)
        })?;
        Ok(removed.unwrap_or(0))
    }

    /// Returns all members of a set.
    pub fn smembers(&mut self, key: &str) -> Result<Vec<String>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_set, |set| set.iter().cloned().collect())?
            .unwrap_or_default())
    }

    /// Checks if a member exists in a set.
    pub fn sismember(&mut self, key: &str, member: &str) -> Result<bool, WrongType> {
        Ok(self
            .read_typed(key, Value::as_set, |set| set.contains(member))?
            .unwrap_or(false))
    }

    /// Incrementally iterates members of a set.
    ///
    /// Walks backward from the end of the `IndexSet` (matching `SCAN`) so
    /// concurrent `SREM` (`swap_remove`) never skips an unvisited member.
    /// A returned cursor of `0` means the iteration is complete. Pattern
    /// matching (`MATCH`) filters on member names.
    pub fn scan_set(
        &mut self,
        key: &str,
        cursor: u64,
        count: usize,
        pattern: Option<&str>,
    ) -> Result<(u64, Vec<String>), WrongType> {
        Ok(self
            .read_typed(key, Value::as_set, |set| {
                let target = if count == 0 { 10 } else { count };
                let len = set.len();
                let mut position = match cursor {
                    0 => len,
                    c => usize::try_from(c).map_or(len, |c| c.min(len)),
                };
                let mut result = Vec::with_capacity(target.min(position));
                while position > 0 && result.len() < target {
                    position -= 1;
                    let Some(member) = set.get_index(position) else {
                        break;
                    };
                    if pattern.is_none_or(|pat| glob_match(pat, member)) {
                        result.push(member.clone());
                    }
                }
                (position as u64, result)
            })?
            .unwrap_or_else(|| (0, Vec::new())))
    }

    /// Returns the union of all given sets.
    ///
    /// Keys that don't exist are treated as empty sets. Returns an error
    /// if any key holds a non-set type.
    pub fn sunion(&mut self, keys: &[String]) -> Result<Vec<String>, WrongType> {
        for key in keys {
            self.remove_if_expired(key);
        }

        // type-check all keys and capture stable indices before reading
        let mut indices: SmallVec<[usize; 8]> = SmallVec::with_capacity(keys.len());
        for key in keys {
            if let Some((idx, _, entry)) = self.entries.get_full(key.as_str()) {
                if entry.value.as_set().is_none() {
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

        let mut seen: AHashSet<&str> = AHashSet::new();
        for &idx in &indices {
            if let Some(set) = self.entries[idx].value.as_set() {
                seen.extend(set.iter().map(String::as_str));
            }
        }
        Ok(seen.into_iter().map(str::to_owned).collect())
    }

    /// Returns the intersection of all given sets.
    ///
    /// If any key doesn't exist, the result is empty. All keys are still
    /// checked for `WrongType`.
    pub fn sinter(&mut self, keys: &[String]) -> Result<Vec<String>, WrongType> {
        let Some(indices) = self.resolve_inter_set_indices(keys)? else {
            return Ok(Vec::new());
        };
        let sets: SmallVec<[&SetValue; 8]> = indices
            .iter()
            .filter_map(|&idx| self.entries[idx].value.as_set())
            .collect();
        let Some((min_pos, &smallest)) = sets.iter().enumerate().min_by_key(|(_, s)| s.len())
        else {
            return Ok(Vec::new());
        };

        Ok(smallest
            .iter()
            .filter(|member| {
                sets.iter()
                    .enumerate()
                    .all(|(i, other)| i == min_pos || other.contains(member.as_str()))
            })
            .cloned()
            .collect())
    }

    /// Expires and type-checks every key for set intersection commands.
    ///
    /// Returns `Ok(None)` if `keys` is empty or any key is missing (after
    /// verifying all remaining keys are sets), or `Ok(Some(indices))` with
    /// LRU timestamps touched when all keys exist.
    fn resolve_inter_set_indices(
        &mut self,
        keys: &[String],
    ) -> Result<Option<SmallVec<[usize; 8]>>, WrongType> {
        if keys.is_empty() {
            return Ok(None);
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
                    if entry.value.as_set().is_none() {
                        return Err(WrongType);
                    }
                    indices.push(idx);
                }
            }
        }
        if any_missing {
            return Ok(None);
        }
        if self.track_access {
            for &idx in &indices {
                self.entries[idx].touch(true);
            }
        }
        Ok(Some(indices))
    }

    /// Returns members of the first set that are not in any of the other sets.
    ///
    /// If the first key doesn't exist, the result is empty. All keys are
    /// checked for `WrongType`.
    pub fn sdiff(&mut self, keys: &[String]) -> Result<Vec<String>, WrongType> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        for key in keys {
            self.remove_if_expired(key);
        }

        let first_idx = match self.entries.get_full(keys[0].as_str()) {
            None => None,
            Some((idx, _, entry)) => {
                if entry.value.as_set().is_none() {
                    return Err(WrongType);
                }
                Some(idx)
            }
        };

        let mut other_indices: SmallVec<[usize; 8]> = SmallVec::with_capacity(keys.len() - 1);
        for key in &keys[1..] {
            if let Some((idx, _, entry)) = self.entries.get_full(key.as_str()) {
                if entry.value.as_set().is_none() {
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

        let Some(base) = self.entries[first_idx].value.as_set() else {
            return Ok(Vec::new());
        };
        let others: SmallVec<[&SetValue; 8]> = other_indices
            .iter()
            .filter_map(|&idx| self.entries[idx].value.as_set())
            .collect();

        Ok(base
            .iter()
            .filter(|member| !others.iter().any(|set| set.contains(member.as_str())))
            .cloned()
            .collect())
    }

    /// Stores the union of all source sets into `dest`.
    ///
    /// Overwrites the destination if it already exists. Returns the
    /// cardinality and stored members (for AOF persistence).
    pub fn sunionstore(
        &mut self,
        dest: &str,
        keys: &[String],
    ) -> Result<(usize, Vec<String>), WriteError> {
        let members = self.sunion(keys)?;
        self.store_set_result(dest, members)
    }

    /// Stores the intersection of all source sets into `dest`.
    pub fn sinterstore(
        &mut self,
        dest: &str,
        keys: &[String],
    ) -> Result<(usize, Vec<String>), WriteError> {
        let members = self.sinter(keys)?;
        self.store_set_result(dest, members)
    }

    /// Stores the difference of sets (first minus the rest) into `dest`.
    pub fn sdiffstore(
        &mut self,
        dest: &str,
        keys: &[String],
    ) -> Result<(usize, Vec<String>), WriteError> {
        let members = self.sdiff(keys)?;
        self.store_set_result(dest, members)
    }

    /// Writes a computed set result to `dest`, replacing any existing key.
    /// Returns the count and the stored members (for AOF).
    fn store_set_result(
        &mut self,
        dest: &str,
        members: Vec<String>,
    ) -> Result<(usize, Vec<String>), WriteError> {
        let count = members.len();
        if count == 0 {
            self.store_result(dest, None)?;
            return Ok((0, Vec::new()));
        }
        let stored = members.clone();
        let value = Value::Set(Box::new(members.into_iter().collect()));
        self.store_result(dest, Some(value))?;

        Ok((count, stored))
    }

    /// Returns random members from a set without removing them.
    ///
    /// - `count > 0`: return up to `count` distinct members
    /// - `count < 0`: return `|count|` members, allowing duplicates
    /// - `count == 0`: return empty (still type-checks the key)
    pub fn srandmember(&mut self, key: &str, count: i64) -> Result<Vec<String>, WrongType> {
        match self.srandmember_bounded(key, count, usize::MAX) {
            Ok(v) => Ok(v),
            Err(RandomSampleError::WrongType) => Err(WrongType),
            Err(RandomSampleError::ReplyTooLarge) => Ok(Vec::new()),
        }
    }

    /// Like [`srandmember`](Self::srandmember), enforcing a `max_bytes` reply
    /// budget on negative-count (with-replacement) sampling.
    pub(crate) fn srandmember_bounded(
        &mut self,
        key: &str,
        count: i64,
        max_bytes: usize,
    ) -> Result<Vec<String>, RandomSampleError> {
        const ENTRY_OVERHEAD: usize = std::mem::size_of::<String>();

        let res = self.read_typed(key, Value::as_set, |set| {
            if count == 0 || set.is_empty() {
                return Ok(Vec::new());
            }
            let mut rng = rand::rng();
            if count > 0 {
                let n = (count as usize).min(set.len());
                Ok(rand::seq::index::sample(&mut rng, set.len(), n)
                    .into_iter()
                    .filter_map(|i| set.get_index(i).cloned())
                    .collect())
            } else {
                let n = count.unsigned_abs() as usize;
                if n.saturating_mul(ENTRY_OVERHEAD) > max_bytes {
                    return Err(RandomSampleError::ReplyTooLarge);
                }
                let mut out = Vec::with_capacity(n.min(4096));
                let mut total_bytes = 0usize;
                for _ in 0..n {
                    if let Some(member) = set.get_index(rng.random_range(0..set.len())) {
                        let item_bytes = ENTRY_OVERHEAD.saturating_add(member.len());
                        total_bytes = total_bytes.saturating_add(item_bytes);
                        if total_bytes > max_bytes {
                            return Err(RandomSampleError::ReplyTooLarge);
                        }
                        out.push(member.clone());
                    }
                }
                Ok(out)
            }
        })?;
        match res {
            Some(inner) => inner,
            None => Ok(Vec::new()),
        }
    }

    /// Removes and returns up to `count` random members from a set.
    pub fn spop(&mut self, key: &str, count: usize) -> Result<Vec<String>, WrongType> {
        let popped = self.edit(key, Value::as_set_mut, |set| {
            if count == 0 || set.is_empty() {
                return (Vec::new(), false);
            }
            let mut rng = rand::rng();
            let n = count.min(set.len());
            let chosen: Vec<String> = (0..n)
                .filter_map(|_| set.swap_remove_index(rng.random_range(0..set.len())))
                .collect();
            let changed = !chosen.is_empty();
            (chosen, changed)
        })?;
        Ok(popped.unwrap_or_default())
    }

    /// Checks membership for multiple members at once.
    ///
    /// Returns a boolean for each member in the same order.
    pub fn smismember(&mut self, key: &str, members: &[String]) -> Result<Vec<bool>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_set, |set| {
                members.iter().map(|m| set.contains(m)).collect()
            })?
            .unwrap_or_else(|| vec![false; members.len()]))
    }

    /// Atomically moves `member` from `source` set to `destination` set.
    ///
    /// Returns `true` if the member was moved, `false` if it wasn't in the source
    /// set. Returns an error if either key holds a non-set value.
    ///
    /// Both keys must hash to the same shard. The caller is responsible for
    /// enforcing that constraint before routing to this method.
    pub fn smove(
        &mut self,
        source: &str,
        destination: &str,
        member: &str,
    ) -> Result<bool, WriteError> {
        self.remove_if_expired(source);
        self.remove_if_expired(destination);

        // type-check source and check membership before enforcing memory limits
        let Some(src_entry) = self.entries.get(source) else {
            return Ok(false);
        };
        let Some(src_set) = src_entry.value.as_set() else {
            return Err(WriteError::WrongType);
        };
        let has_member = src_set.contains(member);

        // type-check destination if it exists
        let dst_exists = match self.entries.get(destination) {
            None => false,
            Some(entry) => {
                if entry.value.as_set().is_none() {
                    return Err(WriteError::WrongType);
                }
                true
            }
        };

        if !has_member {
            return Ok(false);
        }
        if source == destination {
            if let Some(entry) = self.entries.get_mut(source) {
                entry.touch(self.track_access);
            }
            return Ok(true);
        }

        // the member only moves, so the write can add at most a new
        // destination key. make room for it before removing, keeping both
        // keys from eviction, so the add below always fits
        let increase = if dst_exists {
            0
        } else {
            memory::entry_size(destination, &empty_set())
        };
        if !self.enforce_memory_limit_for(&[source, destination], increase) {
            return Err(WriteError::OutOfMemory);
        }

        let removed = self.edit(source, Value::as_set_mut, |set| {
            let removed = set.remove(member);
            (removed, removed)
        })?;
        if removed != Some(true) {
            return Ok(false);
        }
        self.sadd(destination, &[member.to_string()])?;
        Ok(true)
    }

    /// Returns the cardinality of the intersection of all given sets.
    ///
    /// If `limit` is nonzero, the count is capped at that value and stops
    /// early. Returns 0 if any key is missing. All keys are checked for
    /// `WrongType`.
    pub fn sintercard(&mut self, keys: &[String], limit: usize) -> Result<usize, WrongType> {
        let Some(indices) = self.resolve_inter_set_indices(keys)? else {
            return Ok(0);
        };
        let sets: SmallVec<[&SetValue; 8]> = indices
            .iter()
            .filter_map(|&idx| self.entries[idx].value.as_set())
            .collect();
        let Some((min_pos, &smallest)) = sets.iter().enumerate().min_by_key(|(_, s)| s.len())
        else {
            return Ok(0);
        };

        let mut count = 0;
        for member in smallest.iter() {
            if sets
                .iter()
                .enumerate()
                .all(|(i, other)| i == min_pos || other.contains(member.as_str()))
            {
                count += 1;
                if limit > 0 && count >= limit {
                    break;
                }
            }
        }
        Ok(count)
    }

    /// Returns the cardinality (number of elements) of a set.
    pub fn scard(&mut self, key: &str) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_set, SetValue::len)?
            .unwrap_or(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyspace::{EvictionPolicy, SetCondition};
    use bytes::Bytes;

    #[test]
    fn sadd_creates_set() {
        let mut ks = Keyspace::new();
        let added = ks.sadd("s", &["a".into(), "b".into()]).unwrap();
        assert_eq!(added, 2);
        assert_eq!(ks.value_type("s"), "set");
    }

    #[test]
    fn sadd_returns_new_member_count() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into()]).unwrap();
        // add one existing, one new
        let added = ks.sadd("s", &["b".into(), "c".into()]).unwrap();
        assert_eq!(added, 1); // only "c" is new
    }

    #[test]
    fn srem_removes_members() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into(), "c".into()]).unwrap();
        let removed = ks.srem("s", &["a".into(), "c".into()]).unwrap();
        assert_eq!(removed, 2);
        assert_eq!(ks.scard("s").unwrap(), 1);
    }

    #[test]
    fn srem_auto_deletes_empty_set() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["only".into()]).unwrap();
        ks.srem("s", &["only".into()]).unwrap();
        assert_eq!(ks.value_type("s"), "none");
    }

    #[test]
    fn smembers_returns_all_members() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into(), "c".into()]).unwrap();
        let mut members = ks.smembers("s").unwrap();
        members.sort();
        assert_eq!(members, vec!["a", "b", "c"]);
    }

    #[test]
    fn smembers_missing_key_returns_empty() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.smembers("missing").unwrap(), Vec::<String>::new());
    }

    #[test]
    fn sismember_returns_true_for_existing() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["member".into()]).unwrap();
        assert!(ks.sismember("s", "member").unwrap());
    }

    #[test]
    fn sismember_returns_false_for_missing() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into()]).unwrap();
        assert!(!ks.sismember("s", "missing").unwrap());
    }

    #[test]
    fn scard_returns_count() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into(), "c".into()]).unwrap();
        assert_eq!(ks.scard("s").unwrap(), 3);
    }

    #[test]
    fn scard_missing_key_returns_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.scard("missing").unwrap(), 0);
    }

    #[test]
    fn set_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set(
            "s".into(),
            Bytes::from("string"),
            None,
            SetCondition::Always,
        );
        assert!(ks.sadd("s", &["m".into()]).is_err());
        assert!(ks.srem("s", &["m".into()]).is_err());
        assert!(ks.smembers("s").is_err());
        assert!(ks.sismember("s", "m").is_err());
        assert!(ks.scard("s").is_err());
    }

    #[test]
    fn sadd_duplicate_members_counted_once() {
        let mut ks = Keyspace::new();
        // add same member twice in one call
        let count = ks.sadd("s", &["a".into(), "a".into()]).unwrap();
        // should only count as 1 new member
        assert_eq!(count, 1);
        assert_eq!(ks.scard("s").unwrap(), 1);
    }

    #[test]
    fn srem_non_existent_member_returns_zero() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into()]).unwrap();
        let removed = ks.srem("s", &["nonexistent".into()]).unwrap();
        assert_eq!(removed, 0);
    }

    // --- scan_set ---

    #[test]
    fn scan_set_returns_all() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into(), "c".into()]).unwrap();
        let (cursor, members) = ks.scan_set("s", 0, 100, None).unwrap();
        assert_eq!(cursor, 0);
        assert_eq!(members.len(), 3);
    }

    #[test]
    fn scan_set_missing_key() {
        let mut ks = Keyspace::new();
        let (cursor, members) = ks.scan_set("missing", 0, 10, None).unwrap();
        assert_eq!(cursor, 0);
        assert!(members.is_empty());
    }

    #[test]
    fn scan_set_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set(
            "s".into(),
            Bytes::from("string"),
            None,
            SetCondition::Always,
        );
        assert!(ks.scan_set("s", 0, 10, None).is_err());
    }

    #[test]
    fn scan_set_with_pattern() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["user:1".into(), "user:2".into(), "item:1".into()])
            .unwrap();
        let (_, members) = ks.scan_set("s", 0, 100, Some("user:*")).unwrap();
        assert_eq!(members.len(), 2);
        assert!(members.iter().all(|m| m.starts_with("user:")));
    }

    #[test]
    fn scan_set_pagination() {
        let mut ks = Keyspace::new();
        let items: Vec<String> = (0..20).map(|i| format!("m{i}")).collect();
        ks.sadd("s", &items).unwrap();

        let mut collected = Vec::new();
        let mut cursor = 0u64;
        loop {
            let (next, batch) = ks.scan_set("s", cursor, 5, None).unwrap();
            collected.extend(batch);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        // all 20 members collected
        assert_eq!(collected.len(), 20);
    }

    // --- sunion ---

    #[test]
    fn sunion_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into()]).unwrap();
        ks.sadd("s2", &["b".into(), "c".into()]).unwrap();
        let mut result = ks.sunion(&["s1".into(), "s2".into()]).unwrap();
        result.sort();
        assert_eq!(result, vec!["a", "b", "c"]);
    }

    #[test]
    fn sunion_with_missing_key() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into()]).unwrap();
        let mut result = ks.sunion(&["s1".into(), "missing".into()]).unwrap();
        result.sort();
        assert_eq!(result, vec!["a"]);
    }

    #[test]
    fn sunion_empty_keys() {
        let mut ks = Keyspace::new();
        assert!(ks.sunion(&[]).unwrap().is_empty());
    }

    #[test]
    fn sunion_wrong_type() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into()]).unwrap();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.sunion(&["s1".into(), "str".into()]).is_err());
    }

    // --- sinter ---

    #[test]
    fn sinter_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into(), "c".into()])
            .unwrap();
        ks.sadd("s2", &["b".into(), "c".into(), "d".into()])
            .unwrap();
        let mut result = ks.sinter(&["s1".into(), "s2".into()]).unwrap();
        result.sort();
        assert_eq!(result, vec!["b", "c"]);
    }

    #[test]
    fn sinter_missing_key_returns_empty() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into()]).unwrap();
        let result = ks.sinter(&["s1".into(), "missing".into()]).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn sinter_disjoint_sets() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into()]).unwrap();
        ks.sadd("s2", &["b".into()]).unwrap();
        let result = ks.sinter(&["s1".into(), "s2".into()]).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn sinter_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.sinter(&["str".into()]).is_err());
    }

    // --- sdiff ---

    #[test]
    fn sdiff_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into(), "c".into()])
            .unwrap();
        ks.sadd("s2", &["b".into(), "d".into()]).unwrap();
        let mut result = ks.sdiff(&["s1".into(), "s2".into()]).unwrap();
        result.sort();
        assert_eq!(result, vec!["a", "c"]);
    }

    #[test]
    fn sdiff_missing_first_key() {
        let mut ks = Keyspace::new();
        ks.sadd("s2", &["a".into()]).unwrap();
        let result = ks.sdiff(&["missing".into(), "s2".into()]).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn sdiff_missing_second_key() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into()]).unwrap();
        let mut result = ks.sdiff(&["s1".into(), "missing".into()]).unwrap();
        result.sort();
        assert_eq!(result, vec!["a", "b"]);
    }

    // --- sunionstore / sinterstore / sdiffstore ---

    #[test]
    fn sunionstore_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into()]).unwrap();
        ks.sadd("s2", &["b".into(), "c".into()]).unwrap();
        let (count, _) = ks.sunionstore("dest", &["s1".into(), "s2".into()]).unwrap();
        assert_eq!(count, 3);
        let mut members = ks.smembers("dest").unwrap();
        members.sort();
        assert_eq!(members, vec!["a", "b", "c"]);
    }

    #[test]
    fn sinterstore_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into(), "c".into()])
            .unwrap();
        ks.sadd("s2", &["b".into(), "c".into(), "d".into()])
            .unwrap();
        let (count, _) = ks.sinterstore("dest", &["s1".into(), "s2".into()]).unwrap();
        assert_eq!(count, 2);
        let mut members = ks.smembers("dest").unwrap();
        members.sort();
        assert_eq!(members, vec!["b", "c"]);
    }

    #[test]
    fn sdiffstore_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into(), "c".into()])
            .unwrap();
        ks.sadd("s2", &["b".into()]).unwrap();
        let (count, _) = ks.sdiffstore("dest", &["s1".into(), "s2".into()]).unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn store_overwrites_destination() {
        let mut ks = Keyspace::new();
        ks.sadd("dest", &["old".into()]).unwrap();
        ks.sadd("s1", &["new".into()]).unwrap();
        ks.sunionstore("dest", &["s1".into()]).unwrap();
        let members = ks.smembers("dest").unwrap();
        assert_eq!(members, vec!["new"]);
    }

    #[test]
    fn store_empty_result_deletes_dest() {
        let mut ks = Keyspace::new();
        ks.sadd("dest", &["old".into()]).unwrap();
        // intersect with missing key → empty result
        ks.sinterstore("dest", &["missing".into()]).unwrap();
        assert_eq!(ks.value_type("dest"), "none");
    }

    // --- srandmember ---

    #[test]
    fn srandmember_positive_count() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into(), "c".into()]).unwrap();
        let result = ks.srandmember("s", 2).unwrap();
        assert_eq!(result.len(), 2);
        // all returned members should be from the set
        for m in &result {
            assert!(["a", "b", "c"].contains(&m.as_str()));
        }
        // results should be distinct
        let unique: std::collections::HashSet<_> = result.iter().collect();
        assert_eq!(unique.len(), 2);
    }

    #[test]
    fn srandmember_count_larger_than_set() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into()]).unwrap();
        let result = ks.srandmember("s", 10).unwrap();
        assert_eq!(result.len(), 2); // capped at set size
    }

    #[test]
    fn srandmember_negative_count_allows_duplicates() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["only".into()]).unwrap();
        let result = ks.srandmember("s", -5).unwrap();
        assert_eq!(result.len(), 5);
        assert!(result.iter().all(|m| m == "only"));
    }

    #[test]
    fn srandmember_zero_returns_empty() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into()]).unwrap();
        assert!(ks.srandmember("s", 0).unwrap().is_empty());
    }

    #[test]
    fn srandmember_missing_key() {
        let mut ks = Keyspace::new();
        assert!(ks.srandmember("missing", 1).unwrap().is_empty());
    }

    #[test]
    fn srandmember_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.srandmember("str", 1).is_err());
    }

    // --- spop ---

    #[test]
    fn spop_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into(), "c".into()]).unwrap();
        let result = ks.spop("s", 1).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(ks.scard("s").unwrap(), 2);
    }

    #[test]
    fn spop_all_members() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into()]).unwrap();
        let result = ks.spop("s", 10).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(ks.value_type("s"), "none"); // auto-deleted
    }

    #[test]
    fn spop_missing_key() {
        let mut ks = Keyspace::new();
        assert!(ks.spop("missing", 1).unwrap().is_empty());
    }

    #[test]
    fn spop_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.spop("str", 1).is_err());
    }

    #[test]
    fn spop_zero_count() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into()]).unwrap();
        assert!(ks.spop("s", 0).unwrap().is_empty());
        assert_eq!(ks.scard("s").unwrap(), 1);
    }

    // --- smismember ---

    #[test]
    fn smismember_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "c".into()]).unwrap();
        let result = ks
            .smismember("s", &["a".into(), "b".into(), "c".into()])
            .unwrap();
        assert_eq!(result, vec![true, false, true]);
    }

    #[test]
    fn smismember_missing_key() {
        let mut ks = Keyspace::new();
        let result = ks.smismember("missing", &["a".into()]).unwrap();
        assert_eq!(result, vec![false]);
    }

    #[test]
    fn smismember_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.smismember("str", &["a".into()]).is_err());
    }

    #[test]
    fn set_auto_deleted_when_empty() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["a".into(), "b".into()]).unwrap();
        assert_eq!(ks.len(), 1);

        // remove all members
        ks.srem("s", &["a".into(), "b".into()]).unwrap();

        // set should be auto-deleted
        assert_eq!(ks.len(), 0);
        assert!(!ks.exists("s"));
    }

    // --- smove ---

    #[test]
    fn smove_moves_member() {
        let mut ks = Keyspace::new();
        ks.sadd("src", &["a".into(), "b".into()]).unwrap();

        let moved = ks.smove("src", "dst", "a").unwrap();
        assert!(moved);
        assert!(!ks.sismember("src", "a").unwrap());
        assert!(ks.sismember("dst", "a").unwrap());
        assert_eq!(ks.scard("src").unwrap(), 1);
        assert_eq!(ks.scard("dst").unwrap(), 1);
    }

    #[test]
    fn smove_that_runs_out_of_memory_keeps_the_member() {
        let mut ks = Keyspace::new();
        ks.sadd("src", &["a".into(), "b".into()]).unwrap();
        // room for the existing set, but not for a new destination key
        let used = ks.stats().used_bytes;
        ks.update_memory_config(Some(used * 100 / 90 + 1), EvictionPolicy::NoEviction);

        let result = ks.smove("src", "dst", "a");
        assert!(matches!(result, Err(WriteError::OutOfMemory)));
        assert!(ks.sismember("src", "a").unwrap());
        assert_eq!(ks.scard("src").unwrap(), 2);
        assert!(!ks.exists("dst"));
    }

    #[test]
    fn smove_missing_member_returns_false() {
        let mut ks = Keyspace::new();
        ks.sadd("src", &["x".into()]).unwrap();

        let moved = ks.smove("src", "dst", "missing").unwrap();
        assert!(!moved);
        assert_eq!(ks.scard("src").unwrap(), 1);
        assert!(!ks.exists("dst"));
    }

    #[test]
    fn smove_missing_source_returns_false() {
        let mut ks = Keyspace::new();
        let moved = ks.smove("nosrc", "dst", "m").unwrap();
        assert!(!moved);
    }

    #[test]
    fn smove_removes_empty_source() {
        let mut ks = Keyspace::new();
        ks.sadd("src", &["only".into()]).unwrap();

        ks.smove("src", "dst", "only").unwrap();
        // source set is auto-deleted when it becomes empty
        assert!(!ks.exists("src"));
        assert_eq!(ks.scard("dst").unwrap(), 1);
    }

    #[test]
    fn smove_wrong_type_source_returns_error() {
        let mut ks = Keyspace::new();
        ks.set(
            "src".into(),
            Bytes::from("string"),
            None,
            SetCondition::Always,
        );
        assert!(ks.smove("src", "dst", "m").is_err());
    }

    #[test]
    fn smove_wrong_type_destination_returns_error() {
        let mut ks = Keyspace::new();
        ks.sadd("src", &["m".into()]).unwrap();
        ks.set(
            "dst".into(),
            Bytes::from("string"),
            None,
            SetCondition::Always,
        );
        assert!(ks.smove("src", "dst", "m").is_err());
    }

    // --- sintercard ---

    #[test]
    fn sintercard_basic() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into(), "c".into()])
            .unwrap();
        ks.sadd("s2", &["b".into(), "c".into(), "d".into()])
            .unwrap();

        assert_eq!(ks.sintercard(&["s1".into(), "s2".into()], 0).unwrap(), 2);
    }

    #[test]
    fn sintercard_with_limit() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into(), "b".into(), "c".into()])
            .unwrap();
        ks.sadd("s2", &["a".into(), "b".into(), "c".into()])
            .unwrap();

        // limit caps the result
        assert_eq!(ks.sintercard(&["s1".into(), "s2".into()], 2).unwrap(), 2);
        // limit 0 means no cap
        assert_eq!(ks.sintercard(&["s1".into(), "s2".into()], 0).unwrap(), 3);
    }

    #[test]
    fn sintercard_missing_key_returns_zero() {
        let mut ks = Keyspace::new();
        ks.sadd("s1", &["a".into()]).unwrap();

        assert_eq!(
            ks.sintercard(&["s1".into(), "missing".into()], 0).unwrap(),
            0
        );
    }

    #[test]
    fn sintercard_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.sintercard(&["str".into()], 0).is_err());
    }

    #[test]
    fn scan_set_concurrent_srem_does_not_skip() {
        let mut ks = Keyspace::new();
        let members: Vec<String> = (0..10).map(|i| format!("m{i}")).collect();
        ks.sadd("s", &members).unwrap();

        let mut seen = AHashSet::new();
        let (mut cursor, batch) = ks.scan_set("s", 0, 3, None).unwrap();
        seen.extend(batch);
        assert_ne!(cursor, 0);

        // remove an element at the beginning of the IndexSet, causing swap_remove
        // to relocate the last element into slot 0
        ks.srem("s", &["m0".into()]).unwrap();

        while cursor != 0 {
            let (next, batch) = ks.scan_set("s", cursor, 3, None).unwrap();
            seen.extend(batch);
            cursor = next;
        }
        for i in 1..10 {
            assert!(
                seen.contains(&format!("m{i}")),
                "member m{i} was skipped during concurrent srem"
            );
        }
    }

    #[test]
    fn sinter_and_sdiff_check_wrong_type_after_missing_key() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.sinter(&["missing".into(), "str".into()]).is_err());
        assert!(ks.sintercard(&["missing".into(), "str".into()], 1).is_err());
        assert!(ks.sdiff(&["missing".into(), "str".into()]).is_err());
    }

    #[test]
    fn zero_count_randmember_and_spop_check_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set("str".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.srandmember("str", 0).is_err());
        assert!(ks.spop("str", 0).is_err());
    }

    #[test]
    fn smove_missing_member_does_not_oom() {
        let mut ks = Keyspace::new();
        ks.sadd("src", &["a".into()]).unwrap();
        let used = ks.stats().used_bytes;
        ks.update_memory_config(Some(used * 100 / 90 + 1), EvictionPolicy::NoEviction);

        assert_eq!(ks.smove("src", "dst", "nonexistent"), Ok(false));
        assert!(!ks.exists("dst"));
    }
}
