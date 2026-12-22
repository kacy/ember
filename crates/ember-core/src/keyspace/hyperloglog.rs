//! HyperLogLog operations on [`Keyspace`]: `PFADD`, `PFCOUNT`, `PFMERGE`,
//! and register-level merge/replace helpers for cross-shard merges and AOF replay.

use ahash::AHashSet;
use bytes::Bytes;
use compact_str::CompactString;
use smallvec::SmallVec;
use thiserror::Error;

use crate::memory;
use crate::time;
use crate::types::hyperloglog::{HllError, HyperLogLog};
use crate::types::Value;

use super::{Entry, Keyspace, WriteError, WrongType, OOM_MSG, WRONGTYPE_MSG};

/// Errors returned by register-level HyperLogLog write operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PfRegistersError {
    /// Target key holds a non-HyperLogLog value.
    #[error("{WRONGTYPE_MSG}")]
    WrongType,
    /// Memory limit reached and eviction couldn't free enough space.
    #[error("{OOM_MSG}")]
    OutOfMemory,
    /// Provided register payload was invalid.
    #[error("ERR {0}")]
    InvalidRegisters(#[from] HllError),
}

impl From<WriteError> for PfRegistersError {
    fn from(e: WriteError) -> Self {
        match e {
            WriteError::WrongType => Self::WrongType,
            WriteError::OutOfMemory => Self::OutOfMemory,
        }
    }
}

impl Keyspace {
    /// Adds elements to the HyperLogLog stored at `key`.
    ///
    /// Creates an empty HyperLogLog if `key` does not exist (even when
    /// `elements` is empty), returning `Ok(true)`. When `key` already exists as
    /// a HyperLogLog, returns `Ok(true)` iff at least one internal register was
    /// altered. Returns `Err(WriteError::WrongType)` if `key` holds another type.
    pub fn pfadd(&mut self, key: &str, elements: &[Bytes]) -> Result<bool, WriteError> {
        if let Some(idx) = self.live_index(key) {
            let increase = match &self.entries[idx].value {
                Value::HyperLogLog(hll) => {
                    if elements.is_empty() {
                        self.entries[idx].touch(self.track_access);
                        return Ok(false);
                    }
                    hll.estimated_add_increase(elements.len())
                }
                _ => return Err(WriteError::WrongType),
            };

            let evicted_before = self.evicted_total;
            if increase > 0 && !self.enforce_memory_limit(key, increase) {
                return Err(WriteError::OutOfMemory);
            }
            let idx = self
                .rebind_index(key, idx, evicted_before)
                .ok_or(WriteError::WrongType)?;

            let track_access = self.track_access;
            let entry = &mut self.entries[idx];
            let old_size = entry.entry_size(key);
            let hll = entry.value.as_hll_mut().ok_or(WriteError::WrongType)?;
            let changed = hll.add_all(elements);
            entry.touch(track_access);
            if changed {
                let new_size = entry.entry_size(key);
                self.memory.adjust(old_size, new_size);
                self.bump_version(key);
            }
            return Ok(changed);
        }

        let estimated = key
            .len()
            .saturating_add(memory::ENTRY_OVERHEAD)
            .saturating_add(HyperLogLog::estimated_new_size(elements.len()));
        if !self.enforce_memory_limit(key, estimated) {
            return Err(WriteError::OutOfMemory);
        }

        let mut hll = HyperLogLog::new();
        hll.add_all(elements);
        let value = Value::HyperLogLog(Box::new(hll));
        self.memory.add(key, &value);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(value, time::NO_EXPIRY, self.track_access),
        );
        self.bump_version(key);
        Ok(true)
    }

    /// Returns the approximated cardinality of the HyperLogLog at `key`, or `0`
    /// if `key` does not exist.
    pub fn pfcount(&mut self, key: &str) -> Result<u64, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hll, HyperLogLog::count)?
            .unwrap_or(0))
    }

    /// Returns the approximated cardinality of the union of all HyperLogLogs
    /// named in `keys`. Missing keys are treated as empty. Fails with
    /// `WrongType` if any key holds a non-HyperLogLog value.
    pub fn pfcount_multi(&mut self, keys: &[String]) -> Result<u64, WrongType> {
        if keys.len() == 1 {
            return self.pfcount(&keys[0]);
        }
        let indices = self.resolve_unique_hll_indices(keys)?;
        match indices.as_slice() {
            [] => Ok(0),
            &[idx] => Ok(self.entries[idx]
                .value
                .as_hll()
                .map_or(0, HyperLogLog::count)),
            &[first, ref rest @ ..] => {
                let Some(base) = self.entries[first].value.as_hll() else {
                    return Ok(0);
                };
                let mut merged = base.clone();
                self.merge_hll_indices(&mut merged, rest);
                Ok(merged.count())
            }
        }
    }

    /// Reads and locally merges all existing HyperLogLogs named in `keys`.
    ///
    /// Returns `Ok(None)` if none of the keys exist on this shard, or
    /// `Err(WrongType)` if any key holds a non-HyperLogLog value. Used by
    /// cross-shard `PFCOUNT` and `PFMERGE`.
    pub fn pfmerge_read(&mut self, keys: &[String]) -> Result<Option<HyperLogLog>, WrongType> {
        if keys.len() == 1 {
            return self.read_typed(&keys[0], Value::as_hll, Clone::clone);
        }
        let indices = self.resolve_unique_hll_indices(keys)?;
        match indices.as_slice() {
            [] => Ok(None),
            &[idx] => Ok(self.entries[idx].value.as_hll().cloned()),
            &[first, ref rest @ ..] => {
                let Some(base) = self.entries[first].value.as_hll() else {
                    return Ok(None);
                };
                let mut merged = base.clone();
                self.merge_hll_indices(&mut merged, rest);
                Ok(Some(merged))
            }
        }
    }

    /// Merges `dest` (if present) with all `sources` on this shard and stores
    /// the combined HyperLogLog in `dest`, preserving `dest`'s TTL if it
    /// already existed.
    ///
    /// Returns `Ok(true)` if `dest` was created or modified, `Ok(false)` if
    /// `dest` already existed and no register changed.
    pub fn pfmerge(&mut self, dest: &str, sources: &[String]) -> Result<bool, WriteError> {
        if !self.expiring.is_empty() {
            self.remove_if_expired(dest);
            for src in sources {
                self.remove_if_expired(src);
            }
        }

        let dest_idx = match self.entries.get_full(dest) {
            Some((idx, _, entry)) => {
                if entry.value.as_hll().is_none() {
                    return Err(WriteError::WrongType);
                }
                Some(idx)
            }
            None => None,
        };

        let src_indices = self.collect_unique_hll_indices(sources, dest_idx)?;

        if self.track_access {
            if let Some(idx) = dest_idx {
                self.entries[idx].touch(true);
            }
            for &idx in &src_indices {
                self.entries[idx].touch(true);
            }
        }

        if let Some(idx) = dest_idx {
            if src_indices.is_empty() {
                return Ok(false);
            }
            let Some(existing) = self.entries[idx].value.as_hll() else {
                return Err(WriteError::WrongType);
            };
            let mut merged = existing.clone();
            if !self.merge_hll_indices(&mut merged, &src_indices) {
                return Ok(false);
            }
            self.write_hll_preserving_ttl(dest, Some(idx), merged)?;
            Ok(true)
        } else {
            let mut merged = HyperLogLog::new();
            self.merge_hll_indices(&mut merged, &src_indices);
            self.write_hll_preserving_ttl(dest, None, merged)?;
            Ok(true)
        }
    }

    /// Merges packed dense register bytes into `key` (or creates `key` from
    /// them), preserving `key`'s TTL if it already existed.
    ///
    /// Used as the final write step of cross-shard `PFMERGE` so `dest`'s
    /// existing registers and concurrent mutations on `dest`'s shard are
    /// combined atomically. Returns `Ok(true)` if `key` was created or altered.
    pub fn pfmerge_registers(
        &mut self,
        key: &str,
        registers: &[u8],
    ) -> Result<bool, PfRegistersError> {
        let incoming = HyperLogLog::from_dense_bytes(registers)?;
        let existing_idx = self.live_index(key);
        if let Some(idx) = existing_idx {
            let Some(existing) = self.entries[idx].value.as_hll() else {
                return Err(PfRegistersError::WrongType);
            };
            let mut merged = existing.clone();
            let changed = merged.merge(&incoming);
            self.entries[idx].touch(self.track_access);
            if !changed {
                return Ok(false);
            }
            self.write_hll_preserving_ttl(key, Some(idx), merged)?;
            Ok(true)
        } else {
            self.write_hll_preserving_ttl(key, None, incoming)?;
            Ok(true)
        }
    }

    /// Replaces `key`'s HyperLogLog registers with the exact packed dense
    /// register bytes, preserving `key`'s TTL if it already existed.
    ///
    /// Used by AOF replay and primary->replica streaming of `PfSetRegisters`.
    pub fn pfset_registers(&mut self, key: &str, registers: &[u8]) -> Result<(), PfRegistersError> {
        let hll = HyperLogLog::from_dense_bytes(registers)?;
        let existing_idx = self.live_index(key);
        if let Some(idx) = existing_idx {
            if self.entries[idx].value.as_hll().is_none() {
                return Err(PfRegistersError::WrongType);
            }
        }
        self.write_hll_preserving_ttl(key, existing_idx, hll)?;
        Ok(())
    }

    /// Returns the packed dense register bytes of `key` if it is a live
    /// HyperLogLog, without touching LRU metadata or stats.
    pub(crate) fn hll_dense_bytes(&self, key: &str) -> Option<Bytes> {
        let (value, _) = self.get_live_entry_ref(key)?;
        value.as_hll().map(HyperLogLog::to_dense_bytes)
    }

    /// Expires and type-checks every key in `keys`, returning deduplicated
    /// present entry indices in first-seen order and touching LRU timestamps.
    fn resolve_unique_hll_indices(
        &mut self,
        keys: &[String],
    ) -> Result<SmallVec<[usize; 8]>, WrongType> {
        if keys.is_empty() {
            return Ok(SmallVec::new());
        }
        if !self.expiring.is_empty() {
            for key in keys {
                self.remove_if_expired(key);
            }
        }
        let indices = self.collect_unique_hll_indices(keys, None)?;
        if self.track_access {
            for &idx in &indices {
                self.entries[idx].touch(true);
            }
        }
        Ok(indices)
    }

    /// Type-checks every key in `keys` and collects unique present entry
    /// indices in first-seen order, skipping `skip_idx` when set.
    ///
    /// Keeps the common small-key-count path (`<= 8` distinct present keys)
    /// stack-allocated without allocating a hash set, and switches to an
    /// `AHashSet<usize>` once more than 8 distinct live HLL keys are seen so
    /// repeated keys cannot amplify register merges or allocate O(`keys.len()`).
    fn collect_unique_hll_indices(
        &self,
        keys: &[String],
        skip_idx: Option<usize>,
    ) -> Result<SmallVec<[usize; 8]>, WrongType> {
        let mut indices: SmallVec<[usize; 8]> = SmallVec::new();
        let mut seen: Option<AHashSet<usize>> = None;

        for key in keys {
            let Some((idx, _, entry)) = self.entries.get_full(key.as_str()) else {
                continue;
            };
            if entry.value.as_hll().is_none() {
                return Err(WrongType);
            }
            if Some(idx) == skip_idx {
                continue;
            }
            let is_new = match seen {
                Some(ref mut set) => set.insert(idx),
                None => {
                    if indices.contains(&idx) {
                        false
                    } else {
                        if indices.len() == indices.inline_size() {
                            let mut set = AHashSet::with_capacity(indices.len() * 2);
                            set.extend(indices.iter().copied());
                            set.insert(idx);
                            seen = Some(set);
                        }
                        true
                    }
                }
            };
            if is_new {
                indices.push(idx);
            }
        }
        Ok(indices)
    }

    /// Merges the HyperLogLogs at `indices` into `base`, returning `true` if
    /// any register in `base` changed.
    fn merge_hll_indices(&self, base: &mut HyperLogLog, indices: &[usize]) -> bool {
        let mut changed = false;
        for &idx in indices {
            if let Some(other) = self.entries[idx].value.as_hll() {
                if base.merge(other) {
                    changed = true;
                }
            }
        }
        changed
    }

    /// Stores `hll` at `key` while preserving any existing TTL on `key`,
    /// enforcing memory limits and updating memory tracking + WATCH version.
    fn write_hll_preserving_ttl(
        &mut self,
        key: &str,
        existing_idx: Option<usize>,
        hll: HyperLogLog,
    ) -> Result<(), WriteError> {
        let value = Value::HyperLogLog(Box::new(hll));
        let new_entry_size = memory::entry_size(key, &value);
        let old_entry_size = existing_idx.map_or(0, |idx| self.entries[idx].entry_size(key));
        let increase = new_entry_size.saturating_sub(old_entry_size);

        let evicted_before = self.evicted_total;
        if increase > 0 && !self.enforce_memory_limit(key, increase) {
            return Err(WriteError::OutOfMemory);
        }

        if let Some(idx) = existing_idx {
            let idx = self
                .rebind_index(key, idx, evicted_before)
                .ok_or(WriteError::WrongType)?;
            let entry = &mut self.entries[idx];
            let old_val = std::mem::replace(&mut entry.value, value);
            entry.touch(self.track_access);
            self.memory.adjust(old_entry_size, new_entry_size);
            self.bump_version(key);
            self.defer_drop(old_val);
        } else {
            self.memory.add(key, &value);
            self.entries.insert(
                CompactString::from(key),
                Entry::new_tracked(value, time::NO_EXPIRY, self.track_access),
            );
            self.bump_version(key);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyspace::{SetCondition, TtlResult};

    #[test]
    fn pfadd_zero_elements_creates_empty_hll_once() {
        let mut ks = Keyspace::new();
        assert!(ks.pfadd("h", &[]).unwrap());
        assert_eq!(ks.value_type("h"), "hyperloglog");
        assert_eq!(ks.encoding("h"), Some("sparse"));
        assert_eq!(ks.pfcount("h").unwrap(), 0);
        // Second 0-element PFADD on existing HLL returns false.
        assert!(!ks.pfadd("h", &[]).unwrap());
    }

    #[test]
    fn pfadd_and_pfcount_single_and_multi() {
        let mut ks = Keyspace::new();
        assert!(ks
            .pfadd("h1", &[Bytes::from("a"), Bytes::from("b")])
            .unwrap());
        assert!(!ks.pfadd("h1", &[Bytes::from("a")]).unwrap());
        assert!(ks
            .pfadd("h2", &[Bytes::from("b"), Bytes::from("c")])
            .unwrap());

        assert_eq!(ks.pfcount("h1").unwrap(), 2);
        assert_eq!(ks.pfcount("missing").unwrap(), 0);
        assert_eq!(
            ks.pfcount_multi(&["h1".into(), "h2".into(), "missing".into()])
                .unwrap(),
            3
        );
    }

    #[test]
    fn pfmerge_preserves_dest_contents_and_ttl() {
        let mut ks = Keyspace::new();
        ks.pfadd("dst", &[Bytes::from("a")]).unwrap();
        ks.expire("dst", 300);
        ks.pfadd("src", &[Bytes::from("b"), Bytes::from("c")])
            .unwrap();

        assert!(ks.pfmerge("dst", &["src".into()]).unwrap());
        assert_eq!(ks.pfcount("dst").unwrap(), 3);
        assert!(matches!(ks.ttl("dst"), TtlResult::Seconds(_)));

        // Merging again is idempotent (returns false).
        assert!(!ks.pfmerge("dst", &["src".into()]).unwrap());
    }

    #[test]
    fn hll_wrongtype_rejected_across_all_ops() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        ks.pfadd("h", &[Bytes::from("a")]).unwrap();

        assert_eq!(ks.pfadd("s", &[]), Err(WriteError::WrongType));
        assert_eq!(
            ks.pfadd("s", &[Bytes::from("x")]),
            Err(WriteError::WrongType)
        );
        assert_eq!(ks.pfcount("s"), Err(WrongType));
        assert_eq!(ks.pfcount_multi(&["h".into(), "s".into()]), Err(WrongType));
        assert_eq!(ks.pfmerge("s", &["h".into()]), Err(WriteError::WrongType));
        assert_eq!(ks.pfmerge("dst", &["s".into()]), Err(WriteError::WrongType));
        assert!(!ks.exists("dst"));
    }

    #[test]
    fn memory_tracking_returns_to_zero_after_del() {
        let mut ks = Keyspace::new();
        let elems: Vec<Bytes> = (0..1_500).map(|i| Bytes::from(format!("e:{i}"))).collect();
        ks.pfadd("h", &elems).unwrap();
        assert_eq!(ks.encoding("h"), Some("dense"));
        assert!(ks.memory_usage("h").unwrap() >= crate::types::hyperloglog::HLL_DENSE_SIZE);
        ks.del("h");
        assert_eq!(ks.stats().used_bytes, 0);
    }

    #[test]
    fn duplicate_dense_keys_deduplicated_in_pfcount_pfmerge_read_and_pfmerge() {
        let mut ks = Keyspace::new();
        let elems: Vec<Bytes> = (0..2_000).map(|i| Bytes::from(format!("e:{i}"))).collect();
        ks.pfadd("dense", &elems).unwrap();
        assert_eq!(ks.encoding("dense"), Some("dense"));
        let expected = ks.pfcount("dense").unwrap();
        assert!(expected > 1_900 && expected < 2_100, "count={expected}");

        // 10,000 repeats of the same dense HLL key must deduplicate to a single
        // entry and finish without O(N * 16384) register merges.
        let repeated = vec!["dense".to_owned(); 10_000];
        assert_eq!(ks.pfcount_multi(&repeated).unwrap(), expected);

        let read_merged = ks.pfmerge_read(&repeated).unwrap().unwrap();
        assert_eq!(read_merged.count(), expected);

        assert!(ks.pfmerge("dst", &repeated).unwrap());
        assert_eq!(ks.pfcount("dst").unwrap(), expected);
        // Merging the repeated source again produces zero register changes.
        assert!(!ks.pfmerge("dst", &repeated).unwrap());
        // Merging dst into itself 10,000 times is a no-op.
        let self_repeated = vec!["dst".to_owned(); 10_000];
        assert!(!ks.pfmerge("dst", &self_repeated).unwrap());

        // Exercise the >8 distinct keys hash-set spill path with heavy repeats.
        let mut many_keys = Vec::with_capacity(10_000);
        for i in 0..16 {
            let k = format!("h:{i}");
            ks.pfadd(&k, &[Bytes::from(format!("unique:{i}"))]).unwrap();
        }
        for round in 0..500 {
            many_keys.push(format!("h:{}", round % 16));
        }
        let many_count = ks.pfcount_multi(&many_keys).unwrap();
        assert_eq!(many_count, 16);
        assert_eq!(
            ks.pfmerge_read(&many_keys).unwrap().unwrap().count(),
            many_count
        );
        assert!(ks.pfmerge("many_dst", &many_keys).unwrap());
        assert_eq!(ks.pfcount("many_dst").unwrap(), many_count);

        // WRONGTYPE must still be enforced when a non-HLL key is mixed into repeats.
        ks.set(
            "not_hll".into(),
            Bytes::from("str"),
            None,
            SetCondition::Always,
        );
        let mut with_wrong = repeated;
        with_wrong.push("not_hll".into());
        assert_eq!(ks.pfcount_multi(&with_wrong), Err(WrongType));
        assert_eq!(ks.pfmerge_read(&with_wrong), Err(WrongType));
        assert_eq!(
            ks.pfmerge("bad_dst", &with_wrong),
            Err(WriteError::WrongType)
        );
        assert!(!ks.exists("bad_dst"));
    }
}
