//! Whole-key commands: delete, exists, rename, copy, sort, dump and
//! restore, and listing keys.

use std::time::Duration;

use bytes::Bytes;
use compact_str::CompactString;
use rand::Rng;
use tracing::warn;

use crate::glob::glob_match;
use crate::memory;
use crate::time;
use crate::types::Value;

use super::{CopyError, Entry, Keyspace, RenameError, SortError};

impl Keyspace {
    /// Removes a key. Returns `true` if the key existed (and wasn't expired).
    ///
    /// When a drop handle is set, large values are dropped on the
    /// background thread instead of inline.
    pub fn del(&mut self, key: &str) -> bool {
        let Some(idx) = self.live_index(key) else {
            return false;
        };
        let Some((_, entry)) = self.entries.swap_remove_index(idx) else {
            return false;
        };
        self.memory.remove(key, &entry.value);
        self.untrack_expiry(key, &entry);
        self.remove_version(key);
        self.defer_drop(entry.value);
        true
    }

    /// Removes a key like `del`, but always defers the value's destructor
    /// to the background drop thread (when a drop handle is configured).
    /// Semantically identical to DEL — the key is gone immediately, memory is
    /// accounted for immediately, and deallocation runs off the shard thread.
    pub fn unlink(&mut self, key: &str) -> bool {
        let Some(idx) = self.live_index(key) else {
            return false;
        };
        let Some((_, entry)) = self.entries.swap_remove_index(idx) else {
            return false;
        };
        self.memory.remove(key, &entry.value);
        self.untrack_expiry(key, &entry);
        self.remove_version(key);
        if let Some(ref handle) = self.drop_handle {
            handle.defer_value_always(entry.value);
        }
        true
    }

    /// Returns `true` if the key exists and hasn't expired.
    pub fn exists(&mut self, key: &str) -> bool {
        self.live_index(key).is_some()
    }

    /// Returns a random key from the keyspace, or `None` if empty.
    ///
    /// Expired keys that come up are removed, with a bounded number of
    /// retries.
    pub fn random_key(&mut self) -> Option<String> {
        let mut rng = rand::rng();
        for _ in 0..5 {
            let len = self.entries.len();
            if len == 0 {
                return None;
            }
            let idx = rng.random_range(0..len);
            let (key, entry) = self.entries.get_index(idx)?;
            if entry.is_expired() {
                self.remove_expired_index(idx);
                continue;
            }
            return Some(key.to_string());
        }
        None
    }

    /// Updates the last access time for a key. Returns `true` if the key exists.
    pub fn touch(&mut self, key: &str) -> bool {
        self.get_live_entry(key).is_some()
    }

    /// Sorts elements from a list, set, or sorted set.
    ///
    /// Returns the sorted elements as byte strings, or a [`SortError`] if the
    /// key holds an unsortable type or numeric parsing fails.
    pub fn sort(
        &mut self,
        key: &str,
        desc: bool,
        alpha: bool,
        limit: Option<(i64, i64)>,
    ) -> Result<Vec<Bytes>, SortError> {
        let Some(entry) = self.get_live_entry(key) else {
            return Ok(Vec::new());
        };

        let mut items: Vec<Bytes> = match &entry.value {
            Value::List(list) => list.iter().cloned().collect(),
            Value::Set(set) => set.iter().map(|s| Bytes::from(s.clone())).collect(),
            Value::SortedSet(zset) => zset
                .iter()
                .map(|(m, _)| Bytes::from(m.to_owned()))
                .collect(),
            _ => return Err(SortError::WrongType),
        };

        if alpha {
            items.sort();
            if desc {
                items.reverse();
            }
        } else {
            // Parse every element upfront so comparison is a total order and
            // NaN can never reach sort_by.
            let mut keyed = Vec::with_capacity(items.len());
            for item in items {
                let score = std::str::from_utf8(&item)
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|v| !v.is_nan())
                    .ok_or(SortError::NotANumber)?;
                keyed.push((score, item));
            }
            if desc {
                keyed.sort_by(|a, b| b.0.total_cmp(&a.0));
            } else {
                keyed.sort_by(|a, b| a.0.total_cmp(&b.0));
            }
            items = keyed.into_iter().map(|(_, item)| item).collect();
        }

        if let Some((offset, count)) = limit {
            let offset = offset.max(0) as usize;
            let count = count.max(0) as usize;
            if offset >= items.len() || count == 0 {
                items.clear();
            } else {
                let end = offset.saturating_add(count).min(items.len());
                items.truncate(end);
                items.drain(..offset);
            }
        }

        Ok(items)
    }

    /// Returns the estimated memory usage in bytes for the given key,
    /// or `None` if the key does not exist or is expired.
    ///
    /// O(1), since every value type counts its own size. The estimate covers
    /// the key string, the value, and the per-entry overhead.
    pub fn memory_usage(&mut self, key: &str) -> Option<usize> {
        let idx = self.live_index(key)?;
        Some(self.entries[idx].total_size(key))
    }

    /// Returns all keys matching a glob pattern.
    ///
    /// Warning: O(n) scan of the entire keyspace. Use SCAN for production
    /// workloads with large key counts.
    pub fn keys(&self, pattern: &str) -> Vec<String> {
        let len = self.entries.len();
        if len > 10_000 {
            warn!(
                key_count = len,
                "KEYS on large keyspace, consider SCAN instead"
            );
        }
        self.entries
            .iter()
            .filter(|(_, entry)| !entry.is_expired())
            .filter(|(key, _)| glob_match(pattern, key))
            .map(|(key, _)| String::from(&**key))
            .collect()
    }

    /// Counts live keys in this keyspace that hash to the given cluster slot.
    ///
    /// O(n) scan over all entries — same cost as KEYS.
    pub fn count_keys_in_slot(&self, slot: u16) -> usize {
        self.entries
            .iter()
            .filter(|(_, entry)| !entry.is_expired())
            .filter(|(key, _)| ember_protocol::slots::key_slot(key.as_bytes()) == slot)
            .count()
    }

    /// Returns up to `count` live keys that hash to the given cluster slot.
    ///
    /// O(n) scan over all entries — same cost as KEYS.
    pub fn get_keys_in_slot(&self, slot: u16, count: usize) -> Vec<String> {
        self.entries
            .iter()
            .filter(|(_, entry)| !entry.is_expired())
            .filter(|(key, _)| ember_protocol::slots::key_slot(key.as_bytes()) == slot)
            .take(count)
            .map(|(key, _)| String::from(&**key))
            .collect()
    }

    /// Renames a key to a new name. Returns an error if the source key
    /// doesn't exist or if growing the key name would exceed `max_memory`.
    /// If the destination key already exists, it is overwritten.
    pub fn rename(&mut self, key: &str, newkey: &str) -> Result<(), RenameError> {
        if key == newkey {
            return if self.live_index(key).is_some() {
                Ok(())
            } else {
                Err(RenameError::NoSuchKey)
            };
        }

        // Resolve/expire destination before source so expiring `newkey` via
        // `swap_remove_index` cannot invalidate `src_idx`.
        let dest_idx = self.live_index(newkey);
        let Some(src_idx) = self.live_index(key) else {
            return Err(RenameError::NoSuchKey);
        };

        let old_src_size = self.entries[src_idx].total_size(key);
        let old_dest_size = dest_idx.map_or(0, |i| self.entries[i].total_size(newkey));
        let new_size = self.entries[src_idx].total_size(newkey);
        let net_increase = new_size.saturating_sub(old_src_size.saturating_add(old_dest_size));
        let evicted_before = self.evicted_total;
        if net_increase > 0 && !self.enforce_memory_limit_for(&[key, newkey], net_increase) {
            return Err(RenameError::OutOfMemory);
        }

        let src_idx = if self.evicted_total == evicted_before {
            src_idx
        } else {
            self.entries
                .get_index_of(key)
                .ok_or(RenameError::NoSuchKey)?
        };

        let Some((_, entry)) = self.entries.swap_remove_index(src_idx) else {
            return Err(RenameError::NoSuchKey);
        };
        self.memory.remove(key, &entry.value);
        self.untrack_expiry(key, &entry);
        self.remove_version(key);

        if let Some(old_dest) = self.entries.swap_remove(newkey) {
            self.memory.remove(newkey, &old_dest.value);
            self.untrack_expiry(newkey, &old_dest);
            self.defer_drop(old_dest.value);
        }

        self.memory.add(newkey, &entry.value);
        self.track_expiry(newkey, false, entry.expires_at_ms != time::NO_EXPIRY);
        self.entries.insert(CompactString::from(newkey), entry);
        self.bump_version(newkey);
        Ok(())
    }

    /// Renames `key` to `newkey` only if `newkey` does not already exist.
    ///
    /// Returns `Ok(true)` if the key was renamed, `Ok(false)` if `newkey`
    /// already exists (including when `key == newkey` and `key` exists),
    /// `Err(RenameError::NoSuchKey)` if `key` does not exist or is expired,
    /// and `Err(RenameError::OutOfMemory)` if growing the key name exceeds `max_memory`.
    pub fn renamenx(&mut self, key: &str, newkey: &str) -> Result<bool, RenameError> {
        if key == newkey {
            return if self.live_index(key).is_some() {
                Ok(false)
            } else {
                Err(RenameError::NoSuchKey)
            };
        }

        // Expire/resolve destination before source so expiring `newkey` via
        // `swap_remove_index` cannot invalidate `src_idx`.
        let dest_exists = self.live_index(newkey).is_some();
        let Some(src_idx) = self.live_index(key) else {
            return Err(RenameError::NoSuchKey);
        };
        if dest_exists {
            return Ok(false);
        }

        let old_src_size = self.entries[src_idx].total_size(key);
        let new_size = self.entries[src_idx].total_size(newkey);
        let net_increase = new_size.saturating_sub(old_src_size);
        let evicted_before = self.evicted_total;
        if net_increase > 0 && !self.enforce_memory_limit_for(&[key, newkey], net_increase) {
            return Err(RenameError::OutOfMemory);
        }

        let src_idx = if self.evicted_total == evicted_before {
            src_idx
        } else {
            self.entries
                .get_index_of(key)
                .ok_or(RenameError::NoSuchKey)?
        };

        let Some((_, entry)) = self.entries.swap_remove_index(src_idx) else {
            return Err(RenameError::NoSuchKey);
        };
        self.memory.remove(key, &entry.value);
        self.untrack_expiry(key, &entry);
        self.remove_version(key);

        self.memory.add(newkey, &entry.value);
        self.track_expiry(newkey, false, entry.expires_at_ms != time::NO_EXPIRY);
        self.entries.insert(CompactString::from(newkey), entry);
        self.bump_version(newkey);
        Ok(true)
    }

    /// Copies the value at `source` to `destination`. If `replace` is false and
    /// the destination already exists, returns `Ok(false)`. Returns `Ok(true)` on
    /// success.
    pub fn copy(&mut self, source: &str, dest: &str, replace: bool) -> Result<bool, CopyError> {
        // Expire/resolve `dest` BEFORE `source` so `swap_remove_index` on an
        // expired `dest` cannot shift `source` out from under `src_idx`.
        let dest_idx = self.live_index(dest);
        let Some(src_idx) = self.live_index(source) else {
            return Err(CopyError::NoSuchKey);
        };

        if !replace && dest_idx.is_some() {
            return Ok(false);
        }

        // Compute sizes before cloning so OOM rejects without wasting an allocation.
        let src_entry = &self.entries[src_idx];
        let new_size = src_entry.total_size(dest);
        let src_expires_at_ms = src_entry.expires_at_ms;
        let old_dest_size = dest_idx.map_or(0, |i| self.entries[i].total_size(dest));

        // The source is read (and logged as COPY in AOF), so eviction must protect both.
        let net_increase = new_size.saturating_sub(old_dest_size);
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit_for(&[source, dest], net_increase) {
            return Err(CopyError::OutOfMemory);
        }

        let src_entry = if self.evicted_total == evicted_before {
            &self.entries[src_idx]
        } else {
            self.entries.get(source).ok_or(CopyError::NoSuchKey)?
        };
        let cloned_value = src_entry
            .value
            .try_clone()
            .map_err(|_| CopyError::OutOfMemory)?;

        if let Some(old_dest) = self.entries.swap_remove(dest) {
            self.memory.remove(dest, &old_dest.value);
            self.untrack_expiry(dest, &old_dest);
            self.defer_drop(old_dest.value);
        }

        self.memory.add(dest, &cloned_value);
        let has_expiry = src_expires_at_ms != time::NO_EXPIRY;
        self.track_expiry(dest, false, has_expiry);
        let entry = Entry::new_tracked(cloned_value, src_expires_at_ms, self.track_access);
        self.entries.insert(CompactString::from(dest), entry);
        self.bump_version(dest);
        Ok(true)
    }

    /// Returns the value and remaining TTL in milliseconds for a single key.
    ///
    /// Returns `None` if the key doesn't exist or is expired. TTL is -1 for
    /// entries with no expiration. Used by MIGRATE/DUMP to serialize a key
    /// for transfer to another node.
    pub fn dump(&mut self, key: &str) -> Option<(&Value, i64)> {
        let idx = self.live_index(key)?;
        let entry = &self.entries[idx];
        let ttl_ms = match time::remaining_ms(entry.expires_at_ms) {
            // A key due to expire this millisecond still has a TTL: 0 would
            // tell RESTORE to keep it forever.
            Some(ms) => ms.clamp(1, i64::MAX as u64) as i64,
            None => -1,
        };
        Some((&entry.value, ttl_ms))
    }

    /// Checks (and evicts if allowed) that a `RESTORE` payload with estimated
    /// value size `estimated_value_size` fits within `max_memory`, BEFORE
    /// materializing the full in-memory value (such as an HNSW vector index).
    pub(crate) fn reserve_restore_memory(
        &mut self,
        key: &str,
        estimated_value_size: usize,
        has_expiry: bool,
    ) -> bool {
        self.remove_if_expired(key);
        let old = self.entries.get(key).map_or(0, |e| e.total_size(key));
        let new = key
            .len()
            .saturating_add(estimated_value_size)
            .saturating_add(memory::ENTRY_OVERHEAD)
            .saturating_add(if has_expiry {
                memory::expiry_entry_size(key)
            } else {
                0
            });
        self.enforce_memory_limit(key, new.saturating_sub(old))
    }

    /// Stores a value for RESTORE, within the memory limit. Returns
    /// `false`, changing nothing, when the limit leaves no room for it even
    /// after eviction.
    pub fn restore_within_limit(
        &mut self,
        key: String,
        value: Value,
        ttl: Option<Duration>,
    ) -> bool {
        self.remove_if_expired(&key);
        let old = self
            .entries
            .get(key.as_str())
            .map_or(0, |e| e.total_size(&key));
        let new = memory::entry_size(&key, &value).saturating_add(if ttl.is_some() {
            memory::expiry_entry_size(&key)
        } else {
            0
        });
        let increase = new.saturating_sub(old);
        if !self.enforce_memory_limit(&key, increase) {
            return false;
        }
        self.restore(key, value, ttl);
        true
    }

    /// Restores an entry during recovery, bypassing memory limits.
    ///
    /// `ttl` is the remaining time-to-live. If `None`, the key has no expiry.
    /// This is used only during shard startup when loading from
    /// snapshot/AOF — normal writes should go through `set()`.
    pub fn restore(&mut self, key: String, value: Value, ttl: Option<Duration>) {
        let expires_at_ms = time::expiry_from_duration(ttl);
        let has_expiry = expires_at_ms != time::NO_EXPIRY;

        if let Some(idx) = self.entries.get_index_of(key.as_str()) {
            let entry = &mut self.entries[idx];
            let had_expiry = entry.expires_at_ms != time::NO_EXPIRY;
            let old_size = entry.entry_size(&key);
            let new_size = memory::entry_size(&key, &value);
            let old_value = std::mem::replace(&mut entry.value, value);
            entry.expires_at_ms = expires_at_ms;
            entry.touch(self.track_access);
            self.memory.adjust(old_size, new_size);
            self.track_expiry(&key, had_expiry, has_expiry);
            self.bump_version(&key);
            self.defer_drop(old_value);
            return;
        }

        self.memory.add(&key, &value);
        self.track_expiry(&key, false, has_expiry);
        self.bump_version(&key);
        let entry = Entry::new_tracked(value, expires_at_ms, self.track_access);
        self.entries.insert(CompactString::from(key), entry);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;

    use crate::keyspace::{Keyspace, RenameError, SetCondition, TtlResult};

    #[test]
    fn renamenx_semantics_and_ttl_preservation() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.renamenx("missing", "dst"), Err(RenameError::NoSuchKey));
        assert_eq!(
            ks.renamenx("missing", "missing"),
            Err(RenameError::NoSuchKey)
        );

        ks.set(
            "src".into(),
            Bytes::from("val"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
        ks.set(
            "existing".into(),
            Bytes::from("keep"),
            None,
            SetCondition::Always,
        );

        // Missing source still errors even when destination exists.
        assert_eq!(
            ks.renamenx("missing", "existing"),
            Err(RenameError::NoSuchKey)
        );
        // Existing destination returns Ok(false) without overwriting.
        assert_eq!(ks.renamenx("src", "existing"), Ok(false));
        assert_eq!(ks.get_string("src").unwrap(), Some(Bytes::from("val")));
        assert_eq!(
            ks.get_string("existing").unwrap(),
            Some(Bytes::from("keep"))
        );
        // Same key returns Ok(false) when key exists.
        assert_eq!(ks.renamenx("src", "src"), Ok(false));

        // Renaming to a non-existent key succeeds and preserves TTL.
        assert_eq!(ks.renamenx("src", "dst"), Ok(true));
        assert!(!ks.exists("src"));
        assert_eq!(ks.get_string("dst").unwrap(), Some(Bytes::from("val")));
        assert!(matches!(ks.ttl("dst"), TtlResult::Seconds(_)));
    }
}
