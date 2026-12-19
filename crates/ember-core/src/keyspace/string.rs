//! String operations: GET, SET, INCR/DECR, APPEND, GETRANGE, SETRANGE,
//! GETDEL, GETSET, GETEX, MSETNX, and type/encoding inspection.

use std::time::Duration;

use bytes::Bytes;
use compact_str::CompactString;

use crate::memory;
use crate::time;
use crate::types::{self, normalize_range, Value};

use super::{
    format_float, AppendError, Entry, IncrError, IncrFloatError, Keyspace, SetResult, WriteError,
    WrongType, MAX_STRING_LEN,
};

/// Condition controlling whether `SET` creates or overwrites a key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SetCondition {
    /// Set unconditionally.
    #[default]
    Always,
    /// Only set if the key does not exist (`NX`).
    Nx,
    /// Only set if the key already exists (`XX`).
    Xx,
}

/// How `GETEX` should update a key's expiration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExpiryUpdate {
    /// Leave the existing TTL unchanged.
    #[default]
    Keep,
    /// Remove any existing TTL (`PERSIST`).
    Persist,
    /// Set a new TTL from now (`EX`/`PX`/`EXAT`/`PXAT`). A zero duration
    /// deletes the key immediately, matching Redis.
    Set(Duration),
}

impl Keyspace {
    /// Retrieves the string value for `key`, or `None` if missing/expired.
    ///
    /// Returns `Err(WrongType)` if the key holds a non-string value.
    /// Expired keys are removed lazily on access. Successful reads update
    /// the entry's last access time for LRU tracking and increment
    /// `keyspace_hits` / `keyspace_misses`.
    #[inline]
    pub fn get(&mut self, key: &str) -> Result<Option<Value>, WrongType> {
        let track_access = self.track_access;
        match self.entries.get_mut(key) {
            Some(e) if !e.is_expired() => {
                if !matches!(e.value, Value::String(_)) {
                    return Err(WrongType);
                }
                e.touch(track_access);
                self.keyspace_hits = self.keyspace_hits.wrapping_add(1);
                match &e.value {
                    Value::String(b) => Ok(Some(Value::String(b.clone()))),
                    _ => Err(WrongType),
                }
            }
            Some(_) => {
                self.expire_and_miss(key);
                Ok(None)
            }
            None => {
                self.keyspace_misses = self.keyspace_misses.wrapping_add(1);
                Ok(None)
            }
        }
    }

    /// Retrieves the raw `Bytes` for a string key, avoiding the `Value`
    /// enum wrapper. `Bytes::clone()` is a cheap refcount increment.
    ///
    /// Returns `Err(WrongType)` if the key holds a non-string value.
    /// Uses a single hash probe on live keys and maintains `keyspace_hits` /
    /// `keyspace_misses`.
    #[inline]
    pub fn get_string(&mut self, key: &str) -> Result<Option<Bytes>, WrongType> {
        let track_access = self.track_access;
        match self.entries.get_mut(key) {
            Some(e) if !e.is_expired() => {
                if !matches!(e.value, Value::String(_)) {
                    return Err(WrongType);
                }
                e.touch(track_access);
                self.keyspace_hits = self.keyspace_hits.wrapping_add(1);
                match &e.value {
                    Value::String(b) => Ok(Some(b.clone())),
                    _ => Err(WrongType),
                }
            }
            Some(_) => {
                self.expire_and_miss(key);
                Ok(None)
            }
            None => {
                self.keyspace_misses = self.keyspace_misses.wrapping_add(1);
                Ok(None)
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn expire_and_miss(&mut self, key: &str) {
        if let Some(idx) = self.entries.get_index_of(key) {
            self.remove_expired_index(idx);
        }
        self.keyspace_misses = self.keyspace_misses.wrapping_add(1);
    }

    /// Returns the internal encoding of the value at `key`, or `None` if missing.
    pub fn encoding(&mut self, key: &str) -> Option<&'static str> {
        let idx = self.live_index(key)?;
        Some(types::encoding_name(&self.entries[idx].value))
    }

    /// Returns the type name of the value at `key`, or `"none"` if missing.
    pub fn value_type(&mut self, key: &str) -> &'static str {
        match self.live_index(key) {
            Some(idx) => types::type_name(&self.entries[idx].value),
            None => "none",
        }
    }

    /// Stores a key-value pair with optional expiry and NX/XX condition.
    ///
    /// Uses a single hash probe on live overwrites (updating the entry in
    /// place without cloning `key` or constructing a new `CompactString`),
    /// and moves `key` directly on insert with zero extra heap allocation.
    pub fn set(
        &mut self,
        key: String,
        value: Bytes,
        expire: Option<Duration>,
        condition: SetCondition,
    ) -> SetResult {
        let new_size = key.len() + value.len() + memory::ENTRY_OVERHEAD;
        let expires_at_ms = time::expiry_from_duration(expire);
        let has_expiry = expires_at_ms != time::NO_EXPIRY;

        // Single probe: lazily remove any expired entry BEFORE checking memory
        // limits so an expired key at the same name cannot trigger false OOM
        // or evict live keys.
        let live_info = match self.entries.get_full(key.as_str()) {
            Some((idx, _, e)) if e.is_expired() => {
                self.remove_expired_index(idx);
                None
            }
            Some((idx, _, e)) => Some((
                idx,
                e.entry_size(&key),
                e.total_size(&key),
                e.expires_at_ms != time::NO_EXPIRY,
            )),
            None => None,
        };

        match condition {
            SetCondition::Always => {}
            SetCondition::Nx if live_info.is_some() => return SetResult::Blocked,
            SetCondition::Xx if live_info.is_none() => return SetResult::Blocked,
            SetCondition::Nx | SetCondition::Xx => {}
        }

        let new_total_size = new_size.saturating_add(if has_expiry {
            memory::expiry_entry_size(&key)
        } else {
            0
        });
        let old_total_size = live_info.map_or(0, |(_, _, total, _)| total);
        let net_increase = new_total_size.saturating_sub(old_total_size);
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(&key, net_increase) {
            return SetResult::OutOfMemory;
        }

        let new_value = Value::String(value);
        let last_access = if self.track_access {
            time::now_secs()
        } else {
            0
        };

        if let Some((idx, old_size, _, had_expiry)) = live_info {
            let entry_opt = if self.evicted_total == evicted_before {
                self.entries.get_index_mut(idx).map(|(_, e)| e)
            } else {
                self.entries.get_mut(key.as_str())
            };
            if let Some(entry) = entry_opt {
                let old_value = std::mem::replace(&mut entry.value, new_value);
                entry.expires_at_ms = expires_at_ms;
                entry.last_access_secs = last_access;
                self.memory.adjust(old_size, new_size);
                self.track_expiry(&key, had_expiry, has_expiry);
                self.bump_version(&key);
                self.defer_drop(old_value);
                return SetResult::Ok;
            }
        }

        self.memory.add(&key, &new_value);
        self.track_expiry(&key, false, has_expiry);
        self.bump_version(&key);
        let entry = Entry::with_parts(new_value, expires_at_ms, last_access);
        self.entries.insert(CompactString::from(key), entry);
        SetResult::Ok
    }

    /// Increments the integer value of a key by 1.
    ///
    /// If the key doesn't exist, it's initialized to 0 before incrementing.
    /// Returns the new value after the operation.
    pub fn incr(&mut self, key: &str) -> Result<i64, IncrError> {
        self.incr_by(key, 1)
    }

    /// Decrements the integer value of a key by 1.
    ///
    /// If the key doesn't exist, it's initialized to 0 before decrementing.
    /// Returns the new value after the operation.
    pub fn decr(&mut self, key: &str) -> Result<i64, IncrError> {
        self.incr_by(key, -1)
    }

    /// Adds `delta` to the current integer value of the key, creating it
    /// if necessary. Preserves any existing TTL in place.
    pub fn incr_by(&mut self, key: &str, delta: i64) -> Result<i64, IncrError> {
        let existing_idx = self.live_index(key);
        let current = match existing_idx {
            Some(idx) => match &self.entries[idx].value {
                Value::String(data) => std::str::from_utf8(data)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(IncrError::NotAnInteger)?,
                _ => return Err(IncrError::WrongType),
            },
            None => 0,
        };

        let new_val = current.checked_add(delta).ok_or(IncrError::Overflow)?;
        let new_bytes = Bytes::from(new_val.to_string());
        self.write_string_preserving_ttl(key, existing_idx, new_bytes)?;
        Ok(new_val)
    }

    /// Adds a float `delta` to the current value of the key, creating it
    /// if necessary. Preserves any existing TTL in place.
    pub fn incr_by_float(&mut self, key: &str, delta: f64) -> Result<String, IncrFloatError> {
        self.incr_by_float_with_expiry(key, delta).map(|(v, _)| v)
    }

    /// Like [`incr_by_float`](Self::incr_by_float), also returning the key's
    /// absolute Unix expiry timestamp in milliseconds (if any), captured
    /// atomically from the live entry so AOF emission cannot race with expiry.
    pub(crate) fn incr_by_float_with_expiry(
        &mut self,
        key: &str,
        delta: f64,
    ) -> Result<(String, Option<u64>), IncrFloatError> {
        let existing_idx = self.live_index(key);
        let (current, expires_at_ms) = match existing_idx {
            Some(idx) => {
                let entry = &self.entries[idx];
                let val = match &entry.value {
                    Value::String(data) => std::str::from_utf8(data)
                        .ok()
                        .and_then(|s| s.parse::<f64>().ok())
                        .ok_or(IncrFloatError::NotAFloat)?,
                    _ => return Err(IncrFloatError::WrongType),
                };
                (val, entry.expires_at_ms)
            }
            None => (0.0, time::NO_EXPIRY),
        };

        let new_val = current + delta;
        if !new_val.is_finite() {
            return Err(IncrFloatError::NanOrInfinity);
        }

        // Redis strips trailing zeros and formats whole numbers without decimals.
        let formatted = format_float(new_val);
        let new_bytes = Bytes::copy_from_slice(formatted.as_bytes());
        self.write_string_preserving_ttl(key, existing_idx, new_bytes)?;
        let expires_unix_ms = time::monotonic_to_unix_ms(expires_at_ms);
        Ok((formatted, expires_unix_ms))
    }

    /// Returns the value of a key and deletes it atomically.
    ///
    /// Returns `Ok(None)` if the key does not exist or has expired.
    /// Returns `Err(WrongType)` if the key holds a non-string value.
    pub fn getdel(&mut self, key: &str) -> Result<Option<Bytes>, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(None);
        };
        if !matches!(self.entries[idx].value, Value::String(_)) {
            return Err(WrongType);
        }
        let Some((_, entry)) = self.entries.swap_remove_index(idx) else {
            return Ok(None);
        };
        self.memory.remove(key, &entry.value);
        self.untrack_expiry(key, &entry);
        self.remove_version(key);
        match entry.value {
            Value::String(b) => Ok(Some(b)),
            _ => Err(WrongType),
        }
    }

    /// Atomically sets a key to a new value and returns the old value.
    ///
    /// Clears any existing TTL (matching Redis `GETSET` semantics).
    /// Returns `Ok(None)` if the key did not exist or had expired.
    /// Returns `Err(WrongType)` if the key holds a non-string value.
    pub fn getset(&mut self, key: &str, value: Bytes) -> Result<Option<Bytes>, WriteError> {
        let existing_idx = self.live_index(key);
        let old = match existing_idx {
            Some(idx) => match &self.entries[idx].value {
                Value::String(b) => Some(b.clone()),
                _ => return Err(WriteError::WrongType),
            },
            None => None,
        };

        let new_size = key.len() + value.len() + memory::ENTRY_OVERHEAD;
        let old_size = existing_idx.map_or(0, |idx| self.entries[idx].entry_size(key));
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, new_size.saturating_sub(old_size)) {
            return Err(WriteError::OutOfMemory);
        }

        let new_value = Value::String(value);
        if let Some(idx) = existing_idx {
            let entry_opt = if self.evicted_total == evicted_before {
                self.entries.get_index_mut(idx).map(|(_, e)| e)
            } else {
                self.entries.get_mut(key)
            };
            if let Some(entry) = entry_opt {
                let had_expiry = entry.expires_at_ms != time::NO_EXPIRY;
                entry.value = new_value;
                entry.expires_at_ms = time::NO_EXPIRY;
                entry.touch(self.track_access);
                self.memory.adjust(old_size, new_size);
                self.track_expiry(key, had_expiry, false);
                self.bump_version(key);
                return Ok(old);
            }
        }

        self.memory.add(key, &new_value);
        self.bump_version(key);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(new_value, time::NO_EXPIRY, self.track_access),
        );
        Ok(old)
    }

    /// Sets multiple keys only if none of them already exist.
    ///
    /// Checks all keys atomically before writing any. Returns `Ok(true)` and
    /// writes all pairs if no key exists, `Ok(false)` and writes nothing if
    /// any key is already present. Returns `Err(WriteError::OutOfMemory)`
    /// without writing anything if the pairs don't fit together.
    pub fn msetnx(&mut self, pairs: &[(String, Bytes)]) -> Result<bool, WriteError> {
        if pairs.is_empty() {
            return Ok(true);
        }
        for (key, _) in pairs {
            if self.live_index(key).is_some() {
                return Ok(false);
            }
        }
        let total: usize = pairs.iter().fold(0usize, |acc, (key, value)| {
            acc.saturating_add(key.len())
                .saturating_add(value.len())
                .saturating_add(memory::ENTRY_OVERHEAD)
        });
        if !self.enforce_memory_limit_for(&[], total) {
            return Err(WriteError::OutOfMemory);
        }
        for (key, value) in pairs {
            self.set(key.clone(), value.clone(), None, SetCondition::Always);
        }
        Ok(true)
    }

    /// Returns the value of a key and optionally updates its expiry.
    ///
    /// Returns `Ok(None)` if the key does not exist or has expired.
    /// Returns `Err(WrongType)` if the key holds a non-string value.
    pub fn getex(&mut self, key: &str, update: ExpiryUpdate) -> Result<Option<Bytes>, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(None);
        };
        let (bytes, had_expiry) = match &self.entries[idx].value {
            Value::String(b) => (
                b.clone(),
                self.entries[idx].expires_at_ms != time::NO_EXPIRY,
            ),
            _ => return Err(WrongType),
        };

        match update {
            ExpiryUpdate::Keep => {
                self.entries[idx].touch(self.track_access);
            }
            ExpiryUpdate::Set(Duration::ZERO) => {
                if let Some((_, entry)) = self.entries.swap_remove_index(idx) {
                    self.memory.remove(key, &entry.value);
                    self.untrack_expiry(key, &entry);
                    self.remove_version(key);
                }
            }
            ExpiryUpdate::Set(duration) => {
                let entry = &mut self.entries[idx];
                entry.expires_at_ms = time::expiry_from_duration(Some(duration));
                entry.touch(self.track_access);
                self.track_expiry(key, had_expiry, true);
                self.bump_version(key);
            }
            ExpiryUpdate::Persist => {
                let entry = &mut self.entries[idx];
                entry.expires_at_ms = time::NO_EXPIRY;
                entry.touch(self.track_access);
                self.track_expiry(key, had_expiry, false);
                if had_expiry {
                    self.bump_version(key);
                }
            }
        }

        Ok(Some(bytes))
    }

    /// Appends a value to an existing string key, or creates a new key if
    /// it doesn't exist. Enforces [`MAX_STRING_LEN`] (512 MB) and memory limits
    /// before allocating, and preserves any existing TTL in place. Returns the
    /// new string length.
    pub fn append(&mut self, key: &str, value: &[u8]) -> Result<usize, AppendError> {
        self.append_with_limit(key, value, MAX_STRING_LEN)
    }

    pub(crate) fn append_with_limit(
        &mut self,
        key: &str,
        value: &[u8],
        max_len: usize,
    ) -> Result<usize, AppendError> {
        let existing_idx = self.live_index(key);
        let old_len = match existing_idx {
            Some(idx) => match &self.entries[idx].value {
                Value::String(existing) => existing.len(),
                _ => return Err(AppendError::WrongType),
            },
            None => 0,
        };

        let new_len = old_len
            .checked_add(value.len())
            .filter(|&len| len <= max_len)
            .ok_or(AppendError::ExceedsMaxSize)?;
        let evicted_before = self.evicted_total;
        if !self.reserve_string_growth(key, existing_idx.is_some(), old_len, new_len) {
            return Err(AppendError::OutOfMemory);
        }

        if let Some(idx) = existing_idx {
            let idx = if self.evicted_total == evicted_before {
                idx
            } else {
                self.entries
                    .get_index_of(key)
                    .ok_or(AppendError::WrongType)?
            };
            let entry = &mut self.entries[idx];
            let old_size = entry.entry_size(key);
            let Value::String(ref existing) = entry.value else {
                return Err(AppendError::WrongType);
            };
            let mut new_data = Vec::with_capacity(new_len);
            new_data.extend_from_slice(existing);
            new_data.extend_from_slice(value);
            entry.value = Value::String(Bytes::from(new_data));
            entry.touch(self.track_access);
            let new_size = entry.entry_size(key);
            self.memory.adjust(old_size, new_size);
            self.bump_version(key);
            return Ok(new_len);
        }

        let new_value = Value::String(Bytes::copy_from_slice(value));
        self.memory.add(key, &new_value);
        self.bump_version(key);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(new_value, time::NO_EXPIRY, self.track_access),
        );
        Ok(new_len)
    }

    /// Returns the length of the string value stored at key.
    /// Returns 0 if the key does not exist.
    pub fn strlen(&mut self, key: &str) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_string, Bytes::len)?
            .unwrap_or(0))
    }

    /// Returns a substring of the string stored at key, determined by
    /// the offsets `start` and `end` (both inclusive). Negative offsets
    /// count from the end of the string (-1 is the last character).
    ///
    /// Returns an empty string if the key does not exist, or if the
    /// computed range is empty after clamping.
    pub fn getrange(&mut self, key: &str, start: i64, end: i64) -> Result<Bytes, WrongType> {
        Ok(self
            .read_typed(key, Value::as_string, |data| {
                let (s, e) = normalize_range(start, end, data.len() as i64);
                if s > e {
                    Bytes::new()
                } else {
                    data.slice(s as usize..=e as usize)
                }
            })?
            .unwrap_or_default())
    }

    /// Overwrites part of the string stored at key, starting at the
    /// specified byte offset. If the offset is beyond the current string
    /// length, the string is zero-padded. Creates the key if it doesn't
    /// exist. Returns the new string length.
    ///
    /// Preserves any existing TTL in place.
    pub fn setrange(
        &mut self,
        key: &str,
        offset: usize,
        value: &[u8],
    ) -> Result<usize, WriteError> {
        let existing_idx = self.live_index(key);
        let old_len = match existing_idx {
            Some(idx) => match &self.entries[idx].value {
                Value::String(data) => data.len(),
                _ => return Err(WriteError::WrongType),
            },
            None => 0,
        };

        // An empty value changes nothing and creates no key, as in Redis.
        if value.is_empty() {
            return Ok(old_len);
        }

        let needed = offset
            .checked_add(value.len())
            .ok_or(WriteError::OutOfMemory)?;
        let new_len = old_len.max(needed);
        let evicted_before = self.evicted_total;
        if !self.reserve_string_growth(key, existing_idx.is_some(), old_len, new_len) {
            return Err(WriteError::OutOfMemory);
        }

        let resolved_idx = match existing_idx {
            Some(idx) if self.evicted_total == evicted_before => Some(idx),
            Some(_) => self.entries.get_index_of(key),
            None => None,
        };

        let mut buf = Vec::with_capacity(new_len);
        if let Some(idx) = resolved_idx {
            let Value::String(ref existing) = self.entries[idx].value else {
                return Err(WriteError::WrongType);
            };
            let copy_len = existing.len().min(offset);
            buf.extend_from_slice(&existing[..copy_len]);
            if offset > existing.len() {
                buf.resize(offset, 0);
            }
            buf.extend_from_slice(value);
            if needed < existing.len() {
                buf.extend_from_slice(&existing[needed..]);
            }
        } else {
            buf.resize(offset, 0);
            buf.extend_from_slice(value);
        }

        let result_len = buf.len();
        self.apply_string_in_place(key, resolved_idx, Bytes::from(buf));
        Ok(result_len)
    }

    /// Writes `new_bytes` to a string key, enforcing memory limits and
    /// preserving any existing TTL in place.
    pub(super) fn write_string_preserving_ttl(
        &mut self,
        key: &str,
        existing_idx: Option<usize>,
        new_bytes: Bytes,
    ) -> Result<(), WriteError> {
        let old_size = existing_idx.map_or(0, |idx| self.entries[idx].entry_size(key));
        let new_size = key.len() + new_bytes.len() + memory::ENTRY_OVERHEAD;
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, new_size.saturating_sub(old_size)) {
            return Err(WriteError::OutOfMemory);
        }
        let resolved_idx = match existing_idx {
            Some(idx) if self.evicted_total == evicted_before => Some(idx),
            Some(_) => self.entries.get_index_of(key),
            None => None,
        };
        self.apply_string_in_place(key, resolved_idx, new_bytes);
        Ok(())
    }

    /// Commits `new_bytes` to `key` after memory limits have already been
    /// checked, updating an existing entry in place (preserving its TTL) or
    /// inserting a new entry without expiry.
    pub(super) fn apply_string_in_place(
        &mut self,
        key: &str,
        resolved_idx: Option<usize>,
        new_bytes: Bytes,
    ) {
        let new_value = Value::String(new_bytes);
        if let Some(idx) = resolved_idx {
            let entry = &mut self.entries[idx];
            let old_size = entry.entry_size(key);
            entry.value = new_value;
            entry.touch(self.track_access);
            let new_size = entry.entry_size(key);
            self.memory.adjust(old_size, new_size);
            self.bump_version(key);
            return;
        }
        self.memory.add(key, &new_value);
        self.bump_version(key);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(new_value, time::NO_EXPIRY, self.track_access),
        );
    }

    /// Makes room for the string at `key` to grow from `old_len` to
    /// `new_len` bytes, before the caller allocates it. Returns `false`
    /// when it doesn't fit.
    pub(super) fn reserve_string_growth(
        &mut self,
        key: &str,
        exists: bool,
        old_len: usize,
        new_len: usize,
    ) -> bool {
        let new_key_overhead = if exists {
            0
        } else {
            key.len() + memory::ENTRY_OVERHEAD
        };
        let increase = new_len
            .saturating_sub(old_len)
            .saturating_add(new_key_overhead);
        self.enforce_memory_limit(key, increase)
    }
}

#[cfg(test)]
mod tests {
    use std::thread;
    use std::time::Duration;

    use bytes::Bytes;

    use crate::keyspace::{
        format_float, AppendError, ExpiryUpdate, IncrError, IncrFloatError, Keyspace, SetCondition,
        SetResult, ShardConfig, TtlResult, WriteError, WrongType,
    };
    use crate::types::sorted_set::ZAddFlags;
    use crate::types::Value;

    #[test]
    fn set_and_get() {
        let mut ks = Keyspace::new();
        ks.set(
            "hello".into(),
            Bytes::from("world"),
            None,
            SetCondition::Always,
        );
        assert_eq!(
            ks.get("hello").unwrap(),
            Some(Value::String(Bytes::from("world")))
        );
    }

    #[test]
    fn get_string_tracks_hits_and_misses() {
        let mut ks = Keyspace::new();
        ks.set(
            "present".into(),
            Bytes::from("v"),
            None,
            SetCondition::Always,
        );
        ks.set(
            "expired".into(),
            Bytes::from("v"),
            Some(Duration::ZERO),
            SetCondition::Always,
        );

        assert_eq!(ks.get_string("present").unwrap(), Some(Bytes::from("v")));
        assert_eq!(ks.get_string("absent").unwrap(), None);
        assert_eq!(ks.get_string("expired").unwrap(), None);

        let stats = ks.stats();
        assert_eq!(stats.keyspace_hits, 1);
        assert_eq!(stats.keyspace_misses, 2);
    }

    #[test]
    fn get_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.get("nope").unwrap(), None);
    }

    #[test]
    fn overwrite_replaces_value() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("first"),
            None,
            SetCondition::Always,
        );
        ks.set(
            "key".into(),
            Bytes::from("second"),
            None,
            SetCondition::Always,
        );
        assert_eq!(
            ks.get("key").unwrap(),
            Some(Value::String(Bytes::from("second")))
        );
    }

    #[test]
    fn overwrite_clears_old_ttl() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("v1"),
            Some(Duration::from_secs(100)),
            SetCondition::Always,
        );
        ks.set("key".into(), Bytes::from("v2"), None, SetCondition::Always);
        assert_eq!(ks.ttl("key"), TtlResult::NoExpiry);
    }

    #[test]
    fn expired_key_returns_none() {
        let mut ks = Keyspace::new();
        ks.set(
            "temp".into(),
            Bytes::from("gone"),
            Some(Duration::from_millis(10)),
            SetCondition::Always,
        );
        thread::sleep(Duration::from_millis(30));
        assert_eq!(ks.get("temp").unwrap(), None);
        assert!(!ks.exists("temp"));
    }

    #[test]
    fn get_on_list_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        let mut list = std::collections::VecDeque::new();
        list.push_back(Bytes::from("item"));
        ks.restore(
            "mylist".into(),
            Value::List(list.into_iter().collect()),
            None,
        );

        assert!(ks.get("mylist").is_err());
    }

    #[test]
    fn value_type_returns_correct_types() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.value_type("missing"), "none");

        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert_eq!(ks.value_type("s"), "string");

        let mut list = std::collections::VecDeque::new();
        list.push_back(Bytes::from("item"));
        ks.restore("l".into(), Value::List(list.into_iter().collect()), None);
        assert_eq!(ks.value_type("l"), "list");

        ks.zadd("z", &[(1.0, "a".into())], &ZAddFlags::default())
            .unwrap();
        assert_eq!(ks.value_type("z"), "zset");
    }

    #[test]
    fn incr_new_key_defaults_to_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.incr("counter").unwrap(), 1);
        match ks.get("counter").unwrap() {
            Some(Value::String(data)) => assert_eq!(data, Bytes::from("1")),
            other => panic!("expected String(\"1\"), got {other:?}"),
        }
    }

    #[test]
    fn incr_existing_value() {
        let mut ks = Keyspace::new();
        ks.set("n".into(), Bytes::from("10"), None, SetCondition::Always);
        assert_eq!(ks.incr("n").unwrap(), 11);
    }

    #[test]
    fn decr_new_key_defaults_to_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.decr("counter").unwrap(), -1);
    }

    #[test]
    fn decr_existing_value() {
        let mut ks = Keyspace::new();
        ks.set("n".into(), Bytes::from("10"), None, SetCondition::Always);
        assert_eq!(ks.decr("n").unwrap(), 9);
    }

    #[test]
    fn incr_non_integer_returns_error() {
        let mut ks = Keyspace::new();
        ks.set(
            "s".into(),
            Bytes::from("notanum"),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.incr("s").unwrap_err(), IncrError::NotAnInteger);
    }

    #[test]
    fn incr_on_list_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        assert_eq!(ks.incr("list").unwrap_err(), IncrError::WrongType);
    }

    #[test]
    fn incr_overflow_returns_error() {
        let mut ks = Keyspace::new();
        ks.set(
            "max".into(),
            Bytes::from(i64::MAX.to_string()),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.incr("max").unwrap_err(), IncrError::Overflow);
    }

    #[test]
    fn decr_overflow_returns_error() {
        let mut ks = Keyspace::new();
        ks.set(
            "min".into(),
            Bytes::from(i64::MIN.to_string()),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.decr("min").unwrap_err(), IncrError::Overflow);
    }

    #[test]
    fn incr_preserves_ttl() {
        let mut ks = Keyspace::new();
        ks.set(
            "n".into(),
            Bytes::from("5"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
        ks.incr("n").unwrap();
        match ks.ttl("n") {
            TtlResult::Seconds(s) => assert!((58..=60).contains(&s)),
            other => panic!("expected TTL preserved, got {other:?}"),
        }
    }

    #[test]
    fn incr_at_max_value_overflows() {
        let mut ks = Keyspace::new();
        ks.set(
            "counter".into(),
            Bytes::from(i64::MAX.to_string()),
            None,
            SetCondition::Always,
        );

        let result = ks.incr("counter");
        assert!(matches!(result, Err(IncrError::Overflow)));
    }

    #[test]
    fn decr_at_min_value_underflows() {
        let mut ks = Keyspace::new();
        ks.set(
            "counter".into(),
            Bytes::from(i64::MIN.to_string()),
            None,
            SetCondition::Always,
        );

        let result = ks.decr("counter");
        assert!(matches!(result, Err(IncrError::Overflow)));
    }

    #[test]
    fn incr_by_float_basic() {
        let mut ks = Keyspace::new();
        ks.set("n".into(), Bytes::from("10.5"), None, SetCondition::Always);
        let result = ks.incr_by_float("n", 2.3).unwrap();
        let f: f64 = result.parse().unwrap();
        assert!((f - 12.8).abs() < 0.001);
    }

    #[test]
    fn incr_by_float_new_key() {
        let mut ks = Keyspace::new();
        let result = ks.incr_by_float("new", 2.72).unwrap();
        let f: f64 = result.parse().unwrap();
        assert!((f - 2.72).abs() < 0.001);
    }

    #[test]
    fn incr_by_float_negative() {
        let mut ks = Keyspace::new();
        ks.set("n".into(), Bytes::from("10"), None, SetCondition::Always);
        let result = ks.incr_by_float("n", -3.5).unwrap();
        let f: f64 = result.parse().unwrap();
        assert!((f - 6.5).abs() < 0.001);
    }

    #[test]
    fn incr_by_float_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("mylist", &[Bytes::from("a")]).unwrap();
        let err = ks.incr_by_float("mylist", 1.0).unwrap_err();
        assert_eq!(err, IncrFloatError::WrongType);
    }

    #[test]
    fn incr_by_float_not_a_float() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("hello"), None, SetCondition::Always);
        let err = ks.incr_by_float("s", 1.0).unwrap_err();
        assert_eq!(err, IncrFloatError::NotAFloat);
    }

    #[test]
    fn append_to_existing_key() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("hello"),
            None,
            SetCondition::Always,
        );
        let len = ks.append("key", b" world").unwrap();
        assert_eq!(len, 11);
        assert_eq!(
            ks.get("key").unwrap(),
            Some(Value::String(Bytes::from("hello world")))
        );
    }

    #[test]
    fn append_to_new_key() {
        let mut ks = Keyspace::new();
        let len = ks.append("new", b"value").unwrap();
        assert_eq!(len, 5);
        assert_eq!(
            ks.get("new").unwrap(),
            Some(Value::String(Bytes::from("value")))
        );
    }

    #[test]
    fn append_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("mylist", &[Bytes::from("a")]).unwrap();
        let err = ks.append("mylist", b"value").unwrap_err();
        assert_eq!(err, AppendError::WrongType);
    }

    #[test]
    fn append_rejects_exceeding_max_string_len() {
        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("12345"), None, SetCondition::Always);
        assert_eq!(ks.append_with_limit("k", b"678", 8), Ok(8));
        assert_eq!(
            ks.append_with_limit("k", b"9", 8),
            Err(AppendError::ExceedsMaxSize)
        );
        assert_eq!(ks.get_string("k").unwrap(), Some(Bytes::from("12345678")));
    }

    #[test]
    fn strlen_existing_key() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("hello"),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.strlen("key").unwrap(), 5);
    }

    #[test]
    fn strlen_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.strlen("missing").unwrap(), 0);
    }

    #[test]
    fn strlen_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("mylist", &[Bytes::from("a")]).unwrap();
        let err = ks.strlen("mylist").unwrap_err();
        assert_eq!(err, WrongType);
    }

    #[test]
    fn empty_string_key_works() {
        let mut ks = Keyspace::new();
        ks.set("".into(), Bytes::from("value"), None, SetCondition::Always);
        assert_eq!(
            ks.get("").unwrap(),
            Some(Value::String(Bytes::from("value")))
        );
        assert!(ks.exists(""));
    }

    #[test]
    fn empty_value_works() {
        let mut ks = Keyspace::new();
        ks.set("key".into(), Bytes::from(""), None, SetCondition::Always);
        assert_eq!(ks.get("key").unwrap(), Some(Value::String(Bytes::from(""))));
    }

    #[test]
    fn binary_data_in_value() {
        let mut ks = Keyspace::new();
        let binary = Bytes::from(vec![0u8, 1, 2, 255, 0, 128]);
        ks.set("binary".into(), binary.clone(), None, SetCondition::Always);
        assert_eq!(ks.get("binary").unwrap(), Some(Value::String(binary)));
    }

    // --- getrange ---

    #[test]
    fn getrange_basic() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("Hello, World!"),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.getrange("key", 0, 4).unwrap(), Bytes::from("Hello"));
        assert_eq!(ks.getrange("key", 7, 11).unwrap(), Bytes::from("World"));
    }

    #[test]
    fn getrange_negative_indices() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("Hello"),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.getrange("key", -3, -1).unwrap(), Bytes::from("llo"));
        assert_eq!(ks.getrange("key", 0, -2).unwrap(), Bytes::from("Hell"));
    }

    #[test]
    fn getrange_out_of_bounds() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("Hello"),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.getrange("key", 0, 100).unwrap(), Bytes::from("Hello"));
        assert_eq!(ks.getrange("key", 3, 1).unwrap(), Bytes::new());
    }

    #[test]
    fn getrange_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.getrange("nope", 0, 10).unwrap(), Bytes::new());
    }

    #[test]
    fn getrange_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        assert!(ks.getrange("list", 0, 1).is_err());
    }

    #[test]
    fn getrange_empty_string() {
        let mut ks = Keyspace::new();
        ks.set("key".into(), Bytes::from(""), None, SetCondition::Always);
        assert_eq!(ks.getrange("key", 0, 0).unwrap(), Bytes::new());
    }

    // --- setrange ---

    #[test]
    fn setrange_basic() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("Hello World"),
            None,
            SetCondition::Always,
        );
        let len = ks.setrange("key", 6, b"Redis").unwrap();
        assert_eq!(len, 11);
        assert_eq!(
            ks.get("key").unwrap(),
            Some(Value::String(Bytes::from("Hello Redis")))
        );
    }

    #[test]
    fn setrange_zero_padding() {
        let mut ks = Keyspace::new();
        let len = ks.setrange("key", 5, b"Hi").unwrap();
        assert_eq!(len, 7);
        let val = match ks.get("key").unwrap() {
            Some(Value::String(b)) => b,
            other => panic!("expected String, got {other:?}"),
        };
        assert_eq!(&val[..5], &[0, 0, 0, 0, 0]);
        assert_eq!(&val[5..], b"Hi");
    }

    #[test]
    fn setrange_extends_string() {
        let mut ks = Keyspace::new();
        ks.set("key".into(), Bytes::from("abc"), None, SetCondition::Always);
        let len = ks.setrange("key", 3, b"def").unwrap();
        assert_eq!(len, 6);
        assert_eq!(
            ks.get("key").unwrap(),
            Some(Value::String(Bytes::from("abcdef")))
        );
    }

    #[test]
    fn setrange_preserves_ttl() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("hello"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
        ks.setrange("key", 0, b"jello").unwrap();
        match ks.ttl("key") {
            TtlResult::Seconds(s) => assert!((58..=60).contains(&s)),
            other => panic!("expected TTL preserved, got {other:?}"),
        }
    }

    #[test]
    fn setrange_overflow_returns_oom_without_panicking() {
        let mut ks = Keyspace::new();
        ks.set(
            "key".into(),
            Bytes::from("hello"),
            None,
            SetCondition::Always,
        );
        assert_eq!(
            ks.setrange("key", usize::MAX, b"x"),
            Err(WriteError::OutOfMemory)
        );
    }

    #[test]
    fn setrange_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        let err = ks.setrange("list", 0, b"val").unwrap_err();
        assert_eq!(err, WriteError::WrongType);
    }

    // --- encoding ---

    #[test]
    fn encoding_int() {
        let mut ks = Keyspace::new();
        ks.set("n".into(), Bytes::from("42"), None, SetCondition::Always);
        assert_eq!(ks.encoding("n"), Some("int"));
    }

    #[test]
    fn encoding_embstr() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("short"), None, SetCondition::Always);
        assert_eq!(ks.encoding("s"), Some("embstr"));
    }

    #[test]
    fn encoding_raw() {
        let mut ks = Keyspace::new();
        let long = "a".repeat(30);
        ks.set("s".into(), Bytes::from(long), None, SetCondition::Always);
        assert_eq!(ks.encoding("s"), Some("raw"));
    }

    #[test]
    fn encoding_missing_key() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.encoding("nope"), None);
    }

    #[test]
    fn encoding_list() {
        let mut ks = Keyspace::new();
        ks.lpush("l", &[Bytes::from("a")]).unwrap();
        assert_eq!(ks.encoding("l"), Some("listpack"));
    }

    #[test]
    fn encoding_set() {
        let mut ks = Keyspace::new();
        ks.sadd("s", &["member".into()]).unwrap();
        assert_eq!(ks.encoding("s"), Some("hashtable"));
    }

    #[test]
    fn encoding_sorted_set() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(1.0, "a".into())], &ZAddFlags::default())
            .unwrap();
        assert_eq!(ks.encoding("z"), Some("skiplist"));
    }

    #[test]
    fn encoding_hash_compact() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("field".into(), Bytes::from("val"))])
            .unwrap();
        assert_eq!(ks.encoding("h"), Some("listpack"));
    }

    #[test]
    fn format_float_integers() {
        assert_eq!(format_float(10.0), "10");
        assert_eq!(format_float(0.0), "0");
        assert_eq!(format_float(-0.0), "0");
        assert_eq!(format_float(-5.0), "-5");
    }

    #[test]
    fn format_float_at_two_to_the_63() {
        assert_eq!(format_float(9223372036854775808.0), "9223372036854775808");
        assert_eq!(format_float(-9223372036854775808.0), "-9223372036854775808");
    }

    #[test]
    fn format_float_decimals() {
        assert_eq!(format_float(2.72), "2.72");
        assert_eq!(format_float(10.5), "10.5");
    }

    #[test]
    fn getdel_returns_value_and_removes_key() {
        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("hello"), None, SetCondition::Always);
        let val = ks.getdel("k").unwrap();
        assert_eq!(val, Some(Bytes::from("hello")));
        assert!(!ks.exists("k"));
        assert_eq!(ks.stats().used_bytes, 0);
    }

    #[test]
    fn getdel_missing_key_returns_none() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.getdel("nope").unwrap(), None);
    }

    #[test]
    fn getdel_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(1.0, "a".into())], &ZAddFlags::default())
            .unwrap();
        assert!(ks.getdel("z").is_err());
    }

    #[test]
    fn getex_no_option_leaves_ttl_unchanged() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from("v"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
        let ttl_before = ks.ttl("k");
        let val = ks.getex("k", ExpiryUpdate::Keep).unwrap();
        assert_eq!(val, Some(Bytes::from("v")));
        let ttl_after = ks.ttl("k");
        assert!(matches!(ttl_before, TtlResult::Seconds(_)));
        assert!(matches!(ttl_after, TtlResult::Seconds(_)));
    }

    #[test]
    fn getex_persist_clears_ttl() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from("v"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
        let val = ks.getex("k", ExpiryUpdate::Persist).unwrap();
        assert_eq!(val, Some(Bytes::from("v")));
        assert!(matches!(ks.ttl("k"), TtlResult::NoExpiry));
    }

    #[test]
    fn getex_set_new_ttl() {
        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
        let val = ks
            .getex("k", ExpiryUpdate::Set(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(val, Some(Bytes::from("v")));
        assert!(matches!(ks.ttl("k"), TtlResult::Seconds(_)));
    }

    #[test]
    fn getex_with_a_zero_ttl_deletes_the_key() {
        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("v"), None, SetCondition::Always);
        let val = ks.getex("k", ExpiryUpdate::Set(Duration::ZERO)).unwrap();
        assert_eq!(val, Some(Bytes::from("v")));
        assert!(!ks.exists("k"));
    }

    #[test]
    fn getex_missing_key_returns_none() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.getex("nope", ExpiryUpdate::Keep).unwrap(), None);
    }

    // --- getset ---

    #[test]
    fn getset_returns_old_value_and_sets_new() {
        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("old"), None, SetCondition::Always);
        let old = ks.getset("k", Bytes::from("new")).unwrap();
        assert_eq!(old, Some(Bytes::from("old")));
        assert_eq!(
            ks.get("k").unwrap(),
            Some(Value::String(Bytes::from("new")))
        );
    }

    #[test]
    fn getset_missing_key_returns_none_and_sets_value() {
        let mut ks = Keyspace::new();
        let old = ks.getset("k", Bytes::from("v")).unwrap();
        assert_eq!(old, None);
        assert_eq!(ks.get("k").unwrap(), Some(Value::String(Bytes::from("v"))));
    }

    #[test]
    fn getset_clears_existing_ttl() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from("old"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
        assert!(matches!(ks.ttl("k"), TtlResult::Seconds(_)));
        let _ = ks.getset("k", Bytes::from("new")).unwrap();
        assert!(matches!(ks.ttl("k"), TtlResult::NoExpiry));
    }

    #[test]
    fn getset_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.zadd("z", &[(1.0, "a".into())], &ZAddFlags::default())
            .unwrap();
        assert!(ks.getset("z", Bytes::from("v")).is_err());
    }

    fn full_keyspace() -> Keyspace {
        Keyspace::with_config(ShardConfig {
            max_memory: Some(1),
            ..ShardConfig::default()
        })
    }

    #[test]
    fn getset_reports_out_of_memory() {
        let mut ks = full_keyspace();
        assert_eq!(
            ks.getset("k", Bytes::from("v")),
            Err(WriteError::OutOfMemory)
        );
        assert!(!ks.exists("k"));
    }

    #[test]
    fn msetnx_out_of_memory_writes_nothing() {
        let mut ks = full_keyspace();
        let pairs = [
            ("a".to_owned(), Bytes::from("1")),
            ("b".to_owned(), Bytes::from("2")),
        ];
        assert_eq!(ks.msetnx(&pairs), Err(WriteError::OutOfMemory));
        assert!(!ks.exists("a") && !ks.exists("b"));
    }

    // --- msetnx ---

    #[test]
    fn msetnx_all_new_keys_returns_true_and_sets() {
        let mut ks = Keyspace::new();
        let pairs = vec![
            ("a".to_owned(), Bytes::from("1")),
            ("b".to_owned(), Bytes::from("2")),
        ];
        assert_eq!(ks.msetnx(&pairs), Ok(true));
        assert_eq!(ks.get("a").unwrap(), Some(Value::String(Bytes::from("1"))));
        assert_eq!(ks.get("b").unwrap(), Some(Value::String(Bytes::from("2"))));
    }

    #[test]
    fn msetnx_any_existing_returns_false_and_no_changes() {
        let mut ks = Keyspace::new();
        ks.set(
            "a".into(),
            Bytes::from("existing"),
            None,
            SetCondition::Always,
        );
        let pairs = vec![
            ("a".to_owned(), Bytes::from("new")),
            ("b".to_owned(), Bytes::from("2")),
        ];
        assert_eq!(ks.msetnx(&pairs), Ok(false));
        assert_eq!(
            ks.get("a").unwrap(),
            Some(Value::String(Bytes::from("existing")))
        );
        assert_eq!(ks.get("b").unwrap(), None);
    }

    #[test]
    fn msetnx_empty_pairs_returns_true() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.msetnx(&[]), Ok(true));
    }

    #[test]
    fn set_nx_and_xx_conditions() {
        let mut ks = Keyspace::new();
        assert_eq!(
            ks.set("k".into(), Bytes::from("1"), None, SetCondition::Xx),
            SetResult::Blocked
        );
        assert_eq!(
            ks.set("k".into(), Bytes::from("1"), None, SetCondition::Nx),
            SetResult::Ok
        );
        assert_eq!(
            ks.set("k".into(), Bytes::from("2"), None, SetCondition::Nx),
            SetResult::Blocked
        );
        assert_eq!(
            ks.set("k".into(), Bytes::from("2"), None, SetCondition::Xx),
            SetResult::Ok
        );
        assert_eq!(ks.get_string("k").unwrap(), Some(Bytes::from("2")));
    }

    #[test]
    fn set_overwriting_expired_entry_reclaims_memory_before_limit_check() {
        let payload = Bytes::from(vec![b'a'; 1024]);
        let entry_bytes = 1
            + payload.len()
            + crate::memory::ENTRY_OVERHEAD
            + crate::memory::expiry_entry_size("k");
        // Fit one entry comfortably, but not two.
        let max_memory = (entry_bytes + 64) * 100 / crate::memory::MEMORY_SAFETY_MARGIN_PERCENT;
        let mut ks = Keyspace::with_config(ShardConfig {
            max_memory: Some(max_memory),
            ..ShardConfig::default()
        });

        assert_eq!(
            ks.set(
                "k".into(),
                payload.clone(),
                Some(Duration::from_millis(1)),
                SetCondition::Always,
            ),
            SetResult::Ok
        );
        thread::sleep(Duration::from_millis(15));

        // Re-setting `k` after expiry must reclaim the expired entry's memory
        // BEFORE enforcing max_memory (regression for H-19 / M-13).
        assert_eq!(
            ks.set("k".into(), payload, None, SetCondition::Always),
            SetResult::Ok
        );
        assert_eq!(ks.len(), 1);
    }
}
