//! Protobuf value storage and field-level scanning.

use std::time::Duration;

use bytes::Bytes;
use compact_str::CompactString;

use crate::glob::glob_match;
use crate::memory;
use crate::schema::SchemaRegistry;
use crate::time;
use crate::types::Value;

use super::{Entry, Keyspace, SetCondition, SetResult, WrongType};

/// Parameters for [`Keyspace::scan_proto_find`].
pub struct ProtoFindOpts<'a> {
    pub cursor: u64,
    pub count: usize,
    pub pattern: Option<&'a str>,
    pub type_name: Option<&'a str>,
    pub field_path: &'a str,
    pub field_value: &'a str,
}

impl Keyspace {
    /// Stores a protobuf value. No schema validation here — that's the
    /// server's responsibility. Follows the same pattern as `set()`, checking
    /// `condition` (`NX`/`XX`) in the same single hash lookup.
    pub fn proto_set(
        &mut self,
        key: String,
        type_name: String,
        data: Bytes,
        expire: Option<Duration>,
        condition: SetCondition,
    ) -> SetResult {
        let existing_idx = self.live_index(&key);
        match condition {
            SetCondition::Nx if existing_idx.is_some() => return SetResult::Blocked,
            SetCondition::Xx if existing_idx.is_none() => return SetResult::Blocked,
            _ => {}
        }

        let expires_at_ms = time::expiry_from_duration(expire);
        let has_expiry = expires_at_ms != time::NO_EXPIRY;
        let new_value = Value::Proto { type_name, data };
        let new_size = memory::entry_size(&key, &new_value);
        let new_total = new_size.saturating_add(if has_expiry {
            memory::expiry_entry_size(&key)
        } else {
            0
        });

        let old_size = existing_idx.map_or(0, |idx| self.entries[idx].entry_size(&key));
        let old_total = existing_idx.map_or(0, |idx| self.entries[idx].total_size(&key));
        let net_increase = new_total.saturating_sub(old_total);

        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(&key, net_increase) {
            return SetResult::OutOfMemory;
        }

        if let Some(idx) = existing_idx {
            let entry_opt = if self.evicted_total == evicted_before {
                self.entries.get_index_mut(idx).map(|(_, e)| e)
            } else {
                self.entries.get_mut(key.as_str())
            };
            if let Some(entry) = entry_opt {
                let had_expiry = entry.expires_at_ms != time::NO_EXPIRY;
                let old_value = std::mem::replace(&mut entry.value, new_value);
                entry.expires_at_ms = expires_at_ms;
                entry.touch(self.track_access);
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
        let entry = Entry::new_tracked(new_value, expires_at_ms, self.track_access);
        self.entries.insert(CompactString::from(key), entry);
        SetResult::Ok
    }

    /// Retrieves a proto value, returning `(type_name, data, remaining_ttl)`
    /// or `None`.
    ///
    /// The remaining TTL is `Some(duration)` if the key has an expiry set,
    /// or `None` for keys that never expire. This allows callers to preserve
    /// the TTL across read-modify-write cycles (e.g. SETFIELD/DELFIELD).
    ///
    /// Returns `Err(WrongType)` if the key holds a different value type.
    pub fn proto_get(
        &mut self,
        key: &str,
    ) -> Result<Option<(String, Bytes, Option<Duration>)>, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(None);
        };
        let entry = &mut self.entries[idx];
        let Value::Proto { type_name, data } = &entry.value else {
            return Err(WrongType);
        };
        let remaining = time::remaining_ms(entry.expires_at_ms).map(Duration::from_millis);
        let result = (type_name.clone(), data.clone(), remaining);
        entry.touch(self.track_access);
        Ok(Some(result))
    }

    /// Scans proto keys, returning those where `opts.field_path` equals
    /// `opts.field_value`. Delegates to [`Keyspace::scan_entries`] for O(count)
    /// backward-cursor iteration. Skips keys where field decoding fails.
    pub fn scan_proto_find(
        &self,
        opts: ProtoFindOpts<'_>,
        registry: &SchemaRegistry,
    ) -> (u64, Vec<String>) {
        self.scan_entries(opts.cursor, opts.count, |key, entry| {
            let Value::Proto { type_name, data } = &entry.value else {
                return false;
            };
            opts.type_name.is_none_or(|wanted| type_name == wanted)
                && opts.pattern.is_none_or(|pat| glob_match(pat, key))
                && registry
                    .get_field_str(type_name, data, opts.field_path)
                    .is_ok_and(|v| v == opts.field_value)
        })
    }

    /// Returns the protobuf message type name for a key, or `None` if
    /// the key doesn't exist.
    ///
    /// Returns `Err(WrongType)` if the key holds a non-proto value.
    pub fn proto_type(&mut self, key: &str) -> Result<Option<String>, WrongType> {
        let Some(idx) = self.live_index(key) else {
            return Ok(None);
        };
        let entry = &mut self.entries[idx];
        let Value::Proto { type_name, .. } = &entry.value else {
            return Err(WrongType);
        };
        let name = type_name.clone();
        entry.touch(self.track_access);
        Ok(Some(name))
    }
}
