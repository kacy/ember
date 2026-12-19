//! Hash operations: HSET, HGET, HDEL, HGETALL, HEXISTS, HLEN, HINCRBY,
//! HINCRBYFLOAT, HKEYS, HVALS, HMGET, HSCAN, and HRANDFIELD.

use bytes::Bytes;
use compact_str::CompactString;

use crate::memory;
use crate::time;
use crate::types::hash::HashValue;
use crate::types::Value;

use super::{
    format_float, Entry, IncrError, IncrFloatError, Keyspace, RandomSampleError, WriteError,
    WrongType,
};

fn empty_hash() -> Value {
    Value::Hash(Box::default())
}

impl Keyspace {
    /// Sets one or more field-value pairs in a hash.
    ///
    /// Creates the hash if the key doesn't exist. Returns the number of
    /// new fields added (fields that were updated don't count).
    pub fn hset(&mut self, key: &str, fields: &[(String, Bytes)]) -> Result<usize, WriteError> {
        if fields.is_empty() {
            return Ok(0);
        }
        let existing_hash = match self.live_index(key) {
            Some(idx) => match &self.entries[idx].value {
                Value::Hash(h) => Some(h.as_ref()),
                _ => return Err(WriteError::WrongType),
            },
            None => None,
        };
        let increase = HashValue::estimated_insert_increase(existing_hash, fields);
        self.edit_or_create(key, Value::as_hash_mut, empty_hash, increase, |hash| {
            let added = fields
                .iter()
                .filter(|(field, value)| {
                    hash.insert(CompactString::from(field.as_str()), value.clone())
                })
                .count();
            (added, true)
        })
    }

    /// Gets the value of a field in a hash.
    ///
    /// Returns `None` if the key or field doesn't exist.
    pub fn hget(&mut self, key: &str, field: &str) -> Result<Option<Bytes>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| hash.get_bytes(field))?
            .flatten())
    }

    /// Gets all field-value pairs from a hash.
    ///
    /// Returns an empty vec if the key doesn't exist.
    pub fn hgetall(&mut self, key: &str) -> Result<Vec<(String, Bytes)>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| {
                hash.iter_bytes().map(|(k, v)| (k.to_owned(), v)).collect()
            })?
            .unwrap_or_default())
    }

    /// Deletes one or more fields from a hash.
    ///
    /// Returns the fields that were actually removed.
    pub fn hdel(&mut self, key: &str, fields: &[String]) -> Result<Vec<String>, WrongType> {
        let removed = self.edit(key, Value::as_hash_mut, |hash| {
            let removed: Vec<String> = fields
                .iter()
                .filter(|field| hash.remove(field))
                .cloned()
                .collect();
            let changed = !removed.is_empty();
            (removed, changed)
        })?;
        Ok(removed.unwrap_or_default())
    }

    /// Checks if a field exists in a hash.
    pub fn hexists(&mut self, key: &str, field: &str) -> Result<bool, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| hash.contains_key(field))?
            .unwrap_or(false))
    }

    /// Returns the number of fields in a hash.
    pub fn hlen(&mut self, key: &str) -> Result<usize, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, HashValue::len)?
            .unwrap_or(0))
    }

    /// Increments a field's integer value by the given amount.
    ///
    /// Creates the hash and field if they don't exist, starting from 0.
    pub fn hincrby(&mut self, key: &str, field: &str, delta: i64) -> Result<i64, IncrError> {
        // 20 bytes holds any i64.
        self.hash_update(key, field, 20, |current| {
            let current = match current {
                Some(data) => std::str::from_utf8(data)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(IncrError::NotAnInteger)?,
                None => 0,
            };
            current.checked_add(delta).ok_or(IncrError::Overflow)
        })
    }

    /// Increments a field's float value by the given amount.
    ///
    /// If the field doesn't exist, it is created with the increment as its value.
    /// The stored value must be a valid float or the call returns an error.
    /// Returns the new value as a formatted string.
    pub fn hincrbyfloat(
        &mut self,
        key: &str,
        field: &str,
        delta: f64,
    ) -> Result<String, IncrFloatError> {
        self.hash_update(key, field, 32, |current| {
            let current = match current {
                Some(data) => std::str::from_utf8(data)
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                    .ok_or(IncrFloatError::NotAFloat)?,
                None => 0.0,
            };
            let new_val = current + delta;
            if !new_val.is_finite() {
                return Err(IncrFloatError::NanOrInfinity);
            }
            Ok(format_float(new_val))
        })
    }

    /// Replaces `field` with `update(current value)`, creating the hash and
    /// field as needed. Validates `update` BEFORE enforcing memory limits or
    /// mutating the keyspace so parse/overflow errors never trigger eviction
    /// or WATCH version bumps.
    fn hash_update<V: ToString, E: From<WriteError>>(
        &mut self,
        key: &str,
        field: &str,
        max_len: usize,
        update: impl FnOnce(Option<&[u8]>) -> Result<V, E>,
    ) -> Result<V, E> {
        let existing_idx = self.live_index(key);
        let (value, increase) = match existing_idx {
            Some(idx) => {
                let Value::Hash(ref hash) = self.entries[idx].value else {
                    return Err(WriteError::WrongType.into());
                };
                let value = update(hash.get(field))?;
                let increase = HashValue::estimated_single_increase(Some(hash), field, max_len);
                (value, increase)
            }
            None => {
                let value = update(None)?;
                let base = memory::entry_size(key, &empty_hash());
                let increase =
                    base.saturating_add(HashValue::estimated_single_increase(None, field, max_len));
                (value, increase)
            }
        };

        let encoded = Bytes::from(value.to_string());
        let evicted_before = self.evicted_total;
        if !self.enforce_memory_limit(key, increase) {
            return Err(WriteError::OutOfMemory.into());
        }

        if let Some(idx) = existing_idx {
            let idx = if self.evicted_total == evicted_before {
                idx
            } else {
                self.entries
                    .get_index_of(key)
                    .ok_or(WriteError::WrongType)?
            };
            let entry = &mut self.entries[idx];
            let old_size = entry.entry_size(key);
            let Value::Hash(ref mut hash) = entry.value else {
                return Err(WriteError::WrongType.into());
            };
            hash.insert(CompactString::from(field), encoded);
            entry.touch(self.track_access);
            let new_size = entry.entry_size(key);
            self.memory.adjust(old_size, new_size);
            self.bump_version(key);
            return Ok(value);
        }

        let mut hash = HashValue::default();
        hash.insert(CompactString::from(field), encoded);
        let new_value = Value::Hash(Box::new(hash));
        self.memory.add(key, &new_value);
        self.bump_version(key);
        self.entries.insert(
            CompactString::from(key),
            Entry::new_tracked(new_value, time::NO_EXPIRY, self.track_access),
        );
        Ok(value)
    }

    /// Returns all field names in a hash.
    pub fn hkeys(&mut self, key: &str) -> Result<Vec<String>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| {
                hash.iter().map(|(k, _)| k.to_owned()).collect()
            })?
            .unwrap_or_default())
    }

    /// Returns all values in a hash.
    pub fn hvals(&mut self, key: &str) -> Result<Vec<Bytes>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| {
                hash.iter_bytes().map(|(_, v)| v).collect()
            })?
            .unwrap_or_default())
    }

    /// Incrementally iterates fields of a hash.
    ///
    /// Returns the next cursor and a batch of field-value pairs. A returned
    /// cursor of `0` means the iteration is complete. Pattern matching
    /// (MATCH) filters on field names.
    pub fn scan_hash(
        &mut self,
        key: &str,
        cursor: u64,
        count: usize,
        pattern: Option<&str>,
    ) -> Result<(u64, Vec<(String, Bytes)>), WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| {
                hash.scan(cursor, count, pattern)
            })?
            .unwrap_or_else(|| (0, Vec::new())))
    }

    /// Gets multiple field values from a hash.
    ///
    /// Returns `None` for fields that don't exist.
    pub fn hmget(&mut self, key: &str, fields: &[String]) -> Result<Vec<Option<Bytes>>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| {
                fields.iter().map(|f| hash.get_bytes(f.as_str())).collect()
            })?
            .unwrap_or_else(|| vec![None; fields.len()]))
    }

    /// Returns random field(s) from a hash.
    ///
    /// - `count = None`: return one random field (no value, even if `with_values` is set)
    /// - `count > 0`: return up to count distinct fields
    /// - `count < 0`: return |count| fields, allowing duplicates
    pub fn hrandfield(
        &mut self,
        key: &str,
        count: Option<i64>,
        with_values: bool,
    ) -> Result<Vec<(String, Option<Bytes>)>, WrongType> {
        Ok(self
            .read_typed(key, Value::as_hash, |hash| {
                hash.rand_fields(count, with_values)
            })?
            .unwrap_or_default())
    }

    /// Like [`hrandfield`](Self::hrandfield), enforcing a `max_bytes` reply
    /// budget on negative-count (with-replacement) sampling.
    pub(crate) fn hrandfield_bounded(
        &mut self,
        key: &str,
        count: Option<i64>,
        with_values: bool,
        max_bytes: usize,
    ) -> Result<Vec<(String, Option<Bytes>)>, RandomSampleError> {
        match self.read_typed(key, Value::as_hash, |hash| {
            hash.rand_fields_bounded(count, with_values, max_bytes)
        })? {
            Some(Some(fields)) => Ok(fields),
            Some(None) => Err(RandomSampleError::ReplyTooLarge),
            None => Ok(Vec::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use crate::keyspace::{IncrError, Keyspace, SetCondition};

    #[test]
    fn hdel_on_a_large_hash_returns_all_its_memory() {
        let mut ks = Keyspace::new();
        let fields: Vec<(String, Bytes)> = (0..100)
            .map(|i| (format!("f{i}"), Bytes::from("v")))
            .collect();
        ks.hset("h", &fields).unwrap();
        let names: Vec<String> = fields.iter().map(|(f, _)| f.clone()).collect();
        ks.hdel("h", &names[..99]).unwrap();
        ks.del("h");
        assert_eq!(ks.stats().used_bytes, 0);
    }

    #[test]
    fn hset_creates_hash() {
        let mut ks = Keyspace::new();
        let count = ks
            .hset("h", &[("field1".into(), Bytes::from("value1"))])
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(ks.value_type("h"), "hash");
    }

    #[test]
    fn hset_returns_new_field_count() {
        let mut ks = Keyspace::new();
        // add two new fields
        let count = ks
            .hset(
                "h",
                &[
                    ("f1".into(), Bytes::from("v1")),
                    ("f2".into(), Bytes::from("v2")),
                ],
            )
            .unwrap();
        assert_eq!(count, 2);

        // update one, add one new
        let count = ks
            .hset(
                "h",
                &[
                    ("f1".into(), Bytes::from("updated")),
                    ("f3".into(), Bytes::from("v3")),
                ],
            )
            .unwrap();
        assert_eq!(count, 1); // only f3 is new
    }

    #[test]
    fn hget_returns_value() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("name".into(), Bytes::from("alice"))])
            .unwrap();
        let val = ks.hget("h", "name").unwrap();
        assert_eq!(val, Some(Bytes::from("alice")));
    }

    #[test]
    fn hget_missing_field_returns_none() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("a".into(), Bytes::from("1"))]).unwrap();
        assert_eq!(ks.hget("h", "b").unwrap(), None);
    }

    #[test]
    fn hget_missing_key_returns_none() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.hget("missing", "field").unwrap(), None);
    }

    #[test]
    fn hgetall_returns_all_fields() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
            ],
        )
        .unwrap();
        let mut fields = ks.hgetall("h").unwrap();
        fields.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0], ("a".into(), Bytes::from("1")));
        assert_eq!(fields[1], ("b".into(), Bytes::from("2")));
    }

    #[test]
    fn hdel_removes_fields() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
                ("c".into(), Bytes::from("3")),
            ],
        )
        .unwrap();
        let removed = ks.hdel("h", &["a".into(), "c".into()]).unwrap();
        assert_eq!(removed.len(), 2);
        assert!(removed.contains(&"a".into()));
        assert!(removed.contains(&"c".into()));
        assert_eq!(ks.hlen("h").unwrap(), 1);
    }

    #[test]
    fn hdel_auto_deletes_empty_hash() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("only".into(), Bytes::from("field"))])
            .unwrap();
        ks.hdel("h", &["only".into()]).unwrap();
        assert_eq!(ks.value_type("h"), "none");
    }

    #[test]
    fn hexists_returns_true_for_existing_field() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("field".into(), Bytes::from("val"))])
            .unwrap();
        assert!(ks.hexists("h", "field").unwrap());
    }

    #[test]
    fn hexists_returns_false_for_missing_field() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("a".into(), Bytes::from("1"))]).unwrap();
        assert!(!ks.hexists("h", "missing").unwrap());
    }

    #[test]
    fn hlen_returns_field_count() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
            ],
        )
        .unwrap();
        assert_eq!(ks.hlen("h").unwrap(), 2);
    }

    #[test]
    fn hlen_missing_key_returns_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.hlen("missing").unwrap(), 0);
    }

    #[test]
    fn hincrby_new_field() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("x".into(), Bytes::from("ignored"))])
            .unwrap();
        let val = ks.hincrby("h", "counter", 5).unwrap();
        assert_eq!(val, 5);
    }

    #[test]
    fn hincrby_existing_field() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("n".into(), Bytes::from("10"))]).unwrap();
        let val = ks.hincrby("h", "n", 3).unwrap();
        assert_eq!(val, 13);
    }

    #[test]
    fn hincrby_negative_delta() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("n".into(), Bytes::from("10"))]).unwrap();
        let val = ks.hincrby("h", "n", -7).unwrap();
        assert_eq!(val, 3);
    }

    #[test]
    fn hincrby_non_integer_returns_error() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("s".into(), Bytes::from("notanumber"))])
            .unwrap();
        assert_eq!(
            ks.hincrby("h", "s", 1).unwrap_err(),
            IncrError::NotAnInteger
        );
    }

    #[test]
    fn hkeys_returns_field_names() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("alpha".into(), Bytes::from("1")),
                ("beta".into(), Bytes::from("2")),
            ],
        )
        .unwrap();
        let mut keys = ks.hkeys("h").unwrap();
        keys.sort();
        assert_eq!(keys, vec!["alpha", "beta"]);
    }

    #[test]
    fn hvals_returns_values() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("x")),
                ("b".into(), Bytes::from("y")),
            ],
        )
        .unwrap();
        let mut vals = ks.hvals("h").unwrap();
        vals.sort();
        assert_eq!(vals, vec![Bytes::from("x"), Bytes::from("y")]);
    }

    #[test]
    fn hmget_returns_values_for_existing_fields() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
            ],
        )
        .unwrap();
        let vals = ks
            .hmget("h", &["a".into(), "missing".into(), "b".into()])
            .unwrap();
        assert_eq!(vals.len(), 3);
        assert_eq!(vals[0], Some(Bytes::from("1")));
        assert_eq!(vals[1], None);
        assert_eq!(vals[2], Some(Bytes::from("2")));
    }

    #[test]
    fn hash_on_string_key_returns_wrongtype() {
        let mut ks = Keyspace::new();
        ks.set(
            "s".into(),
            Bytes::from("string"),
            None,
            SetCondition::Always,
        );
        assert!(ks.hset("s", &[("f".into(), Bytes::from("v"))]).is_err());
        assert!(ks.hget("s", "f").is_err());
        assert!(ks.hgetall("s").is_err());
        assert!(ks.hdel("s", &["f".into()]).is_err());
        assert!(ks.hexists("s", "f").is_err());
        assert!(ks.hlen("s").is_err());
        assert!(ks.hincrby("s", "f", 1).is_err());
        assert!(ks.hkeys("s").is_err());
        assert!(ks.hvals("s").is_err());
        assert!(ks.hmget("s", &["f".into()]).is_err());
    }

    #[test]
    fn hincrby_overflow_returns_error() {
        let mut ks = Keyspace::new();
        // set field to near max
        ks.hset("h", &[("count".into(), Bytes::from(i64::MAX.to_string()))])
            .unwrap();

        // try to increment by 1 - should overflow
        let result = ks.hincrby("h", "count", 1);
        assert!(result.is_err());
    }

    #[test]
    fn hincrby_on_non_integer_returns_error() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("field".into(), Bytes::from("not_a_number"))])
            .unwrap();

        let result = ks.hincrby("h", "field", 1);
        assert!(result.is_err());
    }

    // --- scan_hash ---

    #[test]
    fn scan_hash_returns_all() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
                ("c".into(), Bytes::from("3")),
            ],
        )
        .unwrap();
        let (cursor, fields) = ks.scan_hash("h", 0, 100, None).unwrap();
        assert_eq!(cursor, 0);
        assert_eq!(fields.len(), 3);
    }

    #[test]
    fn scan_hash_missing_key() {
        let mut ks = Keyspace::new();
        let (cursor, fields) = ks.scan_hash("missing", 0, 10, None).unwrap();
        assert_eq!(cursor, 0);
        assert!(fields.is_empty());
    }

    #[test]
    fn scan_hash_wrong_type() {
        let mut ks = Keyspace::new();
        ks.set(
            "h".into(),
            Bytes::from("string"),
            None,
            SetCondition::Always,
        );
        assert!(ks.scan_hash("h", 0, 10, None).is_err());
    }

    #[test]
    fn scan_hash_with_pattern() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("name".into(), Bytes::from("alice")),
                ("age".into(), Bytes::from("30")),
                ("nickname".into(), Bytes::from("ali")),
            ],
        )
        .unwrap();
        let (_, fields) = ks.scan_hash("h", 0, 100, Some("n*")).unwrap();
        assert_eq!(fields.len(), 2);
        assert!(fields.iter().all(|(f, _)| f.starts_with('n')));
    }

    #[test]
    fn scan_hash_pagination() {
        let mut ks = Keyspace::new();
        let fields: Vec<(String, Bytes)> = (0..20)
            .map(|i| (format!("f{i}"), Bytes::from(format!("v{i}"))))
            .collect();
        ks.hset("h", &fields).unwrap();

        let mut collected = Vec::new();
        let mut cursor = 0u64;
        loop {
            let (next, batch) = ks.scan_hash("h", cursor, 5, None).unwrap();
            collected.extend(batch);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        assert_eq!(collected.len(), 20);
    }

    #[test]
    fn hash_auto_deleted_when_empty() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("f1".into(), Bytes::from("v1")),
                ("f2".into(), Bytes::from("v2")),
            ],
        )
        .unwrap();
        assert_eq!(ks.len(), 1);

        // delete all fields
        ks.hdel("h", &["f1".into(), "f2".into()]).unwrap();

        // hash should be auto-deleted
        assert_eq!(ks.len(), 0);
        assert!(!ks.exists("h"));
    }

    // --- hrandfield ---

    #[test]
    fn hrandfield_no_count_returns_single_field() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
                ("c".into(), Bytes::from("3")),
            ],
        )
        .unwrap();
        let result = ks.hrandfield("h", None, false).unwrap();
        assert_eq!(result.len(), 1);
        assert!(["a", "b", "c"].contains(&result[0].0.as_str()));
        // no count means no value, even with_values would be ignored
        assert!(result[0].1.is_none());
    }

    #[test]
    fn hrandfield_positive_count_distinct() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
                ("c".into(), Bytes::from("3")),
            ],
        )
        .unwrap();
        let result = ks.hrandfield("h", Some(2), false).unwrap();
        assert_eq!(result.len(), 2);
        // all returned should be valid fields
        for (f, v) in &result {
            assert!(["a", "b", "c"].contains(&f.as_str()));
            assert!(v.is_none());
        }
        // distinct
        let unique: std::collections::HashSet<_> = result.iter().map(|(f, _)| f).collect();
        assert_eq!(unique.len(), 2);
    }

    #[test]
    fn hrandfield_positive_count_capped_at_hash_size() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("a".into(), Bytes::from("1")),
                ("b".into(), Bytes::from("2")),
            ],
        )
        .unwrap();
        let result = ks.hrandfield("h", Some(10), false).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn hrandfield_negative_count_allows_duplicates() {
        let mut ks = Keyspace::new();
        ks.hset("h", &[("only".into(), Bytes::from("v"))]).unwrap();
        let result = ks.hrandfield("h", Some(-5), false).unwrap();
        assert_eq!(result.len(), 5);
        assert!(result.iter().all(|(f, _)| f == "only"));
    }

    #[test]
    fn hrandfield_with_values() {
        let mut ks = Keyspace::new();
        ks.hset(
            "h",
            &[
                ("field".into(), Bytes::from("value")),
                ("other".into(), Bytes::from("data")),
            ],
        )
        .unwrap();
        let result = ks.hrandfield("h", Some(2), true).unwrap();
        assert_eq!(result.len(), 2);
        for (f, v) in &result {
            assert!(["field", "other"].contains(&f.as_str()));
            assert!(v.is_some());
        }
    }

    #[test]
    fn hrandfield_missing_key_returns_empty() {
        let mut ks = Keyspace::new();
        assert!(ks.hrandfield("missing", None, false).unwrap().is_empty());
        assert!(ks.hrandfield("missing", Some(5), true).unwrap().is_empty());
    }

    #[test]
    fn hrandfield_wrong_type_returns_error() {
        let mut ks = Keyspace::new();
        ks.set("s".into(), Bytes::from("val"), None, SetCondition::Always);
        assert!(ks.hrandfield("s", None, false).is_err());
        assert!(ks.hrandfield("s", Some(0), false).is_err());
    }

    #[test]
    fn scan_full_hash_does_not_skip_during_concurrent_hdel() {
        let mut ks = Keyspace::new();
        let fields: Vec<(String, Bytes)> = (0..100)
            .map(|i| (format!("f{i}"), Bytes::from("v")))
            .collect();
        ks.hset("h", &fields).unwrap();

        let mut seen = std::collections::HashSet::new();
        let mut cursor = 0u64;
        let mut next_odd = 1;
        loop {
            let (next, batch) = ks.scan_hash("h", cursor, 7, None).unwrap();
            for (f, _) in batch {
                seen.insert(f);
            }
            if next == 0 {
                break;
            }
            cursor = next;
            for _ in 0..3 {
                if next_odd < 100 {
                    ks.hdel("h", &[format!("f{next_odd}")]).unwrap();
                    next_odd += 2;
                }
            }
        }
        for i in (0..100).step_by(2) {
            assert!(seen.contains(&format!("f{i}")), "f{i} was skipped");
        }
    }
}
