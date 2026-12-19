//! Dual-representation hash value for memory-efficient storage.
//!
//! Small hashes (≤32 fields) use a packed byte buffer for minimal per-field
//! overhead (6 bytes framing, contiguous memory). Larger hashes auto-promote
//! to an `IndexMap` for O(1) field access, O(count) `HSCAN`, and O(1)
//! `HRANDFIELD`.
//!
//! ## Packed format
//!
//! ```text
//! [num_fields: u16][{name_len: u16, name: bytes, val_len: u32, val: bytes}...]
//! ```
//!
//! All reads use checked accessors — a truncated or corrupt buffer causes
//! iteration to stop gracefully rather than panic.

use std::collections::HashMap;

use bytes::Bytes;
use compact_str::CompactString;
use indexmap::IndexMap;
use rand::Rng;
use smallvec::SmallVec;

use crate::glob::glob_match;
use crate::memory::{HASHMAP_BASE_OVERHEAD, HASHMAP_ENTRY_OVERHEAD, PACKED_HASH_ENTRY_OVERHEAD};

/// Hashes with more fields than this are stored as an `IndexMap`.
/// 32 balances linear-scan cost against hash-table overhead.
const COMPACT_THRESHOLD: usize = 32;

/// Size of the field count header in the packed buffer.
const HEADER_SIZE: usize = 2;

/// Whether a field fits the packed format, which stores the name length as
/// a u16 and the value length as a u32. Longer lengths would be truncated
/// and the buffer misread.
fn fits_packed(name: &str, value: &[u8]) -> bool {
    name.len() <= usize::from(u16::MAX) && u32::try_from(value.len()).is_ok()
}

/// A hash value stored as either a packed byte buffer or a full index map.
///
/// The internal representation is encapsulated so callers cannot construct
/// malformed packed buffers.
#[derive(Debug, Clone)]
pub struct HashValue(HashRepr);

#[derive(Debug, Clone)]
enum HashRepr {
    /// Packed byte buffer for small hashes (≤32 fields).
    Packed(Vec<u8>),
    /// Hash-indexed storage for large hashes. Promoted automatically
    /// when field count exceeds [`COMPACT_THRESHOLD`] or a field exceeds
    /// packed length limits.
    Full(FullHash),
}

type FieldMap = IndexMap<CompactString, Bytes, ahash::RandomState>;

/// The map form of a hash. Keeps a running count of field and value bytes
/// so its memory estimate is O(1).
#[derive(Debug, Clone, Default)]
struct FullHash {
    map: FieldMap,
    /// Total length of all field names and values.
    data_bytes: usize,
}

impl FullHash {
    /// Inserts or updates a field. Returns `true` if the field was newly added.
    fn insert(&mut self, field: CompactString, value: Bytes) -> bool {
        let field_len = field.len();
        let value_len = value.len();
        match self.map.insert(field, value) {
            Some(old) => {
                self.data_bytes = self.data_bytes - old.len() + value_len;
                false
            }
            None => {
                self.data_bytes += field_len + value_len;
                true
            }
        }
    }

    /// Removes a field using O(1) `swap_remove`. Returns `true` if it existed.
    fn remove(&mut self, field: &str) -> bool {
        let Some(old) = self.map.swap_remove(field) else {
            return false;
        };
        self.data_bytes -= field.len() + old.len();
        let cap = self.map.capacity();
        let len = self.map.len();
        if cap > 64 && len * 4 < cap {
            self.map.shrink_to(len.max(16));
        }
        true
    }

    #[inline]
    fn memory_usage(&self) -> usize {
        HASHMAP_BASE_OVERHEAD + self.map.len() * HASHMAP_ENTRY_OVERHEAD + self.data_bytes
    }
}

impl FromIterator<(CompactString, Bytes)> for FullHash {
    fn from_iter<I: IntoIterator<Item = (CompactString, Bytes)>>(iter: I) -> Self {
        let iter = iter.into_iter();
        let (lower, _) = iter.size_hint();
        let mut full = FullHash {
            map: IndexMap::with_capacity_and_hasher(lower, ahash::RandomState::default()),
            data_bytes: 0,
        };
        for (field, value) in iter {
            full.insert(field, value);
        }
        full
    }
}

impl Default for HashValue {
    fn default() -> Self {
        Self(HashRepr::Packed(vec![0, 0]))
    }
}

/// Reads a little-endian u16 at `offset`, returning `None` if out of bounds.
#[inline]
fn read_u16(buf: &[u8], offset: usize) -> Option<u16> {
    let end = offset.checked_add(2)?;
    let slice = buf.get(offset..end)?;
    Some(u16::from_le_bytes([slice[0], slice[1]]))
}

/// Reads a little-endian u32 at `offset`, returning `None` if out of bounds.
#[inline]
fn read_u32(buf: &[u8], offset: usize) -> Option<u32> {
    let end = offset.checked_add(4)?;
    let slice = buf.get(offset..end)?;
    Some(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

/// Writes a little-endian u16 at `offset`. Caller must ensure `offset + 2 <= buf.len()`.
#[inline]
fn write_u16(buf: &mut [u8], offset: usize, val: u16) {
    let bytes = val.to_le_bytes();
    buf[offset] = bytes[0];
    buf[offset + 1] = bytes[1];
}

impl HashValue {
    /// Returns the Redis `OBJECT ENCODING` name for this hash.
    #[inline]
    pub fn encoding_name(&self) -> &'static str {
        match self.0 {
            HashRepr::Packed(_) => "listpack",
            HashRepr::Full(_) => "hashtable",
        }
    }

    /// Returns `true` if this hash uses the packed byte-buffer representation.
    #[inline]
    pub fn is_packed(&self) -> bool {
        matches!(self.0, HashRepr::Packed(_))
    }

    /// Inserts or updates a field-value pair.
    ///
    /// Returns `true` if the field was newly added, `false` if an existing
    /// field's value was updated. Auto-promotes from packed to full storage
    /// when the field count exceeds [`COMPACT_THRESHOLD`].
    pub fn insert(&mut self, field: CompactString, value: Bytes) -> bool {
        // A field too long for the packed length prefixes goes in a map.
        if let HashRepr::Packed(buf) = &self.0 {
            if !fits_packed(&field, &value) {
                self.0 = HashRepr::Full(drain_packed_to_map(buf));
            }
        }
        let is_new = match &mut self.0 {
            HashRepr::Packed(buf) => {
                let field_str = field.as_str();
                let mut iter = PackedIter::new(buf);
                while let Some((offset, name, _)) = iter.next_with_offset() {
                    if name == field_str {
                        let next_offset = iter.offset;
                        rebuild_with_update(buf, offset, next_offset, field_str, &value);
                        return false;
                    }
                }
                // New field — append in place.
                let name_bytes = field_str.as_bytes();
                let name_len = name_bytes.len() as u16;
                let val_len = value.len() as u32;
                buf.extend_from_slice(&name_len.to_le_bytes());
                buf.extend_from_slice(name_bytes);
                buf.extend_from_slice(&val_len.to_le_bytes());
                buf.extend_from_slice(&value);
                if let Some(count) = read_u16(buf, 0) {
                    if let Some(new_count) = count.checked_add(1) {
                        write_u16(buf, 0, new_count);
                    }
                }
                true
            }
            HashRepr::Full(map) => return map.insert(field, value),
        };
        if let HashRepr::Packed(buf) = &self.0 {
            if let Some(count) = read_u16(buf, 0) {
                if count as usize > COMPACT_THRESHOLD {
                    self.0 = HashRepr::Full(drain_packed_to_map(buf));
                }
            }
        }
        is_new
    }

    /// Gets a field's value as a borrowed byte slice.
    pub fn get(&self, field: &str) -> Option<&[u8]> {
        match &self.0 {
            HashRepr::Packed(buf) => PackedIter::new(buf)
                .find(|&(name, _)| name == field)
                .map(|(_, val)| val),
            HashRepr::Full(full) => full.map.get(field).map(Bytes::as_ref),
        }
    }

    /// Gets a field's value as owned [`Bytes`].
    ///
    /// O(1) refcount bump for full hashes; copies only for packed hashes.
    pub fn get_bytes(&self, field: &str) -> Option<Bytes> {
        match &self.0 {
            HashRepr::Packed(buf) => PackedIter::new(buf)
                .find(|&(name, _)| name == field)
                .map(|(_, val)| Bytes::copy_from_slice(val)),
            HashRepr::Full(full) => full.map.get(field).cloned(),
        }
    }

    /// Removes a field. Returns `true` if it existed.
    pub fn remove(&mut self, field: &str) -> bool {
        match &mut self.0 {
            HashRepr::Packed(buf) => {
                let mut iter = PackedIter::new(buf);
                while let Some((offset, name, _)) = iter.next_with_offset() {
                    if name == field {
                        let next_offset = iter.offset;
                        buf.drain(offset..next_offset);
                        if let Some(count) = read_u16(buf, 0) {
                            write_u16(buf, 0, count.saturating_sub(1));
                        }
                        let cap = buf.capacity();
                        let len = buf.len();
                        if cap > 64 && len * 4 < cap {
                            buf.shrink_to(len.max(16));
                        }
                        return true;
                    }
                }
                false
            }
            HashRepr::Full(map) => map.remove(field),
        }
    }

    /// Checks if a field exists.
    pub fn contains_key(&self, field: &str) -> bool {
        match &self.0 {
            HashRepr::Packed(buf) => PackedIter::new(buf).any(|(name, _)| name == field),
            HashRepr::Full(full) => full.map.contains_key(field),
        }
    }

    /// Returns the number of fields.
    #[inline]
    pub fn len(&self) -> usize {
        match &self.0 {
            HashRepr::Packed(buf) => read_u16(buf, 0).unwrap_or(0) as usize,
            HashRepr::Full(full) => full.map.len(),
        }
    }

    /// Estimated memory used by the hash, excluding the keyspace entry.
    #[inline]
    pub fn memory_usage(&self) -> usize {
        match &self.0 {
            // Vec struct (24 bytes) plus the buffer.
            HashRepr::Packed(buf) => 24 + buf.len(),
            HashRepr::Full(full) => full.memory_usage(),
        }
    }

    /// Estimates worst-case memory increase for inserting `fields` into a hash
    /// (or into a new empty hash when `current` is `None`). Accounts for full
    /// map overhead and packed-to-full promotion.
    pub(crate) fn estimated_insert_increase(
        current: Option<&Self>,
        fields: &[(String, Bytes)],
    ) -> usize {
        let (cur_len, is_packed) = match current {
            Some(h) => (h.len(), h.is_packed()),
            None => (0, true),
        };
        let will_be_full = !is_packed
            || cur_len.saturating_add(fields.len()) > COMPACT_THRESHOLD
            || fields.iter().any(|(f, v)| !fits_packed(f, v));

        let per_field_overhead = if will_be_full {
            HASHMAP_ENTRY_OVERHEAD
        } else {
            PACKED_HASH_ENTRY_OVERHEAD
        };
        let promotion_cost = if is_packed && will_be_full {
            HASHMAP_BASE_OVERHEAD
                + cur_len.saturating_mul(HASHMAP_ENTRY_OVERHEAD - PACKED_HASH_ENTRY_OVERHEAD)
        } else {
            0
        };
        let fields_cost: usize = fields.iter().fold(0usize, |acc, (f, v)| {
            acc.saturating_add(f.len())
                .saturating_add(v.len())
                .saturating_add(per_field_overhead)
        });
        promotion_cost.saturating_add(fields_cost)
    }

    /// Estimates worst-case memory increase for inserting or updating a single
    /// field whose new value is at most `max_val_len` bytes.
    pub(crate) fn estimated_single_increase(
        current: Option<&Self>,
        field: &str,
        max_val_len: usize,
    ) -> usize {
        let (cur_len, is_packed) = match current {
            Some(h) => (h.len(), h.is_packed()),
            None => (0, true),
        };
        let will_be_full = !is_packed
            || cur_len.saturating_add(1) > COMPACT_THRESHOLD
            || field.len() > usize::from(u16::MAX);
        let per_field_overhead = if will_be_full {
            HASHMAP_ENTRY_OVERHEAD
        } else {
            PACKED_HASH_ENTRY_OVERHEAD
        };
        let promotion_cost = if is_packed && will_be_full {
            HASHMAP_BASE_OVERHEAD
                + cur_len.saturating_mul(HASHMAP_ENTRY_OVERHEAD - PACKED_HASH_ENTRY_OVERHEAD)
        } else {
            0
        };
        promotion_cost
            .saturating_add(field.len())
            .saturating_add(max_val_len)
            .saturating_add(per_field_overhead)
    }

    /// Returns `true` if the hash has no fields.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Iterates over all field-value pairs as borrowed slices.
    pub fn iter(&self) -> HashIter<'_> {
        match &self.0 {
            HashRepr::Packed(buf) => HashIter::Packed(PackedIter::new(buf)),
            HashRepr::Full(full) => HashIter::Full(full.map.iter()),
        }
    }

    /// Iterates over all field-value pairs yielding zero-copy [`Bytes`] for
    /// full hashes (and copying only for packed hashes).
    pub fn iter_bytes(&self) -> HashBytesIter<'_> {
        match &self.0 {
            HashRepr::Packed(buf) => HashBytesIter::Packed(PackedIter::new(buf)),
            HashRepr::Full(full) => HashBytesIter::Full(full.map.iter()),
        }
    }

    /// Incrementally scans fields walking backward from `len` down to `0` so
    /// concurrent `HDEL` (`swap_remove`) on `Full` hashes never skips live
    /// fields. O(count) on `Full`, bounded by [`COMPACT_THRESHOLD`] on `Packed`.
    pub(crate) fn scan(
        &self,
        cursor: u64,
        count: usize,
        pattern: Option<&str>,
    ) -> (u64, Vec<(String, Bytes)>) {
        let target = if count == 0 { 10 } else { count };
        match &self.0 {
            HashRepr::Full(full) => {
                let len = full.map.len();
                let mut position = match cursor {
                    0 => len,
                    c => usize::try_from(c).map_or(len, |c| c.min(len)),
                };
                let mut result = Vec::with_capacity(target.min(position));
                while position > 0 && result.len() < target {
                    position -= 1;
                    let Some((field, value)) = full.map.get_index(position) else {
                        break;
                    };
                    if pattern.is_none_or(|pat| glob_match(pat, field)) {
                        result.push((field.to_string(), value.clone()));
                    }
                }
                (position as u64, result)
            }
            HashRepr::Packed(buf) => {
                let entries: SmallVec<[(&str, &[u8]); COMPACT_THRESHOLD]> =
                    PackedIter::new(buf).collect();
                let len = entries.len();
                let mut position = match cursor {
                    0 => len,
                    c => usize::try_from(c).map_or(len, |c| c.min(len)),
                };
                let mut result = Vec::with_capacity(target.min(position));
                while position > 0 && result.len() < target {
                    position -= 1;
                    let (field, value) = entries[position];
                    if pattern.is_none_or(|pat| glob_match(pat, field)) {
                        result.push((field.to_owned(), Bytes::copy_from_slice(value)));
                    }
                }
                (position as u64, result)
            }
        }
    }

    /// Samples random fields from the hash without allocating an intermediate
    /// full copy of the hash.
    pub(crate) fn rand_fields(
        &self,
        count: Option<i64>,
        with_values: bool,
    ) -> Vec<(String, Option<Bytes>)> {
        self.rand_fields_bounded(count, with_values, usize::MAX)
            .unwrap_or_default()
    }

    /// Samples random fields from the hash, enforcing `max_bytes` on
    /// negative-count (with-replacement) sampling. Returns `None` if the
    /// sampled reply would exceed `max_bytes`.
    pub(crate) fn rand_fields_bounded(
        &self,
        count: Option<i64>,
        with_values: bool,
        max_bytes: usize,
    ) -> Option<Vec<(String, Option<Bytes>)>> {
        if self.is_empty() {
            return Some(Vec::new());
        }
        const ENTRY_OVERHEAD: usize = std::mem::size_of::<(String, Option<Bytes>)>();
        let mut rng = rand::rng();
        match &self.0 {
            HashRepr::Full(full) => {
                let len = full.map.len();
                let pick = |idx: usize, include_val: bool| {
                    full.map.get_index(idx).map(|(f, v)| {
                        (
                            f.to_string(),
                            if include_val { Some(v.clone()) } else { None },
                        )
                    })
                };
                match count {
                    None => Some(pick(rng.random_range(0..len), false).into_iter().collect()),
                    Some(0) => Some(Vec::new()),
                    Some(n) if n > 0 => {
                        let n = (n as usize).min(len);
                        Some(
                            rand::seq::index::sample(&mut rng, len, n)
                                .into_iter()
                                .filter_map(|i| pick(i, with_values))
                                .collect(),
                        )
                    }
                    Some(n) => {
                        let n = n.unsigned_abs() as usize;
                        if n.saturating_mul(ENTRY_OVERHEAD) > max_bytes {
                            return None;
                        }
                        let mut out = Vec::with_capacity(n.min(4096));
                        let mut total_bytes = 0usize;
                        for _ in 0..n {
                            let idx = rng.random_range(0..len);
                            if let Some((f, v)) = full.map.get_index(idx) {
                                let item_bytes = ENTRY_OVERHEAD
                                    .saturating_add(f.len())
                                    .saturating_add(if with_values { v.len() } else { 0 });
                                total_bytes = total_bytes.saturating_add(item_bytes);
                                if total_bytes > max_bytes {
                                    return None;
                                }
                                out.push((
                                    f.to_string(),
                                    if with_values { Some(v.clone()) } else { None },
                                ));
                            }
                        }
                        Some(out)
                    }
                }
            }
            HashRepr::Packed(buf) => {
                let entries: SmallVec<[(&str, &[u8]); COMPACT_THRESHOLD]> =
                    PackedIter::new(buf).collect();
                let len = entries.len();
                if len == 0 {
                    return Some(Vec::new());
                }
                let make = |(f, v): (&str, &[u8]), include_val: bool| {
                    (
                        f.to_owned(),
                        if include_val {
                            Some(Bytes::copy_from_slice(v))
                        } else {
                            None
                        },
                    )
                };
                match count {
                    None => Some(vec![make(entries[rng.random_range(0..len)], false)]),
                    Some(0) => Some(Vec::new()),
                    Some(n) if n > 0 => {
                        let n = (n as usize).min(len);
                        Some(
                            rand::seq::index::sample(&mut rng, len, n)
                                .into_iter()
                                .map(|i| make(entries[i], with_values))
                                .collect(),
                        )
                    }
                    Some(n) => {
                        let n = n.unsigned_abs() as usize;
                        if n.saturating_mul(ENTRY_OVERHEAD) > max_bytes {
                            return None;
                        }
                        let mut out = Vec::with_capacity(n.min(4096));
                        let mut total_bytes = 0usize;
                        for _ in 0..n {
                            let (f, v) = entries[rng.random_range(0..len)];
                            let item_bytes = ENTRY_OVERHEAD
                                .saturating_add(f.len())
                                .saturating_add(if with_values { v.len() } else { 0 });
                            total_bytes = total_bytes.saturating_add(item_bytes);
                            if total_bytes > max_bytes {
                                return None;
                            }
                            out.push(make((f, v), with_values));
                        }
                        Some(out)
                    }
                }
            }
        }
    }

    /// Converts to a standard `HashMap` for snapshot serialization.
    /// Zero-copy `Bytes::clone` for full hashes.
    pub fn to_hash_map(&self) -> HashMap<String, Bytes> {
        let mut out = HashMap::with_capacity(self.len());
        for (k, v) in self.iter_bytes() {
            out.insert(k.to_owned(), v);
        }
        out
    }
}

impl PartialEq for HashValue {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        self.iter()
            .all(|(k, v)| other.get(k).is_some_and(|ov| ov == v))
    }
}

/// Constructs a `HashValue` from a `HashMap`, choosing packed or full
/// representation based on field count and field sizes.
impl From<HashMap<String, Bytes>> for HashValue {
    fn from(map: HashMap<String, Bytes>) -> Self {
        if map.len() <= COMPACT_THRESHOLD && map.iter().all(|(k, v)| fits_packed(k, v)) {
            let cap = HEADER_SIZE
                + map
                    .iter()
                    .map(|(k, v)| PACKED_HASH_ENTRY_OVERHEAD + k.len() + v.len())
                    .sum::<usize>();
            let mut buf = Vec::with_capacity(cap);
            buf.extend_from_slice(&(map.len() as u16).to_le_bytes());
            for (k, v) in &map {
                let name_bytes = k.as_bytes();
                buf.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
                buf.extend_from_slice(name_bytes);
                buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
                buf.extend_from_slice(v);
            }
            Self(HashRepr::Packed(buf))
        } else {
            Self(HashRepr::Full(
                map.into_iter()
                    .map(|(k, v)| (CompactString::from(k), v))
                    .collect(),
            ))
        }
    }
}

/// Iterator over hash fields as borrowed slices.
pub enum HashIter<'a> {
    Packed(PackedIter<'a>),
    Full(indexmap::map::Iter<'a, CompactString, Bytes>),
}

impl<'a> Iterator for HashIter<'a> {
    type Item = (&'a str, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            HashIter::Packed(iter) => iter.next(),
            HashIter::Full(iter) => iter.next().map(|(k, v)| (k.as_str(), v.as_ref())),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            HashIter::Packed(iter) => iter.size_hint(),
            HashIter::Full(iter) => iter.size_hint(),
        }
    }
}

/// Iterator over hash fields yielding zero-copy [`Bytes`] for full hashes.
pub enum HashBytesIter<'a> {
    Packed(PackedIter<'a>),
    Full(indexmap::map::Iter<'a, CompactString, Bytes>),
}

impl<'a> Iterator for HashBytesIter<'a> {
    type Item = (&'a str, Bytes);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            HashBytesIter::Packed(iter) => iter.next().map(|(k, v)| (k, Bytes::copy_from_slice(v))),
            HashBytesIter::Full(iter) => iter.next().map(|(k, v)| (k.as_str(), v.clone())),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            HashBytesIter::Packed(iter) => iter.size_hint(),
            HashBytesIter::Full(iter) => iter.size_hint(),
        }
    }
}

/// Zero-copy iterator over the packed byte buffer.
///
/// All reads use checked accessors — if a buffer is truncated or corrupt,
/// iteration stops gracefully rather than panicking. Because iteration may
/// terminate early on malformed data, this iterator intentionally does NOT
/// implement `ExactSizeIterator`.
pub struct PackedIter<'a> {
    buf: &'a [u8],
    offset: usize,
    remaining: usize,
}

impl<'a> PackedIter<'a> {
    fn new(buf: &'a [u8]) -> Self {
        let count = read_u16(buf, 0).unwrap_or(0) as usize;
        PackedIter {
            buf,
            offset: HEADER_SIZE,
            remaining: count,
        }
    }

    /// Advances to the next field, returning `(entry_start_offset, name, value)`.
    fn next_with_offset(&mut self) -> Option<(usize, &'a str, &'a [u8])> {
        if self.remaining == 0 {
            return None;
        }
        let entry_start = self.offset;

        let name_len = read_u16(self.buf, self.offset)? as usize;
        self.offset = self.offset.checked_add(2)?;

        let name_end = self.offset.checked_add(name_len)?;
        let name_bytes = self.buf.get(self.offset..name_end)?;
        let name = std::str::from_utf8(name_bytes).ok()?;
        self.offset = name_end;

        let val_len = read_u32(self.buf, self.offset)? as usize;
        self.offset = self.offset.checked_add(4)?;

        let val_end = self.offset.checked_add(val_len)?;
        let val = self.buf.get(self.offset..val_end)?;
        self.offset = val_end;

        self.remaining -= 1;
        Some((entry_start, name, val))
    }
}

impl<'a> Iterator for PackedIter<'a> {
    type Item = (&'a str, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        self.next_with_offset().map(|(_, name, val)| (name, val))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Lower bound is 0 because checked accessors stop early on truncation.
        (0, Some(self.remaining))
    }
}

/// Replaces a single field entry in the packed buffer.
fn rebuild_with_update(
    buf: &mut Vec<u8>,
    field_start: usize,
    field_end: usize,
    name: &str,
    new_val: &[u8],
) {
    let name_bytes = name.as_bytes();
    let name_len = name_bytes.len() as u16;
    let val_len = new_val.len() as u32;

    let mut entry =
        Vec::with_capacity(PACKED_HASH_ENTRY_OVERHEAD + name_bytes.len() + new_val.len());
    entry.extend_from_slice(&name_len.to_le_bytes());
    entry.extend_from_slice(name_bytes);
    entry.extend_from_slice(&val_len.to_le_bytes());
    entry.extend_from_slice(new_val);

    buf.splice(field_start..field_end, entry);
    let cap = buf.capacity();
    let len = buf.len();
    if cap > 64 && len * 4 < cap {
        buf.shrink_to(len.max(16));
    }
}

/// Drains a packed buffer into a `FullHash` on promotion.
fn drain_packed_to_map(buf: &[u8]) -> FullHash {
    PackedIter::new(buf)
        .map(|(name, val)| (CompactString::from(name), Bytes::copy_from_slice(val)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_name_too_long_for_packed_format_is_kept_intact() {
        let mut hash = HashValue::default();
        hash.insert("small".into(), Bytes::from("1"));
        let long_name = "f".repeat(70_000);
        hash.insert(long_name.as_str().into(), Bytes::from("2"));

        assert_eq!(hash.len(), 2);
        assert_eq!(hash.get(&long_name), Some(&b"2"[..]));
        assert_eq!(hash.get("small"), Some(&b"1"[..]));
    }

    #[test]
    fn packed_insert_and_get() {
        let mut h = HashValue::default();
        assert!(h.insert("name".into(), Bytes::from("alice")));
        assert_eq!(h.get("name"), Some(b"alice".as_slice()));
        assert_eq!(h.get_bytes("name"), Some(Bytes::from("alice")));
        assert!(h.is_packed());
    }

    #[test]
    fn insert_reports_whether_field_is_new() {
        let mut h = HashValue::default();
        assert!(h.insert("k".into(), Bytes::from("v1")));
        assert!(!h.insert("k".into(), Bytes::from("v2")));
        assert_eq!(h.get("k"), Some(b"v2".as_slice()));
    }

    #[test]
    fn promotes_to_full_above_threshold() {
        let mut h = HashValue::default();
        for i in 0..=COMPACT_THRESHOLD {
            h.insert(format!("f{i}").into(), Bytes::from("v"));
        }
        assert!(!h.is_packed());
        assert_eq!(h.encoding_name(), "hashtable");
        for i in 0..=COMPACT_THRESHOLD {
            assert!(h.contains_key(&format!("f{i}")));
            assert_eq!(h.get_bytes(&format!("f{i}")), Some(Bytes::from("v")));
        }
    }

    #[test]
    fn remove_reports_existence() {
        let mut h = HashValue::default();
        h.insert("x".into(), Bytes::from("1"));
        assert!(h.remove("x"));
        assert!(!h.remove("x"));
        assert!(h.is_empty());
    }

    #[test]
    fn equality() {
        let mut a = HashValue::default();
        a.insert("x".into(), Bytes::from("1"));
        a.insert("y".into(), Bytes::from("2"));

        let mut b = HashValue::default();
        b.insert("y".into(), Bytes::from("2"));
        b.insert("x".into(), Bytes::from("1"));

        assert_eq!(a, b);
    }

    #[test]
    fn from_hashmap_small() {
        let mut map = HashMap::new();
        map.insert("a".into(), Bytes::from("1"));
        let h = HashValue::from(map);
        assert!(h.is_packed());
        assert_eq!(h.get("a"), Some(b"1".as_slice()));
    }

    #[test]
    fn from_hashmap_large() {
        let mut map = HashMap::new();
        for i in 0..=COMPACT_THRESHOLD {
            map.insert(format!("f{i}"), Bytes::from("v"));
        }
        let h = HashValue::from(map);
        assert!(!h.is_packed());
    }

    #[test]
    fn iter_yields_all_fields() {
        let mut h = HashValue::default();
        h.insert("a".into(), Bytes::from("1"));
        h.insert("b".into(), Bytes::from("2"));
        let mut fields: Vec<_> = h.iter().map(|(k, _)| k.to_string()).collect();
        fields.sort();
        assert_eq!(fields, vec!["a", "b"]);
    }

    #[test]
    fn remove_middle_field() {
        let mut h = HashValue::default();
        h.insert("a".into(), Bytes::from("1"));
        h.insert("b".into(), Bytes::from("2"));
        h.insert("c".into(), Bytes::from("3"));
        assert!(h.remove("b"));
        assert_eq!(h.len(), 2);
        assert_eq!(h.get("a"), Some(b"1".as_slice()));
        assert_eq!(h.get("b"), None);
        assert_eq!(h.get("c"), Some(b"3".as_slice()));
    }

    #[test]
    fn update_existing_field() {
        let mut h = HashValue::default();
        h.insert("k".into(), Bytes::from("short"));
        h.insert("k".into(), Bytes::from("a much longer value"));
        assert_eq!(h.get("k"), Some(b"a much longer value".as_slice()));
        assert_eq!(h.len(), 1);
    }

    #[test]
    fn empty_buffer_is_valid() {
        let h = HashValue::default();
        assert!(h.is_empty());
        assert_eq!(h.len(), 0);
        assert_eq!(h.get("anything"), None);
        assert_eq!(h.iter().count(), 0);
    }

    #[test]
    fn to_hash_map_roundtrip() {
        let mut h = HashValue::default();
        h.insert("x".into(), Bytes::from("1"));
        h.insert("y".into(), Bytes::from("2"));
        let map = h.to_hash_map();
        let h2 = HashValue::from(map);
        assert_eq!(h, h2);
    }

    #[test]
    fn truncated_buffer_does_not_panic() {
        let h = HashValue(HashRepr::Packed(vec![5, 0]));
        assert_eq!(h.get("anything"), None);
        assert_eq!(h.iter().count(), 0);
        assert_eq!(h.iter().size_hint(), (0, Some(5)));
    }

    #[test]
    fn full_hash_shrinks_when_sparse() {
        let mut h = HashValue::default();
        for i in 0..500 {
            h.insert(format!("f{i}").into(), Bytes::from_static(b"v"));
        }
        let peak_cap = match &h.0 {
            HashRepr::Full(full) => full.map.capacity(),
            HashRepr::Packed(_) => panic!("expected Full"),
        };
        for i in 0..490 {
            assert!(h.remove(&format!("f{i}")));
        }
        let now_cap = match &h.0 {
            HashRepr::Full(full) => full.map.capacity(),
            HashRepr::Packed(_) => panic!("expected Full"),
        };
        assert!(
            now_cap < peak_cap / 2,
            "full hash should shrink: peak={peak_cap}, now={now_cap}"
        );
    }

    #[test]
    fn rand_fields_bounded_enforces_byte_budget() {
        let mut h = HashValue::default();
        h.insert("k".into(), Bytes::from(vec![b'x'; 1024]));
        assert!(h.rand_fields_bounded(Some(-100), true, 4096).is_none());
        assert!(h.rand_fields_bounded(Some(-2), true, 4096).is_some());
    }
}
