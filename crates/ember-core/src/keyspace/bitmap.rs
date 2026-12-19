//! Bitmap operations on string-typed keys.
//!
//! Bitmaps are not a separate data type — they use `Value::String(Bytes)`
//! with big-endian bit ordering (Redis compatible): bit 0 is the most
//! significant bit of byte 0.

use std::ops::RangeInclusive;

use bytes::Bytes;
use ember_protocol::command::{BitOpKind, BitRange, BitRangeUnit};

use crate::memory;
use crate::types::Value;

use super::{Keyspace, SetCondition, SetResult, WriteError, WrongType};

impl Keyspace {
    /// Returns the bit at `offset` in the string stored at `key`.
    ///
    /// Bit ordering is big-endian: byte `offset / 8`, bit position
    /// `7 - (offset % 8)`. Returns 0 for missing keys or offsets
    /// beyond the string's length.
    pub fn getbit(&mut self, key: &str, offset: u64) -> Result<u8, WrongType> {
        Ok(self
            .read_typed(key, Value::as_string, |data| {
                let byte_idx = (offset / 8) as usize;
                if byte_idx >= data.len() {
                    return 0;
                }
                let bit_pos = 7 - (offset % 8) as u32;
                (data[byte_idx] >> bit_pos) & 1
            })?
            .unwrap_or(0))
    }

    /// Sets the bit at `offset` to `value` (0 or 1).
    ///
    /// Extends the string with zero bytes when `offset` reaches beyond the
    /// current string length. Preserves any existing TTL in place. Returns
    /// the old bit value.
    pub fn setbit(&mut self, key: &str, offset: u64, value: u8) -> Result<u8, WriteError> {
        let existing_idx = self.live_index(key);
        let byte_idx = (offset / 8) as usize;
        let bit_pos = 7 - (offset % 8) as u32;
        let mask = 1u8 << bit_pos;

        let (old_len, old_bit) = match existing_idx {
            Some(idx) => match &self.entries[idx].value {
                Value::String(data) => {
                    let bit = if byte_idx < data.len() {
                        (data[byte_idx] >> bit_pos) & 1
                    } else {
                        0
                    };
                    (data.len(), bit)
                }
                _ => return Err(WriteError::WrongType),
            },
            None => (0, 0),
        };

        let needed = byte_idx.checked_add(1).ok_or(WriteError::OutOfMemory)?;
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

        let mut buf = match resolved_idx {
            Some(idx) => match &self.entries[idx].value {
                Value::String(data) => {
                    let mut v = Vec::with_capacity(new_len);
                    v.extend_from_slice(data);
                    v
                }
                _ => return Err(WriteError::WrongType),
            },
            None => Vec::with_capacity(new_len),
        };
        buf.resize(new_len, 0);

        if value == 1 {
            buf[byte_idx] |= mask;
        } else {
            buf[byte_idx] &= !mask;
        }

        self.apply_string_in_place(key, resolved_idx, Bytes::from(buf));
        Ok(old_bit)
    }

    /// Counts set bits in the string at `key`.
    ///
    /// When `range` is `None`, counts bits across the entire string.
    /// When `range` is `Some(r)`, restricts to the given byte or bit range
    /// (negative indices count from the end of the string).
    ///
    /// Returns 0 for missing keys.
    pub fn bitcount(&mut self, key: &str, range: Option<BitRange>) -> Result<u64, WrongType> {
        Ok(self
            .read_typed(key, Value::as_string, |data| match range {
                None => data.iter().map(|b| u64::from(b.count_ones())).sum(),
                Some(r) if r.unit == BitRangeUnit::Bit => {
                    let Some((start_bit, end_bit)) = bit_range(r.start, r.end, data.len()) else {
                        return 0;
                    };
                    bitcount_bit_range(data, start_bit, end_bit)
                }
                Some(r) => match byte_range(r.start, r.end, data.len()) {
                    Some(bytes) => data[bytes].iter().map(|b| u64::from(b.count_ones())).sum(),
                    None => 0,
                },
            })?
            .unwrap_or(0))
    }

    /// Returns the position of the first bit equal to `bit` (0 or 1).
    ///
    /// `range` works the same as for `bitcount`. When `range` is `None` (no
    /// explicit range), `BITPOS 0` also covers the virtual zero bits beyond
    /// the string's end. When `range` is `Some(_)`, `end` is treated as an
    /// explicit bound (so `BITPOS k 0 0 -1` returns `-1` when all bits are 1).
    ///
    /// Returns -1 if the bit is not found (except for `BITPOS 0` on a missing
    /// key, which returns 0).
    pub fn bitpos(
        &mut self,
        key: &str,
        bit: u8,
        range: Option<BitRange>,
    ) -> Result<i64, WrongType> {
        self.bitpos_with_explicit_end(key, bit, range, range.is_some())
    }

    /// Like [`bitpos`](Self::bitpos), with an explicit flag indicating whether
    /// the caller supplied an `end` bound (`BITPOS k 0 0 -1` has
    /// `explicit_end = true` while `BITPOS k 0 0` has `explicit_end = false`).
    pub fn bitpos_with_explicit_end(
        &mut self,
        key: &str,
        bit: u8,
        range: Option<BitRange>,
        explicit_end: bool,
    ) -> Result<i64, WrongType> {
        let missing_default = if bit == 0 { 0 } else { -1 };
        Ok(self
            .read_typed(key, Value::as_string, |data| {
                if data.is_empty() {
                    return -1;
                }

                let (slice, bit_offset) = match range {
                    None => (&data[..], 0i64),
                    Some(r) if r.unit == BitRangeUnit::Bit => {
                        let Some((start_bit, end_bit)) = bit_range(r.start, r.end, data.len())
                        else {
                            return -1;
                        };
                        return bitpos_bit_range(data, bit, start_bit, end_bit);
                    }
                    Some(r) => {
                        let Some(bytes) = byte_range(r.start, r.end, data.len()) else {
                            return -1;
                        };
                        let bit_offset = *bytes.start() as i64 * 8;
                        (&data[bytes], bit_offset)
                    }
                };

                for (i, &byte) in slice.iter().enumerate() {
                    let b = if bit == 1 { byte } else { !byte };
                    if b != 0 {
                        let bit_in_byte = i64::from(b.leading_zeros());
                        return bit_offset + (i as i64) * 8 + bit_in_byte;
                    }
                }

                // For BITPOS 0 without an explicit end, return the first virtual
                // zero bit past the end of the string.
                if bit == 0 && !explicit_end {
                    (data.len() as i64) * 8
                } else {
                    -1
                }
            })?
            .unwrap_or(missing_default))
    }

    /// Performs a bitwise operation across `keys` and stores the result in `dest`.
    ///
    /// Returns the length of the result string (equal to the longest source).
    /// Missing keys are treated as zero-filled strings of the same length.
    /// `NOT` requires exactly one source key (enforced at parse time).
    pub fn bitop(
        &mut self,
        op: BitOpKind,
        dest: String,
        keys: &[String],
    ) -> Result<usize, WriteError> {
        self.bitop_bytes(op, dest, keys)
            .map(|res| res.map_or(0, |b| b.len()))
    }

    /// Like [`bitop`](Self::bitop), returning the computed destination bytes
    /// (or `None` when the destination was deleted because all sources were
    /// empty) so AOF/replication can log `Set`/`Del` instead of re-evaluating
    /// against source keys that eviction may have dropped.
    pub(crate) fn bitop_bytes(
        &mut self,
        op: BitOpKind,
        dest: String,
        keys: &[String],
    ) -> Result<Option<Bytes>, WriteError> {
        let mut sources: Vec<Bytes> = Vec::with_capacity(keys.len());
        for key in keys {
            match self.live_index(key) {
                None => sources.push(Bytes::new()),
                Some(idx) => match &self.entries[idx].value {
                    Value::String(b) => sources.push(b.clone()),
                    _ => return Err(WriteError::WrongType),
                },
            }
        }

        let result_len = sources.iter().map(Bytes::len).max().unwrap_or(0);
        if result_len == 0 {
            self.del(&dest);
            return Ok(None);
        }

        // Enforce memory limits before allocating the result buffer.
        self.remove_if_expired(&dest);
        let old_dest_size = self
            .entries
            .get(dest.as_str())
            .map_or(0, |e| e.total_size(&dest));
        let new_dest_size = dest
            .len()
            .saturating_add(result_len)
            .saturating_add(memory::ENTRY_OVERHEAD);
        if !self.enforce_memory_limit(&dest, new_dest_size.saturating_sub(old_dest_size)) {
            return Err(WriteError::OutOfMemory);
        }

        let mut result = vec![0u8; result_len];
        match op {
            BitOpKind::Not => {
                if let Some(src) = sources.first() {
                    for (dst, &s) in result.iter_mut().zip(src.iter()) {
                        *dst = !s;
                    }
                }
            }
            BitOpKind::And => {
                if let Some(first) = sources.first() {
                    result[..first.len()].copy_from_slice(first);
                }
                for src in sources.iter().skip(1) {
                    for (dst, &s) in result.iter_mut().zip(src.iter()) {
                        *dst &= s;
                    }
                    result[src.len()..].fill(0);
                }
            }
            BitOpKind::Or => {
                for src in &sources {
                    for (dst, &s) in result.iter_mut().zip(src.iter()) {
                        *dst |= s;
                    }
                }
            }
            BitOpKind::Xor => {
                for src in &sources {
                    for (dst, &s) in result.iter_mut().zip(src.iter()) {
                        *dst ^= s;
                    }
                }
            }
        }

        let result_bytes = Bytes::from(result);
        match self.set(dest, result_bytes.clone(), None, SetCondition::Always) {
            SetResult::Ok | SetResult::Blocked => Ok(Some(result_bytes)),
            SetResult::OutOfMemory => Err(WriteError::OutOfMemory),
        }
    }
}

/// Counts set bits in `data` over inclusive bit indices `[start_bit, end_bit]`
/// in O(bytes) time (head partial byte + full middle bytes + tail partial byte).
fn bitcount_bit_range(data: &[u8], start_bit: u64, end_bit: u64) -> u64 {
    let start_byte = (start_bit / 8) as usize;
    let end_byte = (end_bit / 8) as usize;
    let start_offset = (start_bit % 8) as u32;
    let end_offset = (end_bit % 8) as u32;

    let head_mask = 0xFFu8 >> start_offset;
    let tail_mask = 0xFFu8 << (7 - end_offset);

    if start_byte == end_byte {
        return u64::from((data[start_byte] & (head_mask & tail_mask)).count_ones());
    }

    let mut count = u64::from((data[start_byte] & head_mask).count_ones());
    if start_byte + 1 < end_byte {
        count += data[start_byte + 1..end_byte]
            .iter()
            .map(|b| u64::from(b.count_ones()))
            .sum::<u64>();
    }
    count += u64::from((data[end_byte] & tail_mask).count_ones());
    count
}

/// Finds the first bit equal to `bit` (0 or 1) in `data` over inclusive bit
/// indices `[start_bit, end_bit]` in O(bytes) time.
fn bitpos_bit_range(data: &[u8], bit: u8, start_bit: u64, end_bit: u64) -> i64 {
    let start_byte = (start_bit / 8) as usize;
    let end_byte = (end_bit / 8) as usize;
    let start_offset = (start_bit % 8) as u32;
    let end_offset = (end_bit % 8) as u32;

    let head_mask = 0xFFu8 >> start_offset;
    let tail_mask = 0xFFu8 << (7 - end_offset);

    let transform = |byte: u8| if bit == 1 { byte } else { !byte };

    if start_byte == end_byte {
        let masked = transform(data[start_byte]) & (head_mask & tail_mask);
        return if masked != 0 {
            (start_byte as i64) * 8 + i64::from(masked.leading_zeros())
        } else {
            -1
        };
    }

    let head = transform(data[start_byte]) & head_mask;
    if head != 0 {
        return (start_byte as i64) * 8 + i64::from(head.leading_zeros());
    }

    for (offset, &byte) in data[start_byte + 1..end_byte].iter().enumerate() {
        let b = transform(byte);
        if b != 0 {
            let byte_idx = start_byte + 1 + offset;
            return (byte_idx as i64) * 8 + i64::from(b.leading_zeros());
        }
    }

    let tail = transform(data[end_byte]) & tail_mask;
    if tail != 0 {
        return (end_byte as i64) * 8 + i64::from(tail.leading_zeros());
    }

    -1
}

/// Resolves a byte range with signed, inclusive ends (negative counts from
/// the end) against a string of `len` bytes. Returns `None` when the range
/// is empty (including when a negative `end` resolves before index 0).
fn byte_range(start: i64, end: i64, len: usize) -> Option<RangeInclusive<usize>> {
    if len == 0 {
        return None;
    }
    let len_i128 = len as i128;
    let s = if start < 0 {
        (len_i128 + i128::from(start)).max(0)
    } else {
        i128::from(start)
    };
    let e = if end < 0 {
        len_i128 + i128::from(end)
    } else {
        i128::from(end)
    };
    if e < 0 || s >= len_i128 {
        return None;
    }
    let e = e.min(len_i128 - 1);
    (s <= e).then_some(s as usize..=e as usize)
}

/// Resolves a signed, inclusive bit range against `len` bytes (`len * 8` bits).
/// Returns `None` when the range is empty (including when a negative `end`
/// resolves before bit 0).
fn bit_range(start: i64, end: i64, len: usize) -> Option<(u64, u64)> {
    if len == 0 {
        return None;
    }
    let len_bits = (len as i128) * 8;
    let s = if start < 0 {
        (len_bits + i128::from(start)).max(0)
    } else {
        i128::from(start)
    };
    let e = if end < 0 {
        len_bits + i128::from(end)
    } else {
        i128::from(end)
    };
    if e < 0 || s >= len_bits {
        return None;
    }
    let e = e.min(len_bits - 1);
    (s <= e).then_some((s as u64, e as u64))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use ember_protocol::command::{BitOpKind, BitRange, BitRangeUnit};

    use crate::keyspace::{Keyspace, SetCondition, TtlResult};
    use crate::types::Value;

    // --- getbit ---

    #[test]
    fn getbit_missing_key_returns_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.getbit("nope", 0).unwrap(), 0);
        assert_eq!(ks.getbit("nope", 100).unwrap(), 0);
    }

    #[test]
    fn getbit_reads_msb_first() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF]),
            None,
            SetCondition::Always,
        );
        for offset in 0..8 {
            assert_eq!(ks.getbit("k", offset).unwrap(), 1, "offset {offset}");
        }
        ks.set(
            "k".into(),
            Bytes::from(vec![0x00]),
            None,
            SetCondition::Always,
        );
        for offset in 0..8 {
            assert_eq!(ks.getbit("k", offset).unwrap(), 0, "offset {offset}");
        }
    }

    #[test]
    fn getbit_big_endian_ordering() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0x80]),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.getbit("k", 0).unwrap(), 1);
        assert_eq!(ks.getbit("k", 1).unwrap(), 0);
        ks.set(
            "k".into(),
            Bytes::from(vec![0x01]),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.getbit("k", 7).unwrap(), 1);
        assert_eq!(ks.getbit("k", 0).unwrap(), 0);
    }

    #[test]
    fn getbit_beyond_string_returns_zero() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF]),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.getbit("k", 8).unwrap(), 0);
    }

    #[test]
    fn getbit_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        assert!(ks.getbit("list", 0).is_err());
    }

    // --- setbit ---

    #[test]
    fn setbit_returns_old_bit() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.setbit("k", 7, 1).unwrap(), 0);
        assert_eq!(ks.setbit("k", 7, 1).unwrap(), 1);
        assert_eq!(ks.setbit("k", 7, 0).unwrap(), 1);
        assert_eq!(ks.setbit("k", 7, 0).unwrap(), 0);
    }

    #[test]
    fn setbit_roundtrip_with_getbit() {
        let mut ks = Keyspace::new();
        ks.setbit("k", 10, 1).unwrap();
        assert_eq!(ks.getbit("k", 10).unwrap(), 1);
        assert_eq!(ks.getbit("k", 0).unwrap(), 0);
    }

    #[test]
    fn setbit_extends_string() {
        let mut ks = Keyspace::new();
        ks.setbit("k", 15, 1).unwrap();
        let val = match ks.get("k").unwrap() {
            Some(Value::String(b)) => b,
            other => panic!("expected String, got {other:?}"),
        };
        assert_eq!(val.len(), 2);
        assert_eq!(ks.getbit("k", 15).unwrap(), 1);
    }

    #[test]
    fn setbit_preserves_ttl() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0u8]),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );
        ks.setbit("k", 0, 1).unwrap();
        assert!(matches!(ks.ttl("k"), TtlResult::Seconds(_)));
    }

    #[test]
    fn setbit_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        assert!(ks.setbit("list", 0, 1).is_err());
    }

    // --- bitcount ---

    #[test]
    fn bitcount_missing_key_returns_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.bitcount("nope", None).unwrap(), 0);
    }

    #[test]
    fn bitcount_full_string() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF, 0x0F]),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.bitcount("k", None).unwrap(), 12);
    }

    #[test]
    fn bitcount_byte_range() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF, 0x00, 0xFF]),
            None,
            SetCondition::Always,
        );
        assert_eq!(
            ks.bitcount(
                "k",
                Some(BitRange {
                    start: 0,
                    end: 0,
                    unit: BitRangeUnit::Byte
                })
            )
            .unwrap(),
            8
        );
        assert_eq!(
            ks.bitcount(
                "k",
                Some(BitRange {
                    start: 0,
                    end: 1,
                    unit: BitRangeUnit::Byte
                })
            )
            .unwrap(),
            8
        );
    }

    #[test]
    fn bitcount_bit_range() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF]),
            None,
            SetCondition::Always,
        );
        assert_eq!(
            ks.bitcount(
                "k",
                Some(BitRange {
                    start: 0,
                    end: 7,
                    unit: BitRangeUnit::Bit
                })
            )
            .unwrap(),
            8
        );
        assert_eq!(
            ks.bitcount(
                "k",
                Some(BitRange {
                    start: 0,
                    end: 3,
                    unit: BitRangeUnit::Bit
                })
            )
            .unwrap(),
            4
        );
    }

    #[test]
    fn bitcount_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        assert!(ks.bitcount("list", None).is_err());
    }

    // --- bitpos ---

    #[test]
    fn bitpos_missing_key_bit1_returns_minus_one() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.bitpos("nope", 1, None).unwrap(), -1);
    }

    #[test]
    fn bitpos_missing_key_bit0_returns_zero() {
        let mut ks = Keyspace::new();
        assert_eq!(ks.bitpos("nope", 0, None).unwrap(), 0);
    }

    #[test]
    fn bitpos_find_first_set_bit() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0x00, 0x01]),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.bitpos("k", 1, None).unwrap(), 15);
    }

    #[test]
    fn bitpos_find_first_clear_bit_in_all_ones() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF, 0xFF]),
            None,
            SetCondition::Always,
        );
        assert_eq!(ks.bitpos("k", 0, None).unwrap(), 16);
    }

    #[test]
    fn reversed_byte_range_is_empty() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from("abcdefgh"),
            None,
            SetCondition::Always,
        );
        let range = |start, end| {
            Some(BitRange {
                start,
                end,
                unit: BitRangeUnit::Byte,
            })
        };
        assert_eq!(ks.bitpos("k", 1, range(5, 2)).unwrap(), -1);
        assert_eq!(ks.bitpos("k", 0, range(5, 2)).unwrap(), -1);
        assert_eq!(ks.bitpos("k", 1, range(-1, -3)).unwrap(), -1);
        assert_eq!(ks.bitcount("k", range(5, 2)).unwrap(), 0);
        assert_eq!(ks.bitpos("k", 1, range(1, 1)).unwrap(), 9);
    }

    #[test]
    fn bitpos_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        assert!(ks.bitpos("list", 1, None).is_err());
    }

    // --- bitop ---

    #[test]
    fn bitop_and() {
        let mut ks = Keyspace::new();
        ks.set(
            "a".into(),
            Bytes::from(vec![0xFF, 0x0F]),
            None,
            SetCondition::Always,
        );
        ks.set(
            "b".into(),
            Bytes::from(vec![0x0F, 0xFF]),
            None,
            SetCondition::Always,
        );
        let len = ks
            .bitop(BitOpKind::And, "dest".into(), &["a".into(), "b".into()])
            .unwrap();
        assert_eq!(len, 2);
        let val = match ks.get("dest").unwrap() {
            Some(Value::String(b)) => b,
            other => panic!("expected String, got {other:?}"),
        };
        assert_eq!(val[0], 0x0F);
        assert_eq!(val[1], 0x0F);
    }

    #[test]
    fn bitop_and_shorter_second_source_zeroes_tail() {
        let mut ks = Keyspace::new();
        ks.set(
            "a".into(),
            Bytes::from(vec![0xFF, 0xFF]),
            None,
            SetCondition::Always,
        );
        ks.set(
            "b".into(),
            Bytes::from(vec![0x0F]),
            None,
            SetCondition::Always,
        );
        let len = ks
            .bitop(BitOpKind::And, "dest".into(), &["a".into(), "b".into()])
            .unwrap();
        assert_eq!(len, 2);
        assert_eq!(
            ks.get_string("dest").unwrap(),
            Some(Bytes::from(vec![0x0F, 0x00]))
        );
    }

    #[test]
    fn bitop_or() {
        let mut ks = Keyspace::new();
        ks.set(
            "a".into(),
            Bytes::from(vec![0xF0]),
            None,
            SetCondition::Always,
        );
        ks.set(
            "b".into(),
            Bytes::from(vec![0x0F]),
            None,
            SetCondition::Always,
        );
        ks.bitop(BitOpKind::Or, "dest".into(), &["a".into(), "b".into()])
            .unwrap();
        let val = match ks.get("dest").unwrap() {
            Some(Value::String(b)) => b,
            other => panic!("expected String, got {other:?}"),
        };
        assert_eq!(val[0], 0xFF);
    }

    #[test]
    fn bitop_xor() {
        let mut ks = Keyspace::new();
        ks.set(
            "a".into(),
            Bytes::from(vec![0xFF]),
            None,
            SetCondition::Always,
        );
        ks.set(
            "b".into(),
            Bytes::from(vec![0xFF]),
            None,
            SetCondition::Always,
        );
        ks.bitop(BitOpKind::Xor, "dest".into(), &["a".into(), "b".into()])
            .unwrap();
        let val = match ks.get("dest").unwrap() {
            Some(Value::String(b)) => b,
            other => panic!("expected String, got {other:?}"),
        };
        assert_eq!(val[0], 0x00);
    }

    #[test]
    fn bitop_not() {
        let mut ks = Keyspace::new();
        ks.set(
            "src".into(),
            Bytes::from(vec![0xF0, 0x0F]),
            None,
            SetCondition::Always,
        );
        let len = ks
            .bitop(BitOpKind::Not, "dest".into(), &["src".into()])
            .unwrap();
        assert_eq!(len, 2);
        let val = match ks.get("dest").unwrap() {
            Some(Value::String(b)) => b,
            other => panic!("expected String, got {other:?}"),
        };
        assert_eq!(val[0], 0x0F);
        assert_eq!(val[1], 0xF0);
    }

    #[test]
    fn bitop_wrong_type() {
        let mut ks = Keyspace::new();
        ks.lpush("list", &[Bytes::from("a")]).unwrap();
        assert!(ks
            .bitop(BitOpKind::And, "dest".into(), &["list".into()])
            .is_err());
    }

    #[test]
    fn bitop_extends_to_longest_source() {
        let mut ks = Keyspace::new();
        ks.set(
            "a".into(),
            Bytes::from(vec![0xFF, 0xFF, 0xFF]),
            None,
            SetCondition::Always,
        );
        ks.set(
            "b".into(),
            Bytes::from(vec![0xFF]),
            None,
            SetCondition::Always,
        );
        let len = ks
            .bitop(BitOpKind::Or, "dest".into(), &["a".into(), "b".into()])
            .unwrap();
        assert_eq!(len, 3);
    }

    #[test]
    fn negative_out_of_range_end_returns_empty() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF, 0xFF]),
            None,
            SetCondition::Always,
        );
        // Negative end resolving before index 0 must yield empty (0 / -1),
        // not clamp to 0 and include byte/bit 0.
        assert_eq!(
            ks.bitcount(
                "k",
                Some(BitRange {
                    start: 0,
                    end: -5,
                    unit: BitRangeUnit::Byte,
                })
            )
            .unwrap(),
            0
        );
        assert_eq!(
            ks.bitcount(
                "k",
                Some(BitRange {
                    start: -10,
                    end: -5,
                    unit: BitRangeUnit::Byte,
                })
            )
            .unwrap(),
            0
        );
        assert_eq!(
            ks.bitcount(
                "k",
                Some(BitRange {
                    start: 0,
                    end: -100,
                    unit: BitRangeUnit::Bit,
                })
            )
            .unwrap(),
            0
        );
        assert_eq!(
            ks.bitpos(
                "k",
                1,
                Some(BitRange {
                    start: 0,
                    end: -5,
                    unit: BitRangeUnit::Byte,
                })
            )
            .unwrap(),
            -1
        );
        assert_eq!(
            ks.bitpos(
                "k",
                1,
                Some(BitRange {
                    start: 0,
                    end: -100,
                    unit: BitRangeUnit::Bit,
                })
            )
            .unwrap(),
            -1
        );
    }

    #[test]
    fn bitpos_zero_treats_explicit_minus_one_end_as_bounded() {
        let mut ks = Keyspace::new();
        ks.set(
            "k".into(),
            Bytes::from(vec![0xFF, 0xFF]),
            None,
            SetCondition::Always,
        );
        // No range at all -> returns first virtual 0 past the end (len * 8).
        assert_eq!(ks.bitpos("k", 0, None).unwrap(), 16);
        // Explicit end = -1 -> all bits in [0, -1] are 1 -> returns -1.
        let r = Some(BitRange {
            start: 0,
            end: -1,
            unit: BitRangeUnit::Byte,
        });
        assert_eq!(ks.bitpos("k", 0, r).unwrap(), -1);
        // Without explicit end (1-arg BITPOS k 0 0) -> returns len * 8.
        assert_eq!(ks.bitpos_with_explicit_end("k", 0, r, false).unwrap(), 16);
    }

    #[test]
    fn bit_unit_fast_path_matches_bitwise_reference_exhaustively() {
        let mut ks = Keyspace::new();
        let data = vec![0b1011_0010, 0xFF, 0x00, 0b0000_1101];
        ks.set(
            "k".into(),
            Bytes::from(data.clone()),
            None,
            SetCondition::Always,
        );
        let nbits = (data.len() * 8) as i64;

        let ref_bit = |idx: i64| -> u8 {
            let byte_idx = (idx / 8) as usize;
            let bit_pos = 7 - (idx % 8) as u32;
            (data[byte_idx] >> bit_pos) & 1
        };

        for start in -4..=nbits + 2 {
            for end in -nbits - 2..=nbits + 2 {
                let s = if start < 0 {
                    (nbits + start).max(0)
                } else {
                    start
                };
                let e = if end < 0 { nbits + end } else { end }.min(nbits - 1);

                let (want_count, want_pos0, want_pos1) = if e < 0 || s >= nbits || s > e {
                    (0u64, -1i64, -1i64)
                } else {
                    let count = (s..=e).map(|i| u64::from(ref_bit(i))).sum();
                    let pos0 = (s..=e).find(|&i| ref_bit(i) == 0).unwrap_or(-1);
                    let pos1 = (s..=e).find(|&i| ref_bit(i) == 1).unwrap_or(-1);
                    (count, pos0, pos1)
                };

                let range = Some(BitRange {
                    start,
                    end,
                    unit: BitRangeUnit::Bit,
                });
                assert_eq!(
                    ks.bitcount("k", range).unwrap(),
                    want_count,
                    "bitcount({start}, {end})"
                );
                assert_eq!(
                    ks.bitpos("k", 0, range).unwrap(),
                    want_pos0,
                    "bitpos(0, {start}, {end})"
                );
                assert_eq!(
                    ks.bitpos("k", 1, range).unwrap(),
                    want_pos1,
                    "bitpos(1, {start}, {end})"
                );
            }
        }
    }
}
