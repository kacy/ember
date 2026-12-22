//! The AOF record type and its binary encoding.

use std::io;

use bytes::Bytes;

use crate::format::{self, FormatError};

/// Clamps an unsigned 64-bit integer to `i64::MAX` for signed on-disk fields.
fn clamp_u64_to_i64(val: u64) -> i64 {
    val.min(i64::MAX as u64) as i64
}

/// Reads a non-negative `i64` field and converts it to `u64`.
fn read_nonneg_u64(r: &mut impl io::Read, field: &str) -> Result<u64, FormatError> {
    let raw = format::read_i64(r)?;
    u64::try_from(raw)
        .map_err(|_| FormatError::InvalidData(format!("{field} is negative ({raw}) in AOF record")))
}

/// Reads a count-prefixed list of UTF-8 strings: `[count: u32][string]*`.
fn read_string_list(r: &mut impl io::Read, field: &str) -> Result<Vec<String>, FormatError> {
    let count = format::read_u32(r)?;
    format::validate_collection_count(count, field)?;
    let mut items = Vec::with_capacity(format::capped_capacity(count));
    for _ in 0..count {
        items.push(format::read_string(r, field)?);
    }
    Ok(items)
}

/// Reads a count-prefixed list of raw byte blobs: `[count: u32][bytes]*`.
fn read_bytes_list(r: &mut impl io::Read, label: &str) -> Result<Vec<Bytes>, FormatError> {
    let count = format::read_u32(r)?;
    format::validate_collection_count(count, label)?;
    let mut items = Vec::with_capacity(format::capped_capacity(count));
    for _ in 0..count {
        items.push(Bytes::from(format::read_bytes(r)?));
    }
    Ok(items)
}

fn write_key_only(buf: &mut Vec<u8>, tag: u8, key: &str) -> Result<(), FormatError> {
    format::write_u8(buf, tag)?;
    format::write_bytes(buf, key.as_bytes())?;
    Ok(())
}

fn write_key_i64(buf: &mut Vec<u8>, tag: u8, key: &str, val: i64) -> Result<(), FormatError> {
    format::write_u8(buf, tag)?;
    format::write_bytes(buf, key.as_bytes())?;
    format::write_i64(buf, val)?;
    Ok(())
}

fn write_key_string_list(
    buf: &mut Vec<u8>,
    tag: u8,
    key: &str,
    items: &[String],
) -> Result<(), FormatError> {
    format::write_u8(buf, tag)?;
    format::write_bytes(buf, key.as_bytes())?;
    format::write_len(buf, items.len())?;
    for item in items {
        format::write_bytes(buf, item.as_bytes())?;
    }
    Ok(())
}

fn write_key_bytes_list(
    buf: &mut Vec<u8>,
    tag: u8,
    key: &str,
    items: &[Bytes],
) -> Result<(), FormatError> {
    format::write_u8(buf, tag)?;
    format::write_bytes(buf, key.as_bytes())?;
    format::write_len(buf, items.len())?;
    for item in items {
        format::write_bytes(buf, item)?;
    }
    Ok(())
}

// -- record tags --
// values are stable and must not change (on-disk format).

// string
pub(super) const TAG_SET: u8 = 1;
const TAG_INCR: u8 = 12;
const TAG_DECR: u8 = 13;
const TAG_INCRBY: u8 = 19;
const TAG_DECRBY: u8 = 20;
const TAG_APPEND: u8 = 21;

// list
const TAG_LPUSH: u8 = 4;
const TAG_RPUSH: u8 = 5;
const TAG_LPOP: u8 = 6;
const TAG_RPOP: u8 = 7;

// sorted set
const TAG_ZADD: u8 = 8;
const TAG_ZREM: u8 = 9;

// hash
const TAG_HSET: u8 = 14;
const TAG_HDEL: u8 = 15;
const TAG_HINCRBY: u8 = 16;

// set
const TAG_SADD: u8 = 17;
const TAG_SREM: u8 = 18;

// key lifecycle
const TAG_DEL: u8 = 2;
const TAG_EXPIRE: u8 = 3;
const TAG_PERSIST: u8 = 10;
const TAG_PEXPIRE: u8 = 11;
const TAG_PEXPIREAT: u8 = 35;
const TAG_RENAME: u8 = 22;
const TAG_COPY: u8 = 27;
const TAG_LSET: u8 = 28;
const TAG_LTRIM: u8 = 29;
const TAG_LINSERT: u8 = 30;
const TAG_LREM: u8 = 31;
pub(super) const TAG_SETRANGE: u8 = 32;

// bitmap
pub(super) const TAG_SETBIT: u8 = 33;
const TAG_BITOP: u8 = 34;

// whole keyspace and serialized values
const TAG_FLUSH_ALL: u8 = 36;
const TAG_RESTORE: u8 = 37;
const TAG_SET_EXPIRE_AT: u8 = 38;
pub(super) const TAG_CHECKPOINT_LEGACY: u8 = 39;
const TAG_CHECKPOINT: u8 = 40;

// hyperloglog
const TAG_PFADD: u8 = 41;
pub(super) const TAG_PFSETREGISTERS: u8 = 42;

// vector
#[cfg(feature = "vector")]
const TAG_VADD: u8 = 25;
#[cfg(feature = "vector")]
const TAG_VREM: u8 = 26;

// protobuf
#[cfg(feature = "protobuf")]
const TAG_PROTO_SET: u8 = 23;
#[cfg(feature = "protobuf")]
const TAG_PROTO_REGISTER: u8 = 24;

/// A single mutation record stored in the AOF.
#[derive(Debug, Clone, PartialEq)]
pub enum AofRecord {
    /// SET key value \[expire_ms\]. expire_ms is -1 for no expiration.
    Set {
        key: String,
        value: Bytes,
        expire_ms: i64,
    },
    /// DEL key.
    Del { key: String },
    /// EXPIRE key seconds.
    Expire { key: String, seconds: u64 },
    /// LPUSH key value [value ...].
    LPush { key: String, values: Vec<Bytes> },
    /// RPUSH key value [value ...].
    RPush { key: String, values: Vec<Bytes> },
    /// LPOP key.
    LPop { key: String },
    /// RPOP key.
    RPop { key: String },
    /// LSET key index element.
    LSet {
        key: String,
        index: i64,
        value: Bytes,
    },
    /// LTRIM key start stop.
    LTrim { key: String, start: i64, stop: i64 },
    /// LINSERT key BEFORE|AFTER pivot element.
    LInsert {
        key: String,
        before: bool,
        pivot: Bytes,
        value: Bytes,
    },
    /// LREM key count element.
    LRem {
        key: String,
        count: i64,
        value: Bytes,
    },
    /// ZADD key score member [score member ...].
    ZAdd {
        key: String,
        members: Vec<(f64, String)>,
    },
    /// ZREM key member [member ...].
    ZRem { key: String, members: Vec<String> },
    /// PERSIST key: remove expiration.
    Persist { key: String },
    /// PEXPIRE key milliseconds.
    Pexpire { key: String, milliseconds: u64 },
    /// PEXPIREAT key timestamp-ms: set expiry at an absolute Unix timestamp (ms).
    ///
    /// Used to persist EXPIREAT and PEXPIREAT commands so that after recovery
    /// the expiry deadline is the same absolute point in time rather than
    /// being re-anchored to the moment of replay.
    Pexpireat { key: String, timestamp_ms: u64 },
    /// INCR key.
    Incr { key: String },
    /// DECR key.
    Decr { key: String },
    /// HSET key field value [field value ...].
    HSet {
        key: String,
        fields: Vec<(String, Bytes)>,
    },
    /// HDEL key field [field ...].
    HDel { key: String, fields: Vec<String> },
    /// HINCRBY key field delta.
    HIncrBy {
        key: String,
        field: String,
        delta: i64,
    },
    /// SADD key member [member ...].
    SAdd { key: String, members: Vec<String> },
    /// SREM key member [member ...].
    SRem { key: String, members: Vec<String> },
    /// INCRBY key delta.
    IncrBy { key: String, delta: i64 },
    /// DECRBY key delta.
    DecrBy { key: String, delta: i64 },
    /// APPEND key value.
    Append { key: String, value: Bytes },
    /// SETRANGE key offset value.
    SetRange {
        key: String,
        offset: usize,
        value: Bytes,
    },
    /// SETBIT key offset value. Replays the bit mutation verbatim.
    SetBit { key: String, offset: u64, value: u8 },
    /// BITOP op destkey key [key ...]. Replays the bitwise operation.
    ///
    /// `op` is stored as a raw byte: 0=AND, 1=OR, 2=XOR, 3=NOT.
    BitOp {
        op: u8,
        dest: String,
        keys: Vec<String>,
    },
    /// RENAME key newkey.
    Rename { key: String, newkey: String },
    /// SET with an expiry, stored as an absolute unix time in ms. The plain
    /// `Set` record stores the TTL left at write time, which replay counts
    /// from the restart instead of from the write.
    SetExpireAt {
        key: String,
        value: Bytes,
        timestamp_ms: u64,
    },
    /// FLUSHDB or FLUSHALL. Removes every key in the shard.
    FlushAll,
    /// The first record after a snapshot truncates the AOF. Names that
    /// snapshot by its random 64-bit ID, so recovery can tell whether this
    /// AOF continues the snapshot on disk or came before it.
    Checkpoint { snapshot_id: u64 },
    /// RESTORE key ttl payload. `data` is the value in the snapshot value
    /// encoding, as carried by the RESTORE request. `ttl_ms` is 0 for no
    /// expiry.
    Restore {
        key: String,
        ttl_ms: u64,
        data: Bytes,
    },
    /// COPY source destination [REPLACE].
    Copy {
        source: String,
        destination: String,
        replace: bool,
    },
    /// VADD key element vector [metric quant connectivity expansion_add].
    /// Stores the full index config so recovery can recreate the set.
    #[cfg(feature = "vector")]
    VAdd {
        key: String,
        element: String,
        vector: Vec<f32>,
        /// 0 = cosine, 1 = l2, 2 = inner product
        metric: u8,
        /// 0 = f32, 1 = f16, 2 = i8
        quantization: u8,
        connectivity: u32,
        expansion_add: u32,
    },
    /// VREM key element.
    #[cfg(feature = "vector")]
    VRem { key: String, element: String },
    /// PROTO.SET key type_name data [expire_ms].
    #[cfg(feature = "protobuf")]
    ProtoSet {
        key: String,
        type_name: String,
        data: Bytes,
        expire_ms: i64,
    },
    /// PROTO.REGISTER name descriptor_bytes (for schema persistence).
    #[cfg(feature = "protobuf")]
    ProtoRegister { name: String, descriptor: Bytes },
    /// PFADD key [element [element ...]].
    PfAdd { key: String, elements: Vec<Bytes> },
    /// Replaces a HyperLogLog key's registers with packed dense register bytes
    /// ([`crate::HLL_DENSE_SIZE`] bytes). Used to persist `PFMERGE` results on
    /// `destkey`'s shard so cross-shard merges replay faithfully.
    PfSetRegisters { key: String, registers: Bytes },
}

impl AofRecord {
    /// Estimates the in-memory footprint (struct + heap allocations) of this
    /// record in bytes, used to bound in-flight background snapshot AOF buffers.
    pub fn estimated_bytes(&self) -> usize {
        let base = std::mem::size_of::<Self>();
        let extra = match self {
            AofRecord::Del { key }
            | AofRecord::LPop { key }
            | AofRecord::RPop { key }
            | AofRecord::Persist { key }
            | AofRecord::Incr { key }
            | AofRecord::Decr { key }
            | AofRecord::Expire { key, .. }
            | AofRecord::Pexpire { key, .. }
            | AofRecord::Pexpireat { key, .. }
            | AofRecord::IncrBy { key, .. }
            | AofRecord::DecrBy { key, .. }
            | AofRecord::LTrim { key, .. }
            | AofRecord::SetBit { key, .. } => key.len(),
            AofRecord::Set { key, value, .. }
            | AofRecord::SetExpireAt { key, value, .. }
            | AofRecord::LSet { key, value, .. }
            | AofRecord::LRem { key, value, .. }
            | AofRecord::Append { key, value }
            | AofRecord::SetRange { key, value, .. } => key.len().saturating_add(value.len()),
            AofRecord::LPush { key, values } | AofRecord::RPush { key, values } => {
                let items: usize = values
                    .iter()
                    .map(|v| v.len().saturating_add(std::mem::size_of::<Bytes>()))
                    .fold(0usize, usize::saturating_add);
                key.len().saturating_add(items)
            }
            AofRecord::LInsert {
                key, pivot, value, ..
            } => key
                .len()
                .saturating_add(pivot.len())
                .saturating_add(value.len()),
            AofRecord::ZAdd { key, members } => {
                let items: usize = members
                    .iter()
                    .map(|(_, m)| m.len().saturating_add(std::mem::size_of::<(f64, String)>()))
                    .fold(0usize, usize::saturating_add);
                key.len().saturating_add(items)
            }
            AofRecord::ZRem { key, members }
            | AofRecord::SAdd { key, members }
            | AofRecord::SRem { key, members } => {
                let items: usize = members
                    .iter()
                    .map(|m| m.len().saturating_add(std::mem::size_of::<String>()))
                    .fold(0usize, usize::saturating_add);
                key.len().saturating_add(items)
            }
            AofRecord::HSet { key, fields } => {
                let items: usize = fields
                    .iter()
                    .map(|(f, v)| {
                        f.len()
                            .saturating_add(v.len())
                            .saturating_add(std::mem::size_of::<(String, Bytes)>())
                    })
                    .fold(0usize, usize::saturating_add);
                key.len().saturating_add(items)
            }
            AofRecord::HDel { key, fields } => {
                let items: usize = fields
                    .iter()
                    .map(|f| f.len().saturating_add(std::mem::size_of::<String>()))
                    .fold(0usize, usize::saturating_add);
                key.len().saturating_add(items)
            }
            AofRecord::HIncrBy { key, field, .. } => key.len().saturating_add(field.len()),
            AofRecord::BitOp { dest, keys, .. } => {
                let items: usize = keys
                    .iter()
                    .map(|k| k.len().saturating_add(std::mem::size_of::<String>()))
                    .fold(0usize, usize::saturating_add);
                dest.len().saturating_add(items)
            }
            AofRecord::Rename { key, newkey } => key.len().saturating_add(newkey.len()),
            AofRecord::Copy {
                source,
                destination,
                ..
            } => source.len().saturating_add(destination.len()),
            AofRecord::FlushAll | AofRecord::Checkpoint { .. } => 0,
            AofRecord::Restore { key, data, .. } => key.len().saturating_add(data.len()),
            #[cfg(feature = "vector")]
            AofRecord::VAdd {
                key,
                element,
                vector,
                ..
            } => key
                .len()
                .saturating_add(element.len())
                .saturating_add(vector.len().saturating_mul(std::mem::size_of::<f32>())),
            #[cfg(feature = "vector")]
            AofRecord::VRem { key, element } => key.len().saturating_add(element.len()),
            #[cfg(feature = "protobuf")]
            AofRecord::ProtoSet {
                key,
                type_name,
                data,
                ..
            } => key
                .len()
                .saturating_add(type_name.len())
                .saturating_add(data.len()),
            #[cfg(feature = "protobuf")]
            AofRecord::ProtoRegister { name, descriptor } => {
                name.len().saturating_add(descriptor.len())
            }
            AofRecord::PfAdd { key, elements } => {
                let items: usize = elements
                    .iter()
                    .map(|e| e.len().saturating_add(std::mem::size_of::<Bytes>()))
                    .fold(0usize, usize::saturating_add);
                key.len().saturating_add(items)
            }
            AofRecord::PfSetRegisters { key, registers } => {
                key.len().saturating_add(registers.len())
            }
        };
        base.saturating_add(extra)
    }

    /// Appends this record's binary encoding (`[tag][payload...]`, without framing)
    /// directly into `buf`.
    pub fn encode_into(&self, buf: &mut Vec<u8>) -> Result<(), FormatError> {
        match self {
            // key-only: tag + key
            AofRecord::Del { key } => write_key_only(buf, TAG_DEL, key)?,
            AofRecord::LPop { key } => write_key_only(buf, TAG_LPOP, key)?,
            AofRecord::RPop { key } => write_key_only(buf, TAG_RPOP, key)?,
            AofRecord::Persist { key } => write_key_only(buf, TAG_PERSIST, key)?,
            AofRecord::Incr { key } => write_key_only(buf, TAG_INCR, key)?,
            AofRecord::Decr { key } => write_key_only(buf, TAG_DECR, key)?,

            // key + bytes value + expire
            AofRecord::Set {
                key,
                value,
                expire_ms,
            } => {
                format::write_u8(buf, TAG_SET)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, value)?;
                format::write_i64(buf, *expire_ms)?;
            }

            // key + i64 (unsigned durations/timestamps are clamped to i64::MAX
            // so deserialization can safely validate and convert back to u64)
            AofRecord::Expire { key, seconds } => {
                write_key_i64(buf, TAG_EXPIRE, key, clamp_u64_to_i64(*seconds))?;
            }
            AofRecord::Pexpire { key, milliseconds } => {
                write_key_i64(buf, TAG_PEXPIRE, key, clamp_u64_to_i64(*milliseconds))?;
            }
            AofRecord::Pexpireat { key, timestamp_ms } => {
                write_key_i64(buf, TAG_PEXPIREAT, key, clamp_u64_to_i64(*timestamp_ms))?;
            }
            AofRecord::IncrBy { key, delta } => write_key_i64(buf, TAG_INCRBY, key, *delta)?,
            AofRecord::DecrBy { key, delta } => write_key_i64(buf, TAG_DECRBY, key, *delta)?,

            // key + byte list
            AofRecord::LPush { key, values } => write_key_bytes_list(buf, TAG_LPUSH, key, values)?,
            AofRecord::RPush { key, values } => write_key_bytes_list(buf, TAG_RPUSH, key, values)?,

            // key + index + value
            AofRecord::LSet { key, index, value } => {
                write_key_i64(buf, TAG_LSET, key, *index)?;
                format::write_bytes(buf, value)?;
            }

            // key + start + stop
            AofRecord::LTrim { key, start, stop } => {
                write_key_i64(buf, TAG_LTRIM, key, *start)?;
                format::write_i64(buf, *stop)?;
            }

            // key + before(u8) + pivot + value
            AofRecord::LInsert {
                key,
                before,
                pivot,
                value,
            } => {
                format::write_u8(buf, TAG_LINSERT)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_u8(buf, u8::from(*before))?;
                format::write_bytes(buf, pivot)?;
                format::write_bytes(buf, value)?;
            }

            // key + count + value
            AofRecord::LRem { key, count, value } => {
                write_key_i64(buf, TAG_LREM, key, *count)?;
                format::write_bytes(buf, value)?;
            }

            // key + string list
            AofRecord::ZRem { key, members } => write_key_string_list(buf, TAG_ZREM, key, members)?,
            AofRecord::SAdd { key, members } => write_key_string_list(buf, TAG_SADD, key, members)?,
            AofRecord::SRem { key, members } => write_key_string_list(buf, TAG_SREM, key, members)?,
            AofRecord::HDel { key, fields } => write_key_string_list(buf, TAG_HDEL, key, fields)?,

            // key + scored members
            AofRecord::ZAdd { key, members } => {
                format::write_u8(buf, TAG_ZADD)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_len(buf, members.len())?;
                for (score, member) in members {
                    format::write_f64(buf, *score)?;
                    format::write_bytes(buf, member.as_bytes())?;
                }
            }

            // key + field-value pairs
            AofRecord::HSet { key, fields } => {
                format::write_u8(buf, TAG_HSET)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_len(buf, fields.len())?;
                for (field, value) in fields {
                    format::write_bytes(buf, field.as_bytes())?;
                    format::write_bytes(buf, value)?;
                }
            }

            // key + field + delta
            AofRecord::HIncrBy { key, field, delta } => {
                format::write_u8(buf, TAG_HINCRBY)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, field.as_bytes())?;
                format::write_i64(buf, *delta)?;
            }

            // key + bytes value
            AofRecord::Append { key, value } => {
                format::write_u8(buf, TAG_APPEND)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, value)?;
            }

            // key + offset (clamped to i64) + bytes value
            AofRecord::SetRange { key, offset, value } => {
                write_key_i64(buf, TAG_SETRANGE, key, clamp_u64_to_i64(*offset as u64))?;
                format::write_bytes(buf, value)?;
            }

            // key + offset (clamped to i64) + bit value (u8)
            AofRecord::SetBit { key, offset, value } => {
                write_key_i64(buf, TAG_SETBIT, key, clamp_u64_to_i64(*offset))?;
                format::write_u8(buf, *value)?;
            }

            // op byte + dest + key list
            AofRecord::BitOp { op, dest, keys } => {
                format::write_u8(buf, TAG_BITOP)?;
                format::write_u8(buf, *op)?;
                format::write_bytes(buf, dest.as_bytes())?;
                format::write_len(buf, keys.len())?;
                for key in keys {
                    format::write_bytes(buf, key.as_bytes())?;
                }
            }

            // key + newkey
            AofRecord::Rename { key, newkey } => {
                format::write_u8(buf, TAG_RENAME)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, newkey.as_bytes())?;
            }

            // source + destination + replace flag
            AofRecord::Copy {
                source,
                destination,
                replace,
            } => {
                format::write_u8(buf, TAG_COPY)?;
                format::write_bytes(buf, source.as_bytes())?;
                format::write_bytes(buf, destination.as_bytes())?;
                format::write_u8(buf, u8::from(*replace))?;
            }

            AofRecord::SetExpireAt {
                key,
                value,
                timestamp_ms,
            } => {
                format::write_u8(buf, TAG_SET_EXPIRE_AT)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, value)?;
                format::write_i64(buf, clamp_u64_to_i64(*timestamp_ms))?;
            }

            AofRecord::FlushAll => format::write_u8(buf, TAG_FLUSH_ALL)?,

            AofRecord::Checkpoint { snapshot_id } => {
                format::write_u8(buf, TAG_CHECKPOINT)?;
                format::write_u64(buf, *snapshot_id)?;
            }

            AofRecord::Restore { key, ttl_ms, data } => {
                write_key_i64(buf, TAG_RESTORE, key, clamp_u64_to_i64(*ttl_ms))?;
                format::write_bytes(buf, data)?;
            }

            #[cfg(feature = "vector")]
            AofRecord::VAdd {
                key,
                element,
                vector,
                metric,
                quantization,
                connectivity,
                expansion_add,
            } => {
                format::write_u8(buf, TAG_VADD)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, element.as_bytes())?;
                format::write_len(buf, vector.len())?;
                for &v in vector {
                    format::write_f32(buf, v)?;
                }
                format::write_u8(buf, *metric)?;
                format::write_u8(buf, *quantization)?;
                format::write_u32(buf, *connectivity)?;
                format::write_u32(buf, *expansion_add)?;
            }

            #[cfg(feature = "vector")]
            AofRecord::VRem { key, element } => {
                format::write_u8(buf, TAG_VREM)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, element.as_bytes())?;
            }

            #[cfg(feature = "protobuf")]
            AofRecord::ProtoSet {
                key,
                type_name,
                data,
                expire_ms,
            } => {
                format::write_u8(buf, TAG_PROTO_SET)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_bytes(buf, type_name.as_bytes())?;
                format::write_bytes(buf, data)?;
                format::write_i64(buf, *expire_ms)?;
            }

            #[cfg(feature = "protobuf")]
            AofRecord::ProtoRegister { name, descriptor } => {
                format::write_u8(buf, TAG_PROTO_REGISTER)?;
                format::write_bytes(buf, name.as_bytes())?;
                format::write_bytes(buf, descriptor)?;
            }

            AofRecord::PfAdd { key, elements } => {
                write_key_bytes_list(buf, TAG_PFADD, key, elements)?;
            }

            AofRecord::PfSetRegisters { key, registers } => {
                format::write_u8(buf, TAG_PFSETREGISTERS)?;
                format::write_bytes(buf, key.as_bytes())?;
                format::write_hll_registers(buf, registers)?;
            }
        }
        Ok(())
    }

    /// Serializes this record into a byte vector (tag + payload, no CRC).
    pub fn to_bytes(&self) -> Result<Vec<u8>, FormatError> {
        let mut buf = Vec::new();
        self.encode_into(&mut buf)?;
        Ok(buf)
    }

    /// Deserializes a record from the bytes produced by [`encode_into`](Self::encode_into)
    /// or [`to_bytes`](Self::to_bytes). Trailing bytes are rejected.
    pub fn from_bytes(data: &[u8]) -> Result<Self, FormatError> {
        let mut cursor = io::Cursor::new(data);
        let record = Self::decode(&mut cursor)?;
        if cursor.position() != data.len() as u64 {
            return Err(FormatError::InvalidData(
                "aof record has trailing bytes".into(),
            ));
        }
        Ok(record)
    }

    /// Decodes one record (tag byte + fields) from a stream.
    fn decode(cursor: &mut impl io::Read) -> Result<Self, FormatError> {
        let tag = format::read_u8(cursor)?;
        match tag {
            TAG_DEL | TAG_LPOP | TAG_RPOP | TAG_PERSIST | TAG_INCR | TAG_DECR => {
                let key = format::read_string(cursor, "key")?;
                Ok(match tag {
                    TAG_DEL => AofRecord::Del { key },
                    TAG_LPOP => AofRecord::LPop { key },
                    TAG_RPOP => AofRecord::RPop { key },
                    TAG_PERSIST => AofRecord::Persist { key },
                    TAG_INCR => AofRecord::Incr { key },
                    _ => AofRecord::Decr { key },
                })
            }
            TAG_SET => {
                let key = format::read_string(cursor, "key")?;
                let value = Bytes::from(format::read_bytes(cursor)?);
                let expire_ms = format::read_i64(cursor)?;
                Ok(AofRecord::Set {
                    key,
                    value,
                    expire_ms,
                })
            }
            TAG_EXPIRE | TAG_PEXPIRE | TAG_PEXPIREAT => {
                let key = format::read_string(cursor, "key")?;
                let label = match tag {
                    TAG_EXPIRE => "EXPIRE seconds",
                    TAG_PEXPIRE => "PEXPIRE milliseconds",
                    _ => "PEXPIREAT timestamp_ms",
                };
                let val = read_nonneg_u64(cursor, label)?;
                Ok(match tag {
                    TAG_EXPIRE => AofRecord::Expire { key, seconds: val },
                    TAG_PEXPIRE => AofRecord::Pexpire {
                        key,
                        milliseconds: val,
                    },
                    _ => AofRecord::Pexpireat {
                        key,
                        timestamp_ms: val,
                    },
                })
            }
            TAG_INCRBY | TAG_DECRBY => {
                let key = format::read_string(cursor, "key")?;
                let delta = format::read_i64(cursor)?;
                Ok(if tag == TAG_INCRBY {
                    AofRecord::IncrBy { key, delta }
                } else {
                    AofRecord::DecrBy { key, delta }
                })
            }
            TAG_LPUSH | TAG_RPUSH => {
                let key = format::read_string(cursor, "key")?;
                let values = read_bytes_list(cursor, "list")?;
                Ok(if tag == TAG_LPUSH {
                    AofRecord::LPush { key, values }
                } else {
                    AofRecord::RPush { key, values }
                })
            }
            TAG_LSET => {
                let key = format::read_string(cursor, "key")?;
                let index = format::read_i64(cursor)?;
                let value = Bytes::from(format::read_bytes(cursor)?);
                Ok(AofRecord::LSet { key, index, value })
            }
            TAG_LTRIM => {
                let key = format::read_string(cursor, "key")?;
                let start = format::read_i64(cursor)?;
                let stop = format::read_i64(cursor)?;
                Ok(AofRecord::LTrim { key, start, stop })
            }
            TAG_LINSERT => {
                let key = format::read_string(cursor, "key")?;
                let before = format::read_u8(cursor)? != 0;
                let pivot = Bytes::from(format::read_bytes(cursor)?);
                let value = Bytes::from(format::read_bytes(cursor)?);
                Ok(AofRecord::LInsert {
                    key,
                    before,
                    pivot,
                    value,
                })
            }
            TAG_LREM => {
                let key = format::read_string(cursor, "key")?;
                let count = format::read_i64(cursor)?;
                let value = Bytes::from(format::read_bytes(cursor)?);
                Ok(AofRecord::LRem { key, count, value })
            }
            TAG_ZADD => {
                let key = format::read_string(cursor, "key")?;
                let count = format::read_u32(cursor)?;
                format::validate_collection_count(count, "sorted set")?;
                let mut members = Vec::with_capacity(format::capped_capacity(count));
                for _ in 0..count {
                    let score = format::read_f64(cursor)?;
                    if score.is_nan() {
                        return Err(FormatError::InvalidData(
                            "ZADD score is NaN in AOF record".into(),
                        ));
                    }
                    let member = format::read_string(cursor, "member")?;
                    members.push((score, member));
                }
                Ok(AofRecord::ZAdd { key, members })
            }
            TAG_ZREM | TAG_SADD | TAG_SREM | TAG_HDEL => {
                let key = format::read_string(cursor, "key")?;
                let label = if tag == TAG_HDEL { "field" } else { "member" };
                let items = read_string_list(cursor, label)?;
                Ok(match tag {
                    TAG_ZREM => AofRecord::ZRem {
                        key,
                        members: items,
                    },
                    TAG_SADD => AofRecord::SAdd {
                        key,
                        members: items,
                    },
                    TAG_SREM => AofRecord::SRem {
                        key,
                        members: items,
                    },
                    _ => AofRecord::HDel { key, fields: items },
                })
            }
            TAG_HSET => {
                let key = format::read_string(cursor, "key")?;
                let count = format::read_u32(cursor)?;
                format::validate_collection_count(count, "hash")?;
                let mut fields = Vec::with_capacity(format::capped_capacity(count));
                for _ in 0..count {
                    let field = format::read_string(cursor, "field")?;
                    let value = Bytes::from(format::read_bytes(cursor)?);
                    fields.push((field, value));
                }
                Ok(AofRecord::HSet { key, fields })
            }
            TAG_HINCRBY => {
                let key = format::read_string(cursor, "key")?;
                let field = format::read_string(cursor, "field")?;
                let delta = format::read_i64(cursor)?;
                Ok(AofRecord::HIncrBy { key, field, delta })
            }
            TAG_APPEND => {
                let key = format::read_string(cursor, "key")?;
                let value = Bytes::from(format::read_bytes(cursor)?);
                Ok(AofRecord::Append { key, value })
            }
            TAG_SETRANGE => {
                let key = format::read_string(cursor, "key")?;
                let raw = read_nonneg_u64(cursor, "SETRANGE offset")?;
                let offset = usize::try_from(raw).map_err(|_| {
                    FormatError::InvalidData(format!(
                        "SETRANGE offset ({raw}) exceeds platform usize in AOF record"
                    ))
                })?;
                let value = Bytes::from(format::read_bytes(cursor)?);
                Ok(AofRecord::SetRange { key, offset, value })
            }
            TAG_RENAME => {
                let key = format::read_string(cursor, "key")?;
                let newkey = format::read_string(cursor, "newkey")?;
                Ok(AofRecord::Rename { key, newkey })
            }
            TAG_COPY => {
                let source = format::read_string(cursor, "source")?;
                let destination = format::read_string(cursor, "destination")?;
                let replace = format::read_u8(cursor)? != 0;
                Ok(AofRecord::Copy {
                    source,
                    destination,
                    replace,
                })
            }
            TAG_SET_EXPIRE_AT => {
                let key = format::read_string(cursor, "key")?;
                let value = Bytes::from(format::read_bytes(cursor)?);
                let timestamp_ms = read_nonneg_u64(cursor, "SET deadline")?;
                Ok(AofRecord::SetExpireAt {
                    key,
                    value,
                    timestamp_ms,
                })
            }
            TAG_FLUSH_ALL => Ok(AofRecord::FlushAll),
            TAG_CHECKPOINT_LEGACY => Ok(AofRecord::Checkpoint {
                snapshot_id: u64::from(format::read_u32(cursor)?),
            }),
            TAG_CHECKPOINT => Ok(AofRecord::Checkpoint {
                snapshot_id: format::read_u64(cursor)?,
            }),
            TAG_RESTORE => {
                let key = format::read_string(cursor, "key")?;
                let ttl_ms = read_nonneg_u64(cursor, "RESTORE ttl")?;
                let data = Bytes::from(format::read_bytes(cursor)?);
                Ok(AofRecord::Restore { key, ttl_ms, data })
            }
            TAG_SETBIT => {
                let key = format::read_string(cursor, "key")?;
                let offset = read_nonneg_u64(cursor, "SETBIT offset")?;
                let value = format::read_u8(cursor)?;
                if value > 1 {
                    return Err(FormatError::InvalidData(format!(
                        "SETBIT value {value} must be 0 or 1 in AOF record"
                    )));
                }
                Ok(AofRecord::SetBit { key, offset, value })
            }
            TAG_BITOP => {
                let op = format::read_u8(cursor)?;
                if op > 3 {
                    return Err(FormatError::InvalidData(format!(
                        "BITOP: unknown op byte {op} in AOF record"
                    )));
                }
                let dest = format::read_string(cursor, "dest")?;
                let keys = read_string_list(cursor, "key")?;
                Ok(AofRecord::BitOp { op, dest, keys })
            }
            #[cfg(feature = "vector")]
            TAG_VADD => {
                let key = format::read_string(cursor, "key")?;
                let element = format::read_string(cursor, "element")?;
                let dim = format::read_u32(cursor)?;
                if dim == 0 {
                    return Err(FormatError::InvalidData(
                        "vector dimension must be non-zero".into(),
                    ));
                }
                if dim > format::MAX_PERSISTED_VECTOR_DIMS {
                    return Err(FormatError::InvalidData(format!(
                        "vector dimension {dim} exceeds max {}",
                        format::MAX_PERSISTED_VECTOR_DIMS
                    )));
                }
                let vector = format::read_finite_f32s(cursor, dim)?;
                let metric = format::read_u8(cursor)?;
                let quantization = format::read_u8(cursor)?;
                let connectivity = format::read_u32(cursor)?;
                let expansion_add = format::read_u32(cursor)?;
                format::validate_vector_params(
                    metric,
                    quantization,
                    connectivity,
                    expansion_add,
                    dim,
                )?;
                Ok(AofRecord::VAdd {
                    key,
                    element,
                    vector,
                    metric,
                    quantization,
                    connectivity,
                    expansion_add,
                })
            }
            #[cfg(feature = "vector")]
            TAG_VREM => {
                let key = format::read_string(cursor, "key")?;
                let element = format::read_string(cursor, "element")?;
                Ok(AofRecord::VRem { key, element })
            }
            #[cfg(feature = "protobuf")]
            TAG_PROTO_SET => {
                let key = format::read_string(cursor, "key")?;
                let type_name = format::read_string(cursor, "type_name")?;
                let data = Bytes::from(format::read_bytes(cursor)?);
                let expire_ms = format::read_i64(cursor)?;
                Ok(AofRecord::ProtoSet {
                    key,
                    type_name,
                    data,
                    expire_ms,
                })
            }
            #[cfg(feature = "protobuf")]
            TAG_PROTO_REGISTER => {
                let name = format::read_string(cursor, "name")?;
                let descriptor = Bytes::from(format::read_bytes(cursor)?);
                Ok(AofRecord::ProtoRegister { name, descriptor })
            }
            TAG_PFADD => {
                let key = format::read_string(cursor, "key")?;
                let elements = read_bytes_list(cursor, "hyperloglog")?;
                Ok(AofRecord::PfAdd { key, elements })
            }
            TAG_PFSETREGISTERS => {
                let key = format::read_string(cursor, "key")?;
                let registers = Bytes::from(format::read_hll_registers(cursor)?);
                Ok(AofRecord::PfSetRegisters { key, registers })
            }
            _ => Err(FormatError::UnknownTag(tag)),
        }
    }
}
