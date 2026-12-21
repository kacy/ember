//! Data type representations for stored values.
//!
//! Each variant maps to a Redis-like data type. Strings, lists, sorted
//! sets, hashes, sets, HyperLogLogs, vector sets, and protobuf messages
//! are supported.

mod block_list;
pub mod hash;
pub mod hyperloglog;
pub mod list;
pub mod set;
pub mod sorted_set;
#[cfg(feature = "vector")]
pub mod vector;

use bytes::Bytes;

use hash::HashValue;
pub use hyperloglog::HyperLogLog;
pub use list::{InsertPosition, ListSide, ListValue};
pub use set::SetValue;
use sorted_set::SortedSet;

/// Error returned when cloning a [`Value`] fails (for example, when rebuilding
/// an HNSW vector index runs out of memory).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("failed to clone value: {0}")]
pub struct ValueCloneError(String);

/// A stored value in the keyspace.
///
/// Each variant maps to a Redis-like data type. `PartialEq` is implemented
/// manually because `SortedSet` compares ordered `(member, score)` sequences.
/// Fallible cloning goes through [`Value::try_clone`] because cloning an HNSW
/// vector index can fail under memory pressure.
#[derive(Debug)]
pub enum Value {
    /// Binary-safe string data. Uses `Bytes` for cheap cloning
    /// and zero-copy slicing.
    String(Bytes),

    /// Ordered list of binary-safe elements, with O(1) push and pop at
    /// both ends.
    List(ListValue),

    /// Sorted set of unique string members, each with a float score.
    /// Members are ordered by (score, member_name). Boxed to keep the
    /// Value enum small — SortedSet is the largest variant by far.
    SortedSet(Box<SortedSet>),

    /// Hash map of field names to values. Uses a dual-representation
    /// scheme: small hashes (≤32 fields) use a packed byte buffer for cache
    /// locality, larger hashes auto-promote to an `IndexMap`. Boxed to reduce
    /// inline Value enum size.
    Hash(Box<HashValue>),

    /// Set of unique string members. Boxed to reduce inline Value enum
    /// size.
    Set(Box<SetValue>),

    /// Probabilistic HyperLogLog cardinality estimator (p = 14, m = 16,384).
    /// Boxed to keep `std::mem::size_of::<Value>()` unchanged.
    HyperLogLog(Box<HyperLogLog>),

    /// HNSW-backed vector set for similarity search. Each element is a
    /// named string mapped to a dense float vector. Boxed: inline, it made
    /// every `Value` (and every keyspace entry) three times larger.
    #[cfg(feature = "vector")]
    Vector(Box<vector::VectorSet>),

    /// A protobuf message value. Stores the fully-qualified message type
    /// name alongside the serialized bytes. Validation happens at the
    /// server layer before storage.
    #[cfg(feature = "protobuf")]
    Proto { type_name: String, data: Bytes },
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::String(a), Value::String(b)) => a == b,
            (Value::List(a), Value::List(b)) => a == b,
            (Value::SortedSet(a), Value::SortedSet(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b.iter())
                        .all(|((m1, s1), (m2, s2))| m1 == m2 && s1 == s2)
            }
            (Value::Hash(a), Value::Hash(b)) => a == b,
            (Value::Set(a), Value::Set(b)) => a == b,
            (Value::HyperLogLog(a), Value::HyperLogLog(b)) => a == b,
            #[cfg(feature = "vector")]
            (Value::Vector(a), Value::Vector(b)) => a == b,
            #[cfg(feature = "protobuf")]
            (
                Value::Proto {
                    type_name: t1,
                    data: d1,
                },
                Value::Proto {
                    type_name: t2,
                    data: d2,
                },
            ) => t1 == t2 && d1 == d2,
            _ => false,
        }
    }
}

impl Value {
    /// Fallibly clones this value.
    ///
    /// Cheap for strings (`Bytes` refcount bump) and in-memory collections;
    /// rebuilds the HNSW index for vector sets and propagates allocation or
    /// index errors instead of silently returning corrupt data.
    pub fn try_clone(&self) -> Result<Self, ValueCloneError> {
        Ok(match self {
            Value::String(b) => Value::String(b.clone()),
            Value::List(l) => Value::List(l.clone()),
            Value::SortedSet(ss) => Value::SortedSet(ss.clone()),
            Value::Hash(h) => Value::Hash(h.clone()),
            Value::Set(s) => Value::Set(s.clone()),
            Value::HyperLogLog(hll) => Value::HyperLogLog(hll.clone()),
            #[cfg(feature = "vector")]
            Value::Vector(vs) => Value::Vector(Box::new(
                vs.try_clone().map_err(|e| ValueCloneError(e.to_string()))?,
            )),
            #[cfg(feature = "protobuf")]
            Value::Proto { type_name, data } => Value::Proto {
                type_name: type_name.clone(),
                data: data.clone(),
            },
        })
    }

    pub(crate) fn as_string(&self) -> Option<&Bytes> {
        match self {
            Value::String(b) => Some(b),
            _ => None,
        }
    }

    pub(crate) fn as_list(&self) -> Option<&ListValue> {
        match self {
            Value::List(list) => Some(list),
            _ => None,
        }
    }

    pub(crate) fn as_list_mut(&mut self) -> Option<&mut ListValue> {
        match self {
            Value::List(list) => Some(list),
            _ => None,
        }
    }

    pub(crate) fn as_set(&self) -> Option<&SetValue> {
        match self {
            Value::Set(set) => Some(set),
            _ => None,
        }
    }

    pub(crate) fn as_set_mut(&mut self) -> Option<&mut SetValue> {
        match self {
            Value::Set(set) => Some(set),
            _ => None,
        }
    }

    pub(crate) fn as_hash(&self) -> Option<&HashValue> {
        match self {
            Value::Hash(hash) => Some(hash),
            _ => None,
        }
    }

    pub(crate) fn as_hash_mut(&mut self) -> Option<&mut HashValue> {
        match self {
            Value::Hash(hash) => Some(hash),
            _ => None,
        }
    }

    pub(crate) fn as_zset(&self) -> Option<&SortedSet> {
        match self {
            Value::SortedSet(zset) => Some(zset),
            _ => None,
        }
    }

    pub(crate) fn as_zset_mut(&mut self) -> Option<&mut SortedSet> {
        match self {
            Value::SortedSet(zset) => Some(zset),
            _ => None,
        }
    }

    pub(crate) fn as_hll(&self) -> Option<&HyperLogLog> {
        match self {
            Value::HyperLogLog(hll) => Some(hll),
            _ => None,
        }
    }

    pub(crate) fn as_hll_mut(&mut self) -> Option<&mut HyperLogLog> {
        match self {
            Value::HyperLogLog(hll) => Some(hll),
            _ => None,
        }
    }

    #[cfg(feature = "vector")]
    pub(crate) fn as_vector(&self) -> Option<&vector::VectorSet> {
        match self {
            Value::Vector(vs) => Some(vs),
            _ => None,
        }
    }

    #[cfg(feature = "vector")]
    pub(crate) fn as_vector_mut(&mut self) -> Option<&mut vector::VectorSet> {
        match self {
            Value::Vector(vs) => Some(vs),
            _ => None,
        }
    }

    /// Returns `true` for a list, set, hash, sorted set, or vector set with no
    /// members. The keyspace removes such keys, as Redis does.
    pub(crate) fn is_empty_collection(&self) -> bool {
        match self {
            Value::List(list) => list.is_empty(),
            Value::Set(set) => set.is_empty(),
            Value::Hash(hash) => hash.is_empty(),
            Value::SortedSet(zset) => zset.is_empty(),
            #[cfg(feature = "vector")]
            Value::Vector(vs) => vs.is_empty(),
            _ => false,
        }
    }
}

/// Returns the type name for a value, matching Redis TYPE command output.
pub fn type_name(value: &Value) -> &'static str {
    match value {
        Value::String(_) => "string",
        Value::List(_) => "list",
        Value::SortedSet(_) => "zset",
        Value::Hash(_) => "hash",
        Value::Set(_) => "set",
        Value::HyperLogLog(_) => "hyperloglog",
        #[cfg(feature = "vector")]
        Value::Vector(_) => "vectorset",
        #[cfg(feature = "protobuf")]
        Value::Proto { .. } => "proto",
    }
}

/// Returns the internal encoding name for a value, matching Redis OBJECT ENCODING output.
pub fn encoding_name(value: &Value) -> &'static str {
    match value {
        Value::String(b) => {
            if let Ok(s) = std::str::from_utf8(b) {
                if s.parse::<i64>().is_ok() {
                    return "int";
                }
            }
            if b.len() <= 24 {
                "embstr"
            } else {
                "raw"
            }
        }
        Value::List(_) => "listpack",
        Value::Hash(h) => h.encoding_name(),
        Value::Set(_) => "hashtable",
        Value::SortedSet(_) => "skiplist",
        Value::HyperLogLog(hll) => hll.encoding_name(),
        #[cfg(feature = "vector")]
        Value::Vector(_) => "hnsw",
        #[cfg(feature = "protobuf")]
        Value::Proto { .. } => "raw",
    }
}

/// Converts Redis-style indices (supporting negative values) to a
/// clamped `(start, stop)` pair.
///
/// Negative indices count back from `len` (e.g. -1 = last element).
/// Out-of-bounds stop is clamped to `len - 1`; out-of-bounds negative
/// stop clamps to -1 so the caller sees `start > stop` (empty range).
/// Returns `(0, -1)` for empty collections.
pub fn normalize_range(start: i64, stop: i64, len: i64) -> (i64, i64) {
    if len == 0 {
        return (0, -1);
    }

    // resolve negative indices, clamp floor to 0
    let s = if start < 0 {
        (len + start).max(0)
    } else {
        start
    };

    // resolve negative indices, clamp floor to -1 so that a
    // hugely-negative stop produces an empty range
    let e = if stop < 0 {
        (len + stop).max(-1)
    } else {
        stop.min(len - 1)
    };

    (s, e)
}
