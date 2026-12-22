//! Request dispatch: executes a [`ShardRequest`] against a [`Keyspace`] and
//! emits any resulting [`AofRecord`]s directly when write logging is active.

use std::time::Duration;

use bytes::Bytes;
use ember_persistence::aof::AofRecord;
use ember_persistence::snapshot::{self, SnapValue};

use crate::keyspace::{
    AppendError, CopyError, ExpiryUpdate, IncrError, IncrFloatError, InsertPosition, Keyspace,
    ListSide, LsetError, PfRegistersError, RandomSampleError, RenameError, SetCondition, SetResult,
    SortError, WriteError, WrongType, ZAddError, MAX_STRING_LEN,
};
#[cfg(feature = "vector")]
use crate::keyspace::{VectorSearchError, VectorWriteError};
use crate::memory;
use crate::types::sorted_set::SortedSet;
use crate::types::Value;

use super::request::{LInsertRequest, ScoreSide};
#[cfg(feature = "protobuf")]
use super::request::{ProtoFindRequest, ProtoSetRequest};
#[cfg(feature = "vector")]
use super::request::{VAddBatchRequest, VAddRequest};
use super::{aof, persistence, ShardRequest, ShardResponse};

/// Largest element count `SRANDMEMBER`, `ZRANDMEMBER`, and `HRANDFIELD` may return.
const MAX_RANDOM_COUNT: u64 = 10_000_000;

/// Largest estimated reply size in bytes (64 MiB) for negative-count
/// (with-replacement) random sampling commands (`HRANDFIELD`, `SRANDMEMBER`,
/// `ZRANDMEMBER`).
const MAX_RANDOM_BYTES: usize = 64 * 1024 * 1024;

impl From<WrongType> for ShardResponse {
    fn from(_: WrongType) -> Self {
        Self::WrongType
    }
}

impl From<WriteError> for ShardResponse {
    fn from(err: WriteError) -> Self {
        match err {
            WriteError::WrongType => Self::WrongType,
            WriteError::OutOfMemory => Self::OutOfMemory,
        }
    }
}

/// Generates `From<Error> for ShardResponse` impls that map `WrongType` and/or
/// `OutOfMemory` to dedicated response variants and everything else to `Err`.
macro_rules! impl_response_from {
    (wrong_type_oom: $($err:ty),+ $(,)?) => {
        $(impl From<$err> for ShardResponse {
            fn from(err: $err) -> Self {
                match err {
                    <$err>::WrongType => Self::WrongType,
                    <$err>::OutOfMemory => Self::OutOfMemory,
                    other => Self::Err(other.to_string()),
                }
            }
        })+
    };
    (wrong_type: $($err:ty),+ $(,)?) => {
        $(impl From<$err> for ShardResponse {
            fn from(err: $err) -> Self {
                match err {
                    <$err>::WrongType => Self::WrongType,
                    other => Self::Err(other.to_string()),
                }
            }
        })+
    };
    (oom: $($err:ty),+ $(,)?) => {
        $(impl From<$err> for ShardResponse {
            fn from(err: $err) -> Self {
                match err {
                    <$err>::OutOfMemory => Self::OutOfMemory,
                    other => Self::Err(other.to_string()),
                }
            }
        })+
    };
}

impl_response_from!(
    wrong_type_oom: IncrError,
    IncrFloatError,
    ZAddError,
    AppendError,
    LsetError,
    PfRegistersError,
);
impl_response_from!(wrong_type: RandomSampleError, SortError);
impl_response_from!(oom: RenameError, CopyError);

#[cfg(feature = "vector")]
impl_response_from!(wrong_type_oom: VectorWriteError);
#[cfg(feature = "vector")]
impl_response_from!(wrong_type: VectorSearchError);

/// Maps a keyspace `Result` into a [`ShardResponse`] via `From<E>`.
#[inline]
fn respond<T, E: Into<ShardResponse>>(
    result: Result<T, E>,
    map: impl FnOnce(T) -> ShardResponse,
) -> ShardResponse {
    match result {
        Ok(val) => map(val),
        Err(err) => err.into(),
    }
}

/// Pushes a single AOF record when write logging is active.
#[inline]
fn record_aof(aof: Option<&mut aof::AofBatch>, make: impl FnOnce() -> AofRecord) {
    if let Some(records) = aof {
        records.push(make());
    }
}

/// Returns `ShardResponse::Bool(ok)` and logs a single AOF record if `ok`.
#[inline]
fn respond_bool(
    ok: bool,
    aof: Option<&mut aof::AofBatch>,
    make: impl FnOnce() -> AofRecord,
) -> ShardResponse {
    if ok {
        record_aof(aof, make);
    }
    ShardResponse::Bool(ok)
}

/// Consumes `req`, runs it against `ks`, and appends any mutation records to
/// `aof` when logging is enabled (`Some`).
///
/// Admin control requests and blocking list pops are intercepted before
/// reaching `dispatch`.
pub(super) fn dispatch(
    ks: &mut Keyspace,
    req: ShardRequest,
    aof: Option<&mut aof::AofBatch>,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> ShardResponse {
    match req {
        // Hot-path string and whole-key operations
        ShardRequest::Get { key } => respond(ks.get_string(&key), |v| {
            ShardResponse::Value(v.map(Value::String))
        }),
        ShardRequest::Set {
            key,
            value,
            expire,
            condition,
        } => dispatch_set(ks, key, value, expire, condition, aof),
        ShardRequest::Del { key } => respond_bool(ks.del(&key), aof, || AofRecord::Del { key }),
        ShardRequest::Exists { key } => ShardResponse::Bool(ks.exists(&key)),
        ShardRequest::Incr { key } => respond(ks.incr(&key), |v| {
            record_aof(aof, || AofRecord::Incr { key });
            ShardResponse::Integer(v)
        }),
        ShardRequest::Decr { key } => respond(ks.decr(&key), |v| {
            record_aof(aof, || AofRecord::Decr { key });
            ShardResponse::Integer(v)
        }),
        ShardRequest::IncrBy { key, delta } => respond(ks.incr_by(&key, delta), |v| {
            record_aof(aof, || AofRecord::IncrBy { key, delta });
            ShardResponse::Integer(v)
        }),
        ShardRequest::DecrBy { key, delta } => {
            let Some(neg) = delta.checked_neg() else {
                return ShardResponse::Err("ERR increment or decrement would overflow".into());
            };
            respond(ks.incr_by(&key, neg), |v| {
                record_aof(aof, || AofRecord::DecrBy { key, delta });
                ShardResponse::Integer(v)
            })
        }
        ShardRequest::IncrByFloat { key, delta } => dispatch_incr_by_float(ks, key, delta, aof),
        ShardRequest::Append { key, value } => respond(ks.append(&key, &value), |len| {
            record_aof(aof, || AofRecord::Append { key, value });
            ShardResponse::Len(len)
        }),
        ShardRequest::Strlen { key } => respond(ks.strlen(&key), ShardResponse::Len),
        ShardRequest::GetRange { key, start, end } => respond(ks.getrange(&key, start, end), |d| {
            ShardResponse::Value(Some(Value::String(d)))
        }),
        ShardRequest::SetRange { key, offset, value } => {
            if offset.saturating_add(value.len()) > MAX_STRING_LEN {
                return ShardResponse::Err(
                    "ERR string exceeds maximum allowed size (512MB)".into(),
                );
            }
            respond(ks.setrange(&key, offset, &value), |len| {
                record_aof(aof, || AofRecord::SetRange { key, offset, value });
                ShardResponse::Len(len)
            })
        }
        ShardRequest::GetBit { key, offset } => respond(ks.getbit(&key, offset), |b| {
            ShardResponse::Integer(b as i64)
        }),
        ShardRequest::SetBit { key, offset, value } => {
            if offset >= MAX_STRING_LEN as u64 * 8 {
                return ShardResponse::Err(
                    "ERR bit offset is not an integer or out of range".into(),
                );
            }
            respond(ks.setbit(&key, offset, value), |old| {
                record_aof(aof, || AofRecord::SetBit { key, offset, value });
                ShardResponse::Integer(old as i64)
            })
        }
        ShardRequest::BitCount { key, range } => respond(ks.bitcount(&key, range), |n| {
            ShardResponse::Integer(n as i64)
        }),
        ShardRequest::BitPos { key, bit, range } => {
            respond(ks.bitpos(&key, bit, range), ShardResponse::Integer)
        }
        ShardRequest::BitOp { op, dest, keys } => {
            let aof_dest = aof.as_ref().map(|_| dest.clone());
            respond(ks.bitop_bytes(op, dest, &keys), |result| {
                let len = result.as_ref().map_or(0, Bytes::len);
                if let (Some(records), Some(key)) = (aof, aof_dest) {
                    match result {
                        Some(value) => records.push(AofRecord::Set {
                            key,
                            value,
                            expire_ms: -1,
                        }),
                        None => records.push(AofRecord::Del { key }),
                    }
                }
                ShardResponse::Integer(len as i64)
            })
        }
        ShardRequest::GetDel { key } => respond(ks.getdel(&key), |val| {
            if val.is_some() {
                record_aof(aof, || AofRecord::Del { key });
            }
            ShardResponse::Value(val.map(Value::String))
        }),
        ShardRequest::GetEx { key, expire } => dispatch_getex(ks, key, expire, aof),
        ShardRequest::GetSet { key, value } => {
            let aof_val = aof.as_ref().map(|_| value.clone());
            respond(ks.getset(&key, value), |old| {
                record_aof(aof, || AofRecord::Set {
                    key,
                    value: aof_val.unwrap_or_default(),
                    expire_ms: -1,
                });
                ShardResponse::Value(old.map(Value::String))
            })
        }
        ShardRequest::MSetNx { pairs } => respond(ks.msetnx(&pairs), |set| {
            if set {
                if let Some(records) = aof {
                    records.extend(pairs.into_iter().map(|(key, value)| AofRecord::Set {
                        key,
                        value,
                        expire_ms: -1,
                    }));
                }
            }
            ShardResponse::Bool(set)
        }),

        // Keyspace & TTL operations
        ShardRequest::Keys { pattern } => ShardResponse::StringArray(ks.keys(&pattern)),
        ShardRequest::Rename { key, newkey } => respond(ks.rename(&key, &newkey), |()| {
            record_aof(aof, || AofRecord::Rename { key, newkey });
            ShardResponse::Ok
        }),
        ShardRequest::RenameNx { key, newkey } => respond(ks.renamenx(&key, &newkey), |renamed| {
            respond_bool(renamed, aof, || AofRecord::Rename { key, newkey })
        }),
        ShardRequest::Copy {
            source,
            destination,
            replace,
        } => respond(ks.copy(&source, &destination, replace), |copied| {
            respond_bool(copied, aof, || AofRecord::Copy {
                source,
                destination,
                replace,
            })
        }),
        ShardRequest::ObjectEncoding { key } => ShardResponse::EncodingName(ks.encoding(&key)),
        ShardRequest::DelIfVersion { key, version } => {
            // `peek_version` avoids inserting untracked/expired keys into `versions`.
            let deleted = ks.peek_version(&key) == Some(version) && ks.del(&key);
            respond_bool(deleted, aof, || AofRecord::Del { key })
        }
        ShardRequest::Unlink { key } => {
            respond_bool(ks.unlink(&key), aof, || AofRecord::Del { key })
        }
        ShardRequest::RandomKey => ShardResponse::OptionalString(ks.random_key()),
        ShardRequest::Touch { key } => ShardResponse::Bool(ks.touch(&key)),
        ShardRequest::Sort {
            key,
            desc,
            alpha,
            limit,
        } => respond(ks.sort(&key, desc, alpha, limit), ShardResponse::Array),
        ShardRequest::Expire { key, seconds } => {
            respond_bool(ks.expire(&key, seconds), aof, || {
                aof::expire_at(key, Duration::from_secs(seconds))
            })
        }
        ShardRequest::Expireat { key, timestamp } => {
            respond_bool(ks.expireat(&key, timestamp), aof, || AofRecord::Pexpireat {
                key,
                timestamp_ms: timestamp.saturating_mul(1000),
            })
        }
        ShardRequest::Pexpire { key, milliseconds } => {
            respond_bool(ks.pexpire(&key, milliseconds), aof, || {
                aof::expire_at(key, Duration::from_millis(milliseconds))
            })
        }
        ShardRequest::Pexpireat { key, timestamp_ms } => {
            respond_bool(ks.pexpireat(&key, timestamp_ms), aof, || {
                AofRecord::Pexpireat { key, timestamp_ms }
            })
        }
        ShardRequest::Persist { key } => {
            respond_bool(ks.persist(&key), aof, || AofRecord::Persist { key })
        }
        ShardRequest::Ttl { key } => ShardResponse::Ttl(ks.ttl(&key)),
        ShardRequest::Pttl { key } => ShardResponse::Ttl(ks.pttl(&key)),
        ShardRequest::Expiretime { key } => ShardResponse::Integer(ks.expiretime(&key)),
        ShardRequest::Pexpiretime { key } => ShardResponse::Integer(ks.pexpiretime(&key)),
        ShardRequest::MemoryUsage { key } => ShardResponse::OptionalInt(ks.memory_usage(&key)),
        ShardRequest::Type { key } => ShardResponse::TypeName(ks.value_type(&key)),
        ShardRequest::DbSize => ShardResponse::Len(ks.len()),
        ShardRequest::Stats => ShardResponse::Stats(Box::new(ks.stats())),
        ShardRequest::KeyVersion { key } => ShardResponse::Version(ks.key_version(&key)),
        ShardRequest::FlushDb => {
            ks.clear();
            record_aof(aof, || AofRecord::FlushAll);
            ShardResponse::Ok
        }
        ShardRequest::FlushDbAsync => {
            ks.flush_async();
            record_aof(aof, || AofRecord::FlushAll);
            ShardResponse::Ok
        }
        ShardRequest::Scan {
            cursor,
            count,
            pattern,
        } => {
            let (cursor, keys) = ks.scan_keys(cursor, count, pattern.as_deref());
            ShardResponse::Scan { cursor, keys }
        }
        ShardRequest::CountKeysInSlot { slot } => ShardResponse::Len(ks.count_keys_in_slot(slot)),
        ShardRequest::GetKeysInSlot { slot, count } => {
            ShardResponse::StringArray(ks.get_keys_in_slot(slot, count))
        }
        ShardRequest::DumpKey { key } => dispatch_dump(ks, &key),
        ShardRequest::RestoreKey {
            key,
            ttl_ms,
            data,
            replace,
        } => dispatch_restore(
            ks,
            key,
            ttl_ms,
            data,
            replace,
            aof,
            #[cfg(feature = "protobuf")]
            schema_registry,
        ),
        ShardRequest::ReplicateRestoreKey { key, ttl, data } => dispatch_replicate_restore(
            ks,
            key,
            ttl,
            data,
            aof,
            #[cfg(feature = "protobuf")]
            schema_registry,
        ),

        // List operations
        ShardRequest::LPush { key, values } => respond(ks.lpush(&key, &values), |len| {
            record_aof(aof, || AofRecord::LPush { key, values });
            ShardResponse::Len(len)
        }),
        ShardRequest::LPushX { key, values } => respond(ks.lpushx(&key, &values), |len| {
            if len > 0 {
                record_aof(aof, || AofRecord::LPush { key, values });
            }
            ShardResponse::Len(len)
        }),
        ShardRequest::RPush { key, values } => respond(ks.rpush(&key, &values), |len| {
            record_aof(aof, || AofRecord::RPush { key, values });
            ShardResponse::Len(len)
        }),
        ShardRequest::RPushX { key, values } => respond(ks.rpushx(&key, &values), |len| {
            if len > 0 {
                record_aof(aof, || AofRecord::RPush { key, values });
            }
            ShardResponse::Len(len)
        }),
        ShardRequest::LPop { key } => respond(ks.lpop(&key), |val| {
            if val.is_some() {
                record_aof(aof, || AofRecord::LPop { key });
            }
            ShardResponse::Value(val.map(Value::String))
        }),
        ShardRequest::RPop { key } => respond(ks.rpop(&key), |val| {
            if val.is_some() {
                record_aof(aof, || AofRecord::RPop { key });
            }
            ShardResponse::Value(val.map(Value::String))
        }),
        ShardRequest::LPopCount { key, count } => {
            dispatch_list_pop_count(ks, key, ListSide::Left, count, aof)
        }
        ShardRequest::RPopCount { key, count } => {
            dispatch_list_pop_count(ks, key, ListSide::Right, count, aof)
        }
        ShardRequest::LmpopSingle { key, side, count } => {
            dispatch_list_pop_count(ks, key, side, count, aof)
        }
        ShardRequest::LRange { key, start, stop } => {
            respond(ks.lrange(&key, start, stop), ShardResponse::Array)
        }
        ShardRequest::LLen { key } => respond(ks.llen(&key), ShardResponse::Len),
        ShardRequest::LIndex { key, index } => respond(ks.lindex(&key, index), |v| {
            ShardResponse::Value(v.map(Value::String))
        }),
        ShardRequest::LSet { key, index, value } => {
            let aof_val = aof.as_ref().map(|_| value.clone());
            respond(ks.lset(&key, index, value), |()| {
                record_aof(aof, || AofRecord::LSet {
                    key,
                    index,
                    value: aof_val.unwrap_or_default(),
                });
                ShardResponse::Ok
            })
        }
        ShardRequest::LTrim { key, start, stop } => respond(ks.ltrim(&key, start, stop), |()| {
            record_aof(aof, || AofRecord::LTrim { key, start, stop });
            ShardResponse::Ok
        }),
        ShardRequest::LInsert(req) => dispatch_linsert(ks, *req, aof),
        ShardRequest::LRem { key, count, value } => {
            respond(ks.lrem(&key, count, &value), |removed| {
                if removed > 0 {
                    record_aof(aof, || AofRecord::LRem { key, count, value });
                }
                ShardResponse::Len(removed)
            })
        }
        ShardRequest::LPos {
            key,
            element,
            rank,
            count,
            maxlen,
        } => respond(
            ks.lpos(&key, &element, rank, count, maxlen),
            ShardResponse::IntegerArray,
        ),
        ShardRequest::LMove {
            source,
            destination,
            src_side,
            dst_side,
        } => dispatch_lmove(ks, source, destination, src_side, dst_side, aof),

        // Sorted set operations
        ShardRequest::ZAdd {
            key,
            members,
            flags,
        } => respond(ks.zadd(&key, &members, &flags), |result| {
            if !result.applied.is_empty() {
                record_aof(aof, || AofRecord::ZAdd {
                    key,
                    members: result.applied,
                });
            }
            ShardResponse::Len(result.count)
        }),
        ShardRequest::ZRem { key, members } => respond(ks.zrem(&key, &members), |removed| {
            let count = removed.len();
            if count > 0 {
                record_aof(aof, || AofRecord::ZRem {
                    key,
                    members: removed,
                });
            }
            ShardResponse::Len(count)
        }),
        ShardRequest::ZScore { key, member } => {
            respond(ks.zscore(&key, &member), ShardResponse::Score)
        }
        ShardRequest::ZMScore { key, members } => {
            respond(ks.zmscore(&key, &members), ShardResponse::OptionalScores)
        }
        ShardRequest::ZRank { key, member } => {
            respond(ks.zrank(&key, &member), ShardResponse::Rank)
        }
        ShardRequest::ZRevRank { key, member } => {
            respond(ks.zrevrank(&key, &member), ShardResponse::Rank)
        }
        ShardRequest::ZCard { key } => respond(ks.zcard(&key), ShardResponse::Len),
        ShardRequest::ZRange { key, start, stop } => {
            respond(ks.zrange(&key, start, stop), ShardResponse::ScoredArray)
        }
        ShardRequest::ZRevRange { key, start, stop } => {
            respond(ks.zrevrange(&key, start, stop), ShardResponse::ScoredArray)
        }
        ShardRequest::ZCount { key, min, max } => {
            respond(ks.zcount(&key, min, max), ShardResponse::Len)
        }
        ShardRequest::ZIncrBy {
            key,
            increment,
            member,
        } => respond(ks.zincrby(&key, increment, &member), |new_score| {
            // Persist as ZADD with the final score to avoid float drift on replay.
            record_aof(aof, || AofRecord::ZAdd {
                key,
                members: vec![(new_score, member)],
            });
            ShardResponse::Score(Some(new_score))
        }),
        ShardRequest::ZRangeByScore {
            key,
            min,
            max,
            offset,
            count,
        } => respond(
            ks.zrangebyscore(&key, min, max, offset, count),
            ShardResponse::ScoredArray,
        ),
        ShardRequest::ZRevRangeByScore {
            key,
            min,
            max,
            offset,
            count,
        } => respond(
            ks.zrevrangebyscore(&key, min, max, offset, count),
            ShardResponse::ScoredArray,
        ),
        ShardRequest::ZRangeByLex(req) => respond(
            ks.zrangebylex(&req.key, &req.min, &req.max, req.offset, req.count),
            ShardResponse::StringArray,
        ),
        ShardRequest::ZLexCount(req) => respond(
            ks.zlexcount(&req.key, &req.min, &req.max),
            ShardResponse::Len,
        ),
        ShardRequest::ZPopMin { key, count } => {
            dispatch_zpop(ks, key, ScoreSide::Min, count, false, aof)
        }
        ShardRequest::ZPopMax { key, count } => {
            dispatch_zpop(ks, key, ScoreSide::Max, count, false, aof)
        }
        ShardRequest::ZmpopSingle { key, side, count } => {
            dispatch_zpop(ks, key, side, count, true, aof)
        }
        ShardRequest::ZDiff { keys } => respond(ks.zdiff(&keys), ShardResponse::ScoredArray),
        ShardRequest::ZInter { keys } => respond(ks.zinter(&keys), ShardResponse::ScoredArray),
        ShardRequest::ZUnion { keys } => respond(ks.zunion(&keys), ShardResponse::ScoredArray),
        ShardRequest::ZDiffStore { dest, keys } => {
            let res = ks.zdiffstore(&dest, &keys);
            dispatch_store_result(res, dest, aof, |key, members| AofRecord::ZAdd {
                key,
                members,
            })
        }
        ShardRequest::ZInterStore { dest, keys } => {
            let res = ks.zinterstore(&dest, &keys);
            dispatch_store_result(res, dest, aof, |key, members| AofRecord::ZAdd {
                key,
                members,
            })
        }
        ShardRequest::ZUnionStore { dest, keys } => {
            let res = ks.zunionstore(&dest, &keys);
            dispatch_store_result(res, dest, aof, |key, members| AofRecord::ZAdd {
                key,
                members,
            })
        }
        ShardRequest::ZRandMember {
            key,
            count,
            with_scores,
        } => {
            if count.is_some_and(|c| c.unsigned_abs() > MAX_RANDOM_COUNT) {
                return ShardResponse::Err("ERR value is out of range".into());
            }
            respond(
                ks.zrandmember_bounded(&key, count, with_scores, MAX_RANDOM_BYTES),
                ShardResponse::ZRandMemberResult,
            )
        }
        ShardRequest::ZScan {
            key,
            cursor,
            count,
            pattern,
        } => respond(
            ks.scan_sorted_set(&key, cursor, count, pattern.as_deref()),
            |(next, members)| {
                let mut items = Vec::with_capacity(members.len() * 2);
                for (member, score) in members {
                    items.push(Bytes::from(member));
                    items.push(Bytes::from(score.to_string()));
                }
                ShardResponse::CollectionScan {
                    cursor: next,
                    items,
                }
            },
        ),

        // Hash operations
        ShardRequest::HSet { key, fields } => respond(ks.hset(&key, &fields), |count| {
            record_aof(aof, || AofRecord::HSet { key, fields });
            ShardResponse::Len(count)
        }),
        ShardRequest::HGet { key, field } => respond(ks.hget(&key, &field), |v| {
            ShardResponse::Value(v.map(Value::String))
        }),
        ShardRequest::HGetAll { key } => respond(ks.hgetall(&key), ShardResponse::HashFields),
        ShardRequest::HDel { key, fields } => respond(ks.hdel(&key, &fields), |removed| {
            let count = removed.len();
            if count > 0 {
                record_aof(aof, || AofRecord::HDel {
                    key,
                    fields: removed,
                });
            }
            ShardResponse::Len(count)
        }),
        ShardRequest::HExists { key, field } => {
            respond(ks.hexists(&key, &field), ShardResponse::Bool)
        }
        ShardRequest::HLen { key } => respond(ks.hlen(&key), ShardResponse::Len),
        ShardRequest::HIncrBy { key, field, delta } => {
            respond(ks.hincrby(&key, &field, delta), |val| {
                record_aof(aof, || AofRecord::HIncrBy { key, field, delta });
                ShardResponse::Integer(val)
            })
        }
        ShardRequest::HIncrByFloat { key, field, delta } => {
            respond(ks.hincrbyfloat(&key, &field, delta), |val| {
                // Persist as HSET with the resulting float string to avoid replay drift.
                record_aof(aof, || AofRecord::HSet {
                    key,
                    fields: vec![(field, Bytes::from(val.clone()))],
                });
                ShardResponse::BulkString(val)
            })
        }
        ShardRequest::HKeys { key } => respond(ks.hkeys(&key), ShardResponse::StringArray),
        ShardRequest::HVals { key } => respond(ks.hvals(&key), ShardResponse::Array),
        ShardRequest::HMGet { key, fields } => {
            respond(ks.hmget(&key, &fields), ShardResponse::OptionalArray)
        }
        ShardRequest::HRandField {
            key,
            count,
            with_values,
        } => {
            if count.is_some_and(|c| c.unsigned_abs() > MAX_RANDOM_COUNT) {
                return ShardResponse::Err("ERR value is out of range".into());
            }
            respond(
                ks.hrandfield_bounded(&key, count, with_values, MAX_RANDOM_BYTES),
                ShardResponse::HRandFieldResult,
            )
        }
        ShardRequest::HScan {
            key,
            cursor,
            count,
            pattern,
        } => respond(
            ks.scan_hash(&key, cursor, count, pattern.as_deref()),
            |(next, fields)| {
                let mut items = Vec::with_capacity(fields.len() * 2);
                for (field, value) in fields {
                    items.push(Bytes::from(field));
                    items.push(value);
                }
                ShardResponse::CollectionScan {
                    cursor: next,
                    items,
                }
            },
        ),

        // Set operations
        ShardRequest::SAdd { key, members } => respond(ks.sadd(&key, &members), |count| {
            if count > 0 {
                record_aof(aof, || AofRecord::SAdd { key, members });
            }
            ShardResponse::Len(count)
        }),
        ShardRequest::SRem { key, members } => respond(ks.srem(&key, &members), |count| {
            if count > 0 {
                record_aof(aof, || AofRecord::SRem { key, members });
            }
            ShardResponse::Len(count)
        }),
        ShardRequest::SMembers { key } => respond(ks.smembers(&key), ShardResponse::StringArray),
        ShardRequest::SIsMember { key, member } => {
            respond(ks.sismember(&key, &member), ShardResponse::Bool)
        }
        ShardRequest::SCard { key } => respond(ks.scard(&key), ShardResponse::Len),
        ShardRequest::SUnion { keys } => respond(ks.sunion(&keys), ShardResponse::StringArray),
        ShardRequest::SInter { keys } => respond(ks.sinter(&keys), ShardResponse::StringArray),
        ShardRequest::SDiff { keys } => respond(ks.sdiff(&keys), ShardResponse::StringArray),
        ShardRequest::SUnionStore { dest, keys } => {
            let res = ks.sunionstore(&dest, &keys);
            dispatch_store_result(res, dest, aof, |key, members| AofRecord::SAdd {
                key,
                members,
            })
        }
        ShardRequest::SInterStore { dest, keys } => {
            let res = ks.sinterstore(&dest, &keys);
            dispatch_store_result(res, dest, aof, |key, members| AofRecord::SAdd {
                key,
                members,
            })
        }
        ShardRequest::SDiffStore { dest, keys } => {
            let res = ks.sdiffstore(&dest, &keys);
            dispatch_store_result(res, dest, aof, |key, members| AofRecord::SAdd {
                key,
                members,
            })
        }
        ShardRequest::SRandMember { key, count } => {
            if count.unsigned_abs() > MAX_RANDOM_COUNT {
                return ShardResponse::Err("ERR value is out of range".into());
            }
            respond(
                ks.srandmember_bounded(&key, count, MAX_RANDOM_BYTES),
                ShardResponse::StringArray,
            )
        }
        ShardRequest::SPop { key, count } => respond(ks.spop(&key, count), |members| {
            if !members.is_empty() {
                record_aof(aof, || AofRecord::SRem {
                    key,
                    members: members.clone(),
                });
            }
            ShardResponse::StringArray(members)
        }),
        ShardRequest::SMisMember { key, members } => {
            respond(ks.smismember(&key, &members), ShardResponse::BoolArray)
        }
        ShardRequest::SMove {
            source,
            destination,
            member,
        } => respond(ks.smove(&source, &destination, &member), |moved| {
            if moved {
                if let Some(records) = aof {
                    let self_move_expiry = if source == destination {
                        ks.entry_expiry_unix_ms(&source)
                    } else {
                        None
                    };
                    let expire_key = self_move_expiry.map(|_| destination.clone());
                    records.push(AofRecord::SRem {
                        key: source,
                        members: vec![member.clone()],
                    });
                    records.push(AofRecord::SAdd {
                        key: destination,
                        members: vec![member],
                    });
                    if let (Some(key), Some(timestamp_ms)) = (expire_key, self_move_expiry) {
                        records.push(AofRecord::Pexpireat { key, timestamp_ms });
                    }
                }
            }
            ShardResponse::Bool(moved)
        }),
        ShardRequest::SInterCard { keys, limit } => respond(ks.sintercard(&keys, limit), |n| {
            ShardResponse::Integer(n as i64)
        }),
        ShardRequest::SScan {
            key,
            cursor,
            count,
            pattern,
        } => respond(
            ks.scan_set(&key, cursor, count, pattern.as_deref()),
            |(next, members)| ShardResponse::CollectionScan {
                cursor: next,
                items: members.into_iter().map(Bytes::from).collect(),
            },
        ),

        // HyperLogLog operations
        ShardRequest::PfAdd { key, elements } => respond(ks.pfadd(&key, &elements), |modified| {
            if modified {
                record_aof(aof, || AofRecord::PfAdd { key, elements });
            }
            ShardResponse::Bool(modified)
        }),
        ShardRequest::PfCount { key } => respond(ks.pfcount(&key), |n| {
            ShardResponse::Integer(n.min(i64::MAX as u64) as i64)
        }),
        ShardRequest::PfCountMulti { keys } => respond(ks.pfcount_multi(&keys), |n| {
            ShardResponse::Integer(n.min(i64::MAX as u64) as i64)
        }),
        ShardRequest::PfMergeRead { keys } => respond(ks.pfmerge_read(&keys), |opt| {
            ShardResponse::Value(opt.map(|hll| Value::HyperLogLog(Box::new(hll))))
        }),
        ShardRequest::PfMerge { dest, sources } => {
            let res = ks.pfmerge(&dest, &sources);
            dispatch_pfmerge_result(ks, dest, res, aof)
        }
        ShardRequest::PfMergeRegisters { key, registers } => {
            let res = ks.pfmerge_registers(&key, &registers);
            dispatch_pfmerge_result(ks, key, res, aof)
        }
        ShardRequest::PfSetRegisters { key, registers } => {
            respond(ks.pfset_registers(&key, &registers), |()| {
                record_aof(aof, || AofRecord::PfSetRegisters { key, registers });
                ShardResponse::Ok
            })
        }

        // Vector operations
        #[cfg(feature = "vector")]
        ShardRequest::VAdd(req) => dispatch_vadd(ks, *req, aof),
        #[cfg(feature = "vector")]
        ShardRequest::VAddBatch(req) => dispatch_vadd_batch(ks, *req, aof),
        #[cfg(feature = "vector")]
        ShardRequest::VSim {
            key,
            query,
            count,
            ef_search,
        } => respond(ks.vsim(&key, &query, count, ef_search), |results| {
            ShardResponse::VSimResult(
                results
                    .into_iter()
                    .map(|r| (r.element, r.distance))
                    .collect(),
            )
        }),
        #[cfg(feature = "vector")]
        ShardRequest::VRem { key, element } => respond(ks.vrem(&key, &element), |removed| {
            respond_bool(removed, aof, || AofRecord::VRem { key, element })
        }),
        #[cfg(feature = "vector")]
        ShardRequest::VGet { key, element } => {
            respond(ks.vget(&key, &element), ShardResponse::VectorData)
        }
        #[cfg(feature = "vector")]
        ShardRequest::VCard { key } => {
            respond(ks.vcard(&key), |n| ShardResponse::Integer(n as i64))
        }
        #[cfg(feature = "vector")]
        ShardRequest::VDim { key } => respond(ks.vdim(&key), |d| ShardResponse::Integer(d as i64)),
        #[cfg(feature = "vector")]
        ShardRequest::VInfo { key } => dispatch_vinfo(ks, &key),

        // Protobuf operations
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoSet(req) => dispatch_proto_set(ks, *req, aof),
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoGet { key } => respond(ks.proto_get(&key), |v| {
            ShardResponse::ProtoValue(v.map(Box::new))
        }),
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoType { key } => {
            respond(ks.proto_type(&key), ShardResponse::OptionalString)
        }
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoRegisterAof { name, descriptor } => {
            dispatch_proto_register(name, descriptor, schema_registry, aof)
        }
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoSetField {
            key,
            field_path,
            value,
        } => dispatch_proto_field_op(ks, schema_registry, key, aof, |reg, type_name, data| {
            reg.set_field(type_name, data, &field_path, &value)
        }),
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoDelField { key, field_path } => {
            dispatch_proto_field_op(ks, schema_registry, key, aof, |reg, type_name, data| {
                reg.clear_field(type_name, data, &field_path)
            })
        }
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoScan {
            cursor,
            count,
            pattern,
            type_name,
        } => {
            let (cursor, keys) =
                ks.scan_proto_keys(cursor, count, pattern.as_deref(), type_name.as_deref());
            ShardResponse::Scan { cursor, keys }
        }
        #[cfg(feature = "protobuf")]
        ShardRequest::ProtoFind(req) => dispatch_proto_find(ks, *req, schema_registry),

        // Admin and blocking requests are handled in ShardState::process_single before dispatch.
        ShardRequest::Snapshot
        | ShardRequest::StartBackgroundSnapshot { .. }
        | ShardRequest::StartBackgroundAofRewrite { .. }
        | ShardRequest::SerializeSnapshot
        | ShardRequest::StreamSnapshot
        | ShardRequest::SetExpiryHold { .. }
        | ShardRequest::RewriteAof
        | ShardRequest::UpdateMemoryConfig { .. }
        | ShardRequest::DropBlockedWaiters
        | ShardRequest::BLPop { .. }
        | ShardRequest::BRPop { .. }
        | ShardRequest::BZPopMin { .. }
        | ShardRequest::BZPopMax { .. } => {
            unreachable!("admin and blocking requests are handled before dispatch")
        }
    }
}

#[inline]
fn dispatch_set(
    ks: &mut Keyspace,
    key: String,
    value: Bytes,
    expire: Option<Duration>,
    condition: SetCondition,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    let aof_copy = aof.as_ref().map(|_| (key.clone(), value.clone()));
    match ks.set(key, value, expire, condition) {
        SetResult::Ok => {
            if let (Some(records), Some((k, v))) = (aof, aof_copy) {
                records.push(aof::set_record(k, v, expire));
            }
            ShardResponse::Ok
        }
        SetResult::Blocked => ShardResponse::Value(None),
        SetResult::OutOfMemory => ShardResponse::OutOfMemory,
    }
}

fn dispatch_incr_by_float(
    ks: &mut Keyspace,
    key: String,
    delta: f64,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    respond(
        ks.incr_by_float_with_expiry(&key, delta),
        |(val, expires_unix_ms)| {
            if let Some(records) = aof {
                // Logged as SET to avoid float drift on replay; re-attach the
                // expiry deadline captured atomically inside incr_by_float so
                // a key expiring right after the write never loses its TTL.
                let expire_key = expires_unix_ms.map(|_| key.clone());
                records.push(AofRecord::Set {
                    key,
                    value: Bytes::from(val.clone()),
                    expire_ms: -1,
                });
                if let (Some(k), Some(timestamp_ms)) = (expire_key, expires_unix_ms) {
                    records.push(AofRecord::Pexpireat {
                        key: k,
                        timestamp_ms,
                    });
                }
            }
            ShardResponse::BulkString(val)
        },
    )
}

fn dispatch_getex(
    ks: &mut Keyspace,
    key: String,
    expire: ExpiryUpdate,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    respond(ks.getex(&key, expire), |val| {
        if val.is_some() {
            match expire {
                ExpiryUpdate::Keep => {}
                ExpiryUpdate::Persist => record_aof(aof, || AofRecord::Persist { key }),
                ExpiryUpdate::Set(Duration::ZERO) => record_aof(aof, || AofRecord::Del { key }),
                ExpiryUpdate::Set(ttl) => record_aof(aof, || aof::expire_at(key, ttl)),
            }
        }
        ShardResponse::Value(val.map(Value::String))
    })
}

fn dispatch_dump(ks: &mut Keyspace, key: &str) -> ShardResponse {
    let Some((value, ttl_ms)) = ks.dump(key) else {
        return ShardResponse::Value(None);
    };
    let snap = persistence::value_to_snap(value);
    let data = snapshot::serialize_snap_value(&snap);
    let version = ks.key_version(key);
    match data {
        Ok(data) => ShardResponse::KeyDump {
            data,
            ttl_ms,
            version,
        },
        Err(e) => ShardResponse::Err(format!("ERR snapshot serialization failed: {e}")),
    }
}

/// Estimates the in-memory footprint of a [`SnapValue`] BEFORE constructing
/// heavy structures (such as C++ HNSW vector indexes or large collections).
fn estimate_snap_value_size(snap: &SnapValue) -> usize {
    match snap {
        SnapValue::String(data) => data.len(),
        SnapValue::List(deque) => {
            let elems = deque.iter().fold(0usize, |acc, v| {
                acc.saturating_add(memory::VECDEQUE_ELEMENT_OVERHEAD)
                    .saturating_add(v.len())
            });
            memory::VECDEQUE_BASE_OVERHEAD.saturating_add(elems)
        }
        SnapValue::SortedSet(members) => {
            let elems = members.iter().fold(0usize, |acc, (_, m)| {
                acc.saturating_add(SortedSet::estimated_member_cost(m))
            });
            SortedSet::BASE_OVERHEAD.saturating_add(elems)
        }
        SnapValue::Hash(map) => {
            let elems = map.iter().fold(0usize, |acc, (k, v)| {
                acc.saturating_add(memory::HASHMAP_ENTRY_OVERHEAD)
                    .saturating_add(k.len())
                    .saturating_add(v.len())
            });
            memory::HASHMAP_BASE_OVERHEAD.saturating_add(elems)
        }
        SnapValue::Set(set) => {
            let elems = set.iter().fold(0usize, |acc, m| {
                acc.saturating_add(memory::HASHSET_MEMBER_OVERHEAD)
                    .saturating_add(m.len())
            });
            memory::HASHSET_BASE_OVERHEAD.saturating_add(elems)
        }
        #[cfg(feature = "vector")]
        SnapValue::Vector {
            metric,
            quantization,
            connectivity,
            expansion_add,
            dim,
            elements,
        } => {
            use crate::types::vector::{VectorIndexConfig, VectorSet};
            let config =
                VectorIndexConfig::from_raw(*metric, *quantization, *connectivity, *expansion_add);
            let dim_usize = *dim as usize;
            let per_elem = config.per_element_bytes(dim_usize);
            let names_bytes = elements
                .iter()
                .fold(0usize, |acc, (name, _)| acc.saturating_add(name.len()));
            VectorSet::BASE_OVERHEAD
                .saturating_add(elements.len().saturating_mul(per_elem))
                .saturating_add(dim_usize.saturating_mul(4))
                .saturating_add(names_bytes)
        }
        #[cfg(feature = "protobuf")]
        SnapValue::Proto { type_name, data } => type_name
            .len()
            .saturating_add(data.len())
            .saturating_add(48),
        SnapValue::HyperLogLog(data) => {
            crate::types::hyperloglog::HyperLogLog::estimated_memory_from_dense_bytes(data)
        }
    }
}

/// Validates structural invariants of a deserialized [`SnapValue`] cheaply
/// before reserving memory or triggering LRU eviction.
fn validate_snap_for_restore(
    snap: &SnapValue,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> Result<(), String> {
    match snap {
        SnapValue::SortedSet(members) if members.iter().any(|(score, _)| score.is_nan()) => {
            return Err("ERR DUMP payload corrupted: sorted set score is NaN".into());
        }
        #[cfg(feature = "vector")]
        SnapValue::Vector { dim, elements, .. } => {
            if *dim == 0 {
                return Err("ERR DUMP payload corrupted: vector dimension must be non-zero".into());
            }
            if elements.is_empty() {
                return Err("ERR DUMP payload corrupted: vector set cannot be empty".into());
            }
            let expected = *dim as usize;
            for (name, vec) in elements {
                if vec.len() != expected || vec.iter().any(|v| !v.is_finite()) {
                    return Err(format!(
                        "ERR DUMP payload corrupted: invalid vector '{name}'"
                    ));
                }
            }
        }
        #[cfg(feature = "protobuf")]
        SnapValue::Proto { data, .. } => {
            if schema_registry.is_none() {
                return Err("ERR protobuf support is not enabled".into());
            }
            if data.len() > crate::schema::MAX_PROTO_VALUE_BYTES {
                return Err(format!(
                    "ERR proto value too large: {} bytes (max {})",
                    data.len(),
                    crate::schema::MAX_PROTO_VALUE_BYTES
                ));
            }
        }
        SnapValue::HyperLogLog(data) if data.len() != crate::types::hyperloglog::HLL_DENSE_SIZE => {
            return Err(format!(
                "ERR DUMP payload corrupted: invalid hyperloglog register length {}",
                data.len()
            ));
        }
        _ => {}
    }
    Ok(())
}

fn dispatch_restore(
    ks: &mut Keyspace,
    key: String,
    ttl_ms: u64,
    data: Bytes,
    replace: bool,
    aof: Option<&mut aof::AofBatch>,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> ShardResponse {
    let snap = match snapshot::deserialize_snap_value(&data) {
        Ok(s) => s,
        Err(e) => return ShardResponse::Err(format!("ERR DUMP payload corrupted: {e}")),
    };
    if !replace && ks.exists(&key) {
        return ShardResponse::Err("ERR Target key name already exists".into());
    }
    if let Err(msg) = validate_snap_for_restore(
        &snap,
        #[cfg(feature = "protobuf")]
        schema_registry,
    ) {
        return ShardResponse::Err(msg);
    }
    let estimated = estimate_snap_value_size(&snap);
    if !ks.reserve_restore_memory(&key, estimated, ttl_ms > 0) {
        return ShardResponse::OutOfMemory;
    }
    let value = match persistence::snap_to_value(snap) {
        Ok(v) => v,
        Err(e) => return ShardResponse::Err(format!("ERR DUMP payload corrupted: {e}")),
    };
    let ttl = (ttl_ms > 0).then(|| Duration::from_millis(ttl_ms));
    let aof_key = aof.as_ref().map(|_| key.clone());
    if !ks.restore_within_limit(key, value, ttl) {
        return ShardResponse::OutOfMemory;
    }
    if let (Some(records), Some(key)) = (aof, aof_key) {
        let expire_key = (ttl_ms > 0).then(|| key.clone());
        records.push(AofRecord::Restore {
            key,
            ttl_ms: 0,
            data,
        });
        if let Some(k) = expire_key {
            records.push(aof::expire_at(k, Duration::from_millis(ttl_ms)));
        }
    }
    ShardResponse::Ok
}

fn dispatch_replicate_restore(
    ks: &mut Keyspace,
    key: String,
    ttl: Option<Duration>,
    data: Bytes,
    aof: Option<&mut aof::AofBatch>,
    #[cfg(feature = "protobuf")] schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> ShardResponse {
    let snap = match snapshot::deserialize_snap_value(&data) {
        Ok(s) => s,
        Err(e) => return ShardResponse::Err(format!("ERR DUMP payload corrupted: {e}")),
    };
    if let Err(msg) = validate_snap_for_restore(
        &snap,
        #[cfg(feature = "protobuf")]
        schema_registry,
    ) {
        return ShardResponse::Err(msg);
    }
    let value = match persistence::snap_to_value(snap) {
        Ok(v) => v,
        Err(e) => return ShardResponse::Err(format!("ERR DUMP payload corrupted: {e}")),
    };
    let aof_key = aof.as_ref().map(|_| key.clone());
    // Replication restores bypass max_memory and LRU eviction so replicas with
    // the same memory limit as their primary never OOM-loop or evict sibling
    // keys while syncing.
    ks.restore(key, value, ttl);
    if let (Some(records), Some(key)) = (aof, aof_key) {
        let expire_key = ttl.map(|_| key.clone());
        records.push(AofRecord::Restore {
            key,
            ttl_ms: 0,
            data,
        });
        if let (Some(k), Some(ttl)) = (expire_key, ttl) {
            if ttl.is_zero() {
                records.push(AofRecord::Pexpireat {
                    key: k,
                    timestamp_ms: 1,
                });
            } else {
                records.push(aof::expire_at(k, ttl));
            }
        }
    }
    ShardResponse::Ok
}

fn dispatch_list_pop_count(
    ks: &mut Keyspace,
    key: String,
    side: ListSide,
    count: usize,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    let res = match side {
        ListSide::Left => ks.lpop_count(&key, count),
        ListSide::Right => ks.rpop_count(&key, count),
    };
    respond(res, |items| match items {
        Some(items) => {
            if !items.is_empty() {
                if let Some(records) = aof {
                    push_n_pops(records, key, side, items.len());
                }
            }
            ShardResponse::Array(items)
        }
        None => ShardResponse::Value(None),
    })
}

fn push_n_pops(records: &mut aof::AofBatch, key: String, side: ListSide, count: usize) {
    if count == 0 {
        return;
    }
    records.reserve(count);
    let make = |k| match side {
        ListSide::Left => AofRecord::LPop { key: k },
        ListSide::Right => AofRecord::RPop { key: k },
    };
    for _ in 1..count {
        records.push(make(key.clone()));
    }
    records.push(make(key));
}

fn dispatch_linsert(
    ks: &mut Keyspace,
    req: LInsertRequest,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    let LInsertRequest {
        key,
        position,
        pivot,
        value,
    } = req;
    let aof_val = aof.as_ref().map(|_| value.clone());
    respond(ks.linsert(&key, position, &pivot, value), |n| {
        if n > 0 {
            record_aof(aof, || AofRecord::LInsert {
                key,
                before: position == InsertPosition::Before,
                pivot,
                value: aof_val.unwrap_or_default(),
            });
        }
        ShardResponse::Integer(n)
    })
}

fn dispatch_lmove(
    ks: &mut Keyspace,
    source: String,
    destination: String,
    src_side: ListSide,
    dst_side: ListSide,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    respond(ks.lmove(&source, &destination, src_side, dst_side), |val| {
        if let Some(ref moved) = val {
            if let Some(records) = aof {
                let self_move_expiry = if source == destination {
                    ks.entry_expiry_unix_ms(&source)
                } else {
                    None
                };
                let expire_key = self_move_expiry.map(|_| destination.clone());
                records.push(match src_side {
                    ListSide::Left => AofRecord::LPop { key: source },
                    ListSide::Right => AofRecord::RPop { key: source },
                });
                records.push(match dst_side {
                    ListSide::Left => AofRecord::LPush {
                        key: destination,
                        values: vec![moved.clone()],
                    },
                    ListSide::Right => AofRecord::RPush {
                        key: destination,
                        values: vec![moved.clone()],
                    },
                });
                if let (Some(key), Some(timestamp_ms)) = (expire_key, self_move_expiry) {
                    records.push(AofRecord::Pexpireat { key, timestamp_ms });
                }
            }
        }
        ShardResponse::Value(val.map(Value::String))
    })
}

fn dispatch_zpop(
    ks: &mut Keyspace,
    key: String,
    side: ScoreSide,
    count: usize,
    null_if_empty: bool,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    let res = match side {
        ScoreSide::Min => ks.zpopmin(&key, count),
        ScoreSide::Max => ks.zpopmax(&key, count),
    };
    respond(res, |items| {
        if items.is_empty() && null_if_empty {
            return ShardResponse::Value(None);
        }
        if !items.is_empty() {
            record_aof(aof, || AofRecord::ZRem {
                key,
                members: items.iter().map(|(m, _)| m.clone()).collect(),
            });
        }
        ShardResponse::ScoredArray(items)
    })
}

fn dispatch_store_result<T>(
    result: Result<(usize, T), WriteError>,
    dest: String,
    aof: Option<&mut aof::AofBatch>,
    make_add: impl FnOnce(String, T) -> AofRecord,
) -> ShardResponse {
    respond(result, |(count, members)| {
        if let Some(records) = aof {
            let add_key = (count > 0).then(|| dest.clone());
            records.push(AofRecord::Del { key: dest });
            if let Some(key) = add_key {
                records.push(make_add(key, members));
            }
        }
        ShardResponse::Len(count)
    })
}

fn dispatch_pfmerge_result<E: Into<ShardResponse>>(
    ks: &Keyspace,
    key: String,
    result: Result<bool, E>,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    respond(result, |modified| {
        if modified {
            if let Some(records) = aof {
                if let Some(registers) = ks.hll_dense_bytes(&key) {
                    records.push(AofRecord::PfSetRegisters { key, registers });
                }
            }
        }
        ShardResponse::Ok
    })
}

#[cfg(feature = "vector")]
fn dispatch_vadd(
    ks: &mut Keyspace,
    req: VAddRequest,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    use crate::types::vector::VectorIndexConfig;

    let VAddRequest {
        key,
        element,
        vector,
        metric,
        quantization,
        connectivity,
        expansion_add,
    } = req;
    let config = VectorIndexConfig::from_raw(metric, quantization, connectivity, expansion_add);
    let aof_elem = aof.as_ref().map(|_| element.clone());
    match ks.vadd(&key, element, vector, config) {
        Ok(result) => {
            record_aof(aof, || AofRecord::VAdd {
                key,
                element: result.element,
                vector: result.vector,
                metric,
                quantization,
                connectivity,
                expansion_add,
            });
            ShardResponse::Bool(result.added)
        }
        Err(VectorWriteError::IndexErrorRemoved(msg)) => {
            if let (Some(records), Some(element)) = (aof, aof_elem) {
                records.push(AofRecord::VRem { key, element });
            }
            ShardResponse::Err(format!("ERR vector index: {msg}"))
        }
        Err(err) => err.into(),
    }
}

#[cfg(feature = "vector")]
fn dispatch_vadd_batch(
    ks: &mut Keyspace,
    req: VAddBatchRequest,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    use crate::types::vector::VectorIndexConfig;

    let VAddBatchRequest {
        key,
        entries,
        metric,
        quantization,
        connectivity,
        expansion_add,
    } = req;
    let config = VectorIndexConfig::from_raw(metric, quantization, connectivity, expansion_add);
    respond(ks.vadd_batch(&key, entries, config), |result| {
        if let Some(records) = aof {
            records.reserve(result.applied.len() + result.removed.len());
            for (element, vector) in result.applied {
                records.push(AofRecord::VAdd {
                    key: key.clone(),
                    element,
                    vector,
                    metric,
                    quantization,
                    connectivity,
                    expansion_add,
                });
            }
            for element in result.removed {
                records.push(AofRecord::VRem {
                    key: key.clone(),
                    element,
                });
            }
        }
        match result.error {
            Some(err) => ShardResponse::Err(format!("ERR vector index: {err}")),
            None => ShardResponse::Len(result.added_count),
        }
    })
}

#[cfg(feature = "vector")]
fn dispatch_vinfo(ks: &mut Keyspace, key: &str) -> ShardResponse {
    respond(ks.vinfo(key), |info| {
        ShardResponse::VectorInfo(info.map(|info| {
            vec![
                ("dim".to_owned(), info.dim.to_string()),
                ("count".to_owned(), info.count.to_string()),
                ("metric".to_owned(), info.metric.to_string()),
                ("quantization".to_owned(), info.quantization.to_string()),
                ("connectivity".to_owned(), info.connectivity.to_string()),
                ("expansion_add".to_owned(), info.expansion_add.to_string()),
            ]
        }))
    })
}

#[cfg(feature = "protobuf")]
fn push_proto_set(
    records: &mut aof::AofBatch,
    key: String,
    type_name: String,
    data: Bytes,
    expire: Option<Duration>,
) {
    let expire_key = expire.map(|_| key.clone());
    records.push(AofRecord::ProtoSet {
        key,
        type_name,
        data,
        expire_ms: -1,
    });
    if let (Some(k), Some(ttl)) = (expire_key, expire) {
        records.push(aof::expire_at(k, ttl));
    }
}

#[cfg(feature = "protobuf")]
fn dispatch_proto_set(
    ks: &mut Keyspace,
    req: ProtoSetRequest,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    let ProtoSetRequest {
        key,
        type_name,
        data,
        expire,
        condition,
    } = req;
    let aof_copy = aof
        .as_ref()
        .map(|_| (key.clone(), type_name.clone(), data.clone()));
    match ks.proto_set(key, type_name, data, expire, condition) {
        SetResult::Ok => {
            if let (Some(records), Some((k, t, d))) = (aof, aof_copy) {
                push_proto_set(records, k, t, d, expire);
            }
            ShardResponse::Ok
        }
        SetResult::Blocked => ShardResponse::Value(None),
        SetResult::OutOfMemory => ShardResponse::OutOfMemory,
    }
}

#[cfg(feature = "protobuf")]
fn dispatch_proto_register(
    name: String,
    descriptor: Bytes,
    schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
    aof: Option<&mut aof::AofBatch>,
) -> ShardResponse {
    if let Some(registry) = schema_registry {
        let mut reg = match registry.write() {
            Ok(r) => r,
            Err(_) => return ShardResponse::Err("ERR schema registry lock poisoned".into()),
        };
        record_aof(aof, || AofRecord::ProtoRegister {
            name: name.clone(),
            descriptor: descriptor.clone(),
        });
        reg.restore(name, descriptor);
    } else {
        record_aof(aof, || AofRecord::ProtoRegister { name, descriptor });
    }
    ShardResponse::Ok
}

/// Shared logic for atomic proto field operations (`PROTO.SETFIELD` / `PROTO.DELFIELD`).
#[cfg(feature = "protobuf")]
fn dispatch_proto_field_op<F>(
    ks: &mut Keyspace,
    schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
    key: String,
    aof: Option<&mut aof::AofBatch>,
    mutate: F,
) -> ShardResponse
where
    F: FnOnce(
        &crate::schema::SchemaRegistry,
        &str,
        &[u8],
    ) -> Result<Bytes, crate::schema::SchemaError>,
{
    let Some(registry) = schema_registry else {
        return ShardResponse::Err("ERR protobuf support is not enabled".into());
    };

    let (type_name, data, remaining_ttl) = match ks.proto_get(&key) {
        Ok(Some(tuple)) => tuple,
        Ok(None) => return ShardResponse::Value(None),
        Err(WrongType) => return ShardResponse::WrongType,
    };

    let reg = match registry.read() {
        Ok(r) => r,
        Err(_) => return ShardResponse::Err("ERR schema registry lock poisoned".into()),
    };

    let new_data = match mutate(&reg, &type_name, &data) {
        Ok(d) => d,
        Err(e) => return ShardResponse::Err(format!("ERR {e}")),
    };
    drop(reg);

    let aof_copy = aof
        .as_ref()
        .map(|_| (key.clone(), type_name.clone(), new_data.clone()));

    if ks.proto_set(
        key,
        type_name,
        new_data,
        remaining_ttl,
        SetCondition::Always,
    ) == SetResult::OutOfMemory
    {
        return ShardResponse::OutOfMemory;
    }

    if let (Some(records), Some((k, t, d))) = (aof, aof_copy) {
        push_proto_set(records, k, t, d, remaining_ttl);
    }

    ShardResponse::Ok
}

#[cfg(feature = "protobuf")]
fn dispatch_proto_find(
    ks: &Keyspace,
    req: ProtoFindRequest,
    schema_registry: Option<&crate::schema::SharedSchemaRegistry>,
) -> ShardResponse {
    let Some(registry) = schema_registry else {
        return ShardResponse::Err("ERR protobuf support is not enabled".into());
    };
    let reg = match registry.read() {
        Ok(r) => r,
        Err(_) => return ShardResponse::Err("ERR schema registry lock poisoned".into()),
    };
    let (cursor, keys) = ks.scan_proto_find(
        crate::keyspace::ProtoFindOpts {
            cursor: req.cursor,
            count: req.count,
            pattern: req.pattern.as_deref(),
            type_name: req.type_name.as_deref(),
            field_path: &req.field_path,
            field_value: &req.field_value,
        },
        &reg,
    );
    ShardResponse::Scan { cursor, keys }
}

#[cfg(test)]
mod tests {
    use ember_persistence::snapshot::SnapValue;

    use super::*;
    use crate::keyspace::{EvictionPolicy, ShardConfig, TtlResult};
    use crate::types::sorted_set::ZAddFlags;

    fn test_dispatch(ks: &mut Keyspace, req: ShardRequest) -> ShardResponse {
        dispatch(
            ks,
            req,
            None,
            #[cfg(feature = "protobuf")]
            None,
        )
    }

    fn test_dispatch_logged(
        ks: &mut Keyspace,
        req: ShardRequest,
    ) -> (ShardResponse, aof::AofBatch) {
        let mut records = aof::AofBatch::new();
        let resp = dispatch(
            ks,
            req,
            Some(&mut records),
            #[cfg(feature = "protobuf")]
            None,
        );
        (resp, records)
    }

    fn set_req(key: &str, value: &str) -> ShardRequest {
        ShardRequest::Set {
            key: key.into(),
            value: Bytes::from(value.to_owned()),
            expire: None,
            condition: SetCondition::Always,
        }
    }

    #[test]
    fn dispatch_rejects_arguments_that_would_allocate_without_bound() {
        let mut ks = Keyspace::new();
        let requests = [
            ShardRequest::SetRange {
                key: "s".into(),
                offset: usize::MAX,
                value: Bytes::from("x"),
            },
            ShardRequest::SetBit {
                key: "b".into(),
                offset: u64::MAX,
                value: 1,
            },
            ShardRequest::SRandMember {
                key: "set".into(),
                count: i64::MIN,
            },
            ShardRequest::ZRandMember {
                key: "z".into(),
                count: Some(i64::MIN),
                with_scores: false,
            },
            ShardRequest::HRandField {
                key: "h".into(),
                count: Some(i64::MIN),
                with_values: false,
            },
        ];
        for req in requests {
            assert!(matches!(
                test_dispatch(&mut ks, req),
                ShardResponse::Err(msg) if msg.starts_with("ERR ")
            ));
        }
        assert_eq!(ks.len(), 0);
    }

    #[test]
    fn dispatch_set_and_get() {
        let mut ks = Keyspace::new();
        assert!(matches!(
            test_dispatch(&mut ks, set_req("k", "v")),
            ShardResponse::Ok
        ));
        match test_dispatch(&mut ks, ShardRequest::Get { key: "k".into() }) {
            ShardResponse::Value(Some(Value::String(data))) => assert_eq!(data, Bytes::from("v")),
            other => panic!("expected Value(Some(String)), got {other:?}"),
        }
    }

    #[test]
    fn dispatch_get_missing() {
        let mut ks = Keyspace::new();
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Get { key: "nope".into() }),
            ShardResponse::Value(None)
        ));
    }

    #[test]
    fn dispatch_del_and_exists() {
        let mut ks = Keyspace::new();
        ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);

        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Exists { key: "key".into() }),
            ShardResponse::Bool(true)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Del { key: "key".into() }),
            ShardResponse::Bool(true)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Del { key: "key".into() }),
            ShardResponse::Bool(false)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Exists { key: "key".into() }),
            ShardResponse::Bool(false)
        ));
    }

    #[test]
    fn dispatch_expire_persist_and_ttl() {
        let mut ks = Keyspace::new();
        ks.set("key".into(), Bytes::from("val"), None, SetCondition::Always);

        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::Expire {
                    key: "key".into(),
                    seconds: 60,
                },
            ),
            ShardResponse::Bool(true)
        ));
        match test_dispatch(&mut ks, ShardRequest::Ttl { key: "key".into() }) {
            ShardResponse::Ttl(TtlResult::Seconds(s)) => assert!((58..=60).contains(&s)),
            other => panic!("expected Ttl(Seconds), got {other:?}"),
        }
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Persist { key: "key".into() }),
            ShardResponse::Bool(true)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Ttl { key: "key".into() }),
            ShardResponse::Ttl(TtlResult::NoExpiry)
        ));
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::Pexpire {
                    key: "key".into(),
                    milliseconds: 5000,
                },
            ),
            ShardResponse::Bool(true)
        ));
        match test_dispatch(&mut ks, ShardRequest::Pttl { key: "key".into() }) {
            ShardResponse::Ttl(TtlResult::Milliseconds(ms)) => assert!(ms > 4000 && ms <= 5000),
            other => panic!("expected Ttl(Milliseconds), got {other:?}"),
        }
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Ttl { key: "gone".into() }),
            ShardResponse::Ttl(TtlResult::NotFound)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Pttl { key: "gone".into() }),
            ShardResponse::Ttl(TtlResult::NotFound)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Persist { key: "gone".into() }),
            ShardResponse::Bool(false)
        ));
    }

    #[test]
    fn dispatch_counters_and_strings() {
        let mut ks = Keyspace::new();
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Incr { key: "c".into() }),
            ShardResponse::Integer(1)
        ));
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::IncrBy {
                    key: "c".into(),
                    delta: 9,
                },
            ),
            ShardResponse::Integer(10)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Decr { key: "c".into() }),
            ShardResponse::Integer(9)
        ));
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::DecrBy {
                    key: "c".into(),
                    delta: 3,
                },
            ),
            ShardResponse::Integer(6)
        ));

        ks.set("s".into(), Bytes::from("hello"), None, SetCondition::Always);
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Incr { key: "s".into() }),
            ShardResponse::Err(msg) if msg.starts_with("ERR ")
        ));
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::Append {
                    key: "s".into(),
                    value: Bytes::from(" world"),
                },
            ),
            ShardResponse::Len(11)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Strlen { key: "s".into() }),
            ShardResponse::Len(11)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::Strlen { key: "nope".into() }),
            ShardResponse::Len(0)
        ));

        match test_dispatch(
            &mut ks,
            ShardRequest::IncrByFloat {
                key: "f".into(),
                delta: 2.72,
            },
        ) {
            ShardResponse::BulkString(val) => {
                assert!((val.parse::<f64>().unwrap() - 2.72).abs() < 0.001);
            }
            other => panic!("expected BulkString, got {other:?}"),
        }
    }

    #[test]
    fn dispatch_set_conditions() {
        let mut ks = Keyspace::new();
        let req = |condition, val: &str| ShardRequest::Set {
            key: "k".into(),
            value: Bytes::from(val.to_owned()),
            expire: None,
            condition,
        };

        assert!(matches!(
            test_dispatch(&mut ks, req(SetCondition::Xx, "v")),
            ShardResponse::Value(None)
        ));
        assert!(!ks.exists("k"));

        assert!(matches!(
            test_dispatch(&mut ks, req(SetCondition::Nx, "v1")),
            ShardResponse::Ok
        ));
        assert!(matches!(
            test_dispatch(&mut ks, req(SetCondition::Nx, "v2")),
            ShardResponse::Value(None)
        ));
        assert_eq!(ks.get("k").unwrap(), Some(Value::String(Bytes::from("v1"))));

        assert!(matches!(
            test_dispatch(&mut ks, req(SetCondition::Xx, "v3")),
            ShardResponse::Ok
        ));
        assert_eq!(ks.get("k").unwrap(), Some(Value::String(Bytes::from("v3"))));
    }

    #[test]
    fn dispatch_flushdb_scan_keys_and_rename() {
        let mut ks = Keyspace::new();
        for (k, v) in [("user:1", "a"), ("user:2", "b"), ("item:1", "c")] {
            ks.set(k.into(), Bytes::from(v), None, SetCondition::Always);
        }

        match test_dispatch(
            &mut ks,
            ShardRequest::Scan {
                cursor: 0,
                count: 10,
                pattern: Some("user:*".into()),
            },
        ) {
            ShardResponse::Scan { cursor, keys } => {
                assert_eq!(cursor, 0);
                assert_eq!(keys.len(), 2);
            }
            other => panic!("expected Scan, got {other:?}"),
        }

        match test_dispatch(
            &mut ks,
            ShardRequest::Keys {
                pattern: "user:*".into(),
            },
        ) {
            ShardResponse::StringArray(mut keys) => {
                keys.sort();
                assert_eq!(keys, vec!["user:1", "user:2"]);
            }
            other => panic!("expected StringArray, got {other:?}"),
        }

        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::Rename {
                    key: "item:1".into(),
                    newkey: "item:2".into(),
                },
            ),
            ShardResponse::Ok
        ));
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::Rename {
                    key: "missing".into(),
                    newkey: "x".into(),
                },
            ),
            ShardResponse::Err(msg) if msg.starts_with("ERR ")
        ));

        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::FlushDb),
            ShardResponse::Ok
        ));
        assert_eq!(ks.len(), 0);
    }

    #[test]
    fn del_if_version_checks_without_leaking_untracked_keys() {
        let mut ks = Keyspace::new();
        ks.set("k".into(), Bytes::from("v1"), None, SetCondition::Always);

        // Untracked key must NOT be deleted and must NOT start being tracked.
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::DelIfVersion {
                    key: "k".into(),
                    version: 0,
                },
            ),
            ShardResponse::Bool(false)
        ));
        assert!(ks.exists("k"));
        assert_eq!(ks.peek_version("k"), None);

        let ShardResponse::KeyDump { version, .. } =
            test_dispatch(&mut ks, ShardRequest::DumpKey { key: "k".into() })
        else {
            panic!("expected KeyDump");
        };
        ks.set("k".into(), Bytes::from("v2"), None, SetCondition::Always);
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::DelIfVersion {
                    key: "k".into(),
                    version,
                },
            ),
            ShardResponse::Bool(false)
        ));
        assert!(ks.exists("k"));

        let ShardResponse::KeyDump { version, .. } =
            test_dispatch(&mut ks, ShardRequest::DumpKey { key: "k".into() })
        else {
            panic!("expected KeyDump");
        };
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::DelIfVersion {
                    key: "k".into(),
                    version,
                },
            ),
            ShardResponse::Bool(true)
        ));
        assert!(!ks.exists("k"));
        assert_eq!(ks.peek_version("k"), None);
    }

    #[test]
    fn dump_and_restore_roundtrip() {
        let mut ks = Keyspace::new();
        ks.set(
            "greeting".into(),
            Bytes::from("hello"),
            Some(Duration::from_secs(60)),
            SetCondition::Always,
        );

        let ShardResponse::KeyDump { data, ttl_ms, .. } = test_dispatch(
            &mut ks,
            ShardRequest::DumpKey {
                key: "greeting".into(),
            },
        ) else {
            panic!("expected KeyDump");
        };
        assert!(!data.is_empty());
        assert!(ttl_ms > 0);
        assert!(matches!(
            snapshot::deserialize_snap_value(&data).unwrap(),
            SnapValue::String(ref b) if b == &Bytes::from("hello")
        ));
        assert!(matches!(
            test_dispatch(&mut ks, ShardRequest::DumpKey { key: "nope".into() }),
            ShardResponse::Value(None)
        ));

        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::RestoreKey {
                    key: "greeting".into(),
                    ttl_ms: 0,
                    data: Bytes::from(data.clone()),
                    replace: false,
                },
            ),
            ShardResponse::Err(_)
        ));
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::RestoreKey {
                    key: "restored".into(),
                    ttl_ms: 30_000,
                    data: Bytes::from(data),
                    replace: false,
                },
            ),
            ShardResponse::Ok
        ));
        assert_eq!(
            ks.get("restored").unwrap(),
            Some(Value::String(Bytes::from("hello")))
        );
        match ks.pttl("restored") {
            TtlResult::Milliseconds(ms) => assert!(ms > 29_000 && ms <= 30_000),
            other => panic!("expected Milliseconds, got {other:?}"),
        }

        ks.hset(
            "myhash",
            &[
                ("f1".into(), Bytes::from("v1")),
                ("f2".into(), Bytes::from("v2")),
            ],
        )
        .unwrap();
        let ShardResponse::KeyDump { data, .. } = test_dispatch(
            &mut ks,
            ShardRequest::DumpKey {
                key: "myhash".into(),
            },
        ) else {
            panic!("expected KeyDump");
        };
        assert!(matches!(
            test_dispatch(
                &mut ks,
                ShardRequest::RestoreKey {
                    key: "myhash2".into(),
                    ttl_ms: 0,
                    data: Bytes::from(data),
                    replace: false,
                },
            ),
            ShardResponse::Ok
        ));
        assert_eq!(ks.hget("myhash2", "f1").unwrap(), Some(Bytes::from("v1")));
        assert_eq!(ks.hget("myhash2", "f2").unwrap(), Some(Bytes::from("v2")));
    }

    #[test]
    fn aof_logging_emits_expected_records_and_skips_noops() {
        let mut ks = Keyspace::new();

        // SET with TTL -> SetExpireAt with absolute deadline.
        let before = ember_persistence::aof::unix_now_ms();
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::Set {
                key: "k".into(),
                value: Bytes::from("1.5"),
                expire: Some(Duration::from_secs(60)),
                condition: SetCondition::Always,
            },
        );
        assert!(matches!(resp, ShardResponse::Ok));
        let after = ember_persistence::aof::unix_now_ms();
        match &records[..] {
            [AofRecord::SetExpireAt {
                key, timestamp_ms, ..
            }] => {
                assert_eq!(key, "k");
                assert!((before + 60_000..=after + 60_000).contains(timestamp_ms));
            }
            other => panic!("expected [SetExpireAt], got {other:?}"),
        }

        // Blocked NX set emits no AOF records.
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::Set {
                key: "k".into(),
                value: Bytes::from("blocked"),
                expire: None,
                condition: SetCondition::Nx,
            },
        );
        assert!(matches!(resp, ShardResponse::Value(None)));
        assert!(records.is_empty());

        // INCRBYFLOAT on key with TTL emits Set + Pexpireat to preserve TTL.
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::IncrByFloat {
                key: "k".into(),
                delta: 1.0,
            },
        );
        assert!(matches!(resp, ShardResponse::BulkString(_)));
        assert!(matches!(
            &records[..],
            [AofRecord::Set { .. }, AofRecord::Pexpireat { .. }]
        ));

        // GETEX variants: Set(ttl) -> Pexpireat, Persist -> Persist, Set(0) -> Del.
        let (_, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::GetEx {
                key: "k".into(),
                expire: ExpiryUpdate::Set(Duration::from_secs(5)),
            },
        );
        assert!(matches!(&records[..], [AofRecord::Pexpireat { .. }]));

        let (_, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::GetEx {
                key: "k".into(),
                expire: ExpiryUpdate::Persist,
            },
        );
        assert!(matches!(&records[..], [AofRecord::Persist { .. }]));

        let (_, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::GetEx {
                key: "k".into(),
                expire: ExpiryUpdate::Set(Duration::ZERO),
            },
        );
        assert!(matches!(&records[..], [AofRecord::Del { .. }]));

        // DEL on missing key emits nothing.
        let (resp, records) = test_dispatch_logged(&mut ks, ShardRequest::Del { key: "k".into() });
        assert!(matches!(resp, ShardResponse::Bool(false)));
        assert!(records.is_empty());

        // HSET / HDEL / SADD / COPY no-op filtering.
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::HSet {
                key: "h".into(),
                fields: vec![("f1".into(), Bytes::from("v1"))],
            },
        );
        assert!(matches!(resp, ShardResponse::Len(1)));
        assert!(matches!(&records[..], [AofRecord::HSet { .. }]));

        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::HDel {
                key: "h".into(),
                fields: vec!["missing".into()],
            },
        );
        assert!(matches!(resp, ShardResponse::Len(0)));
        assert!(records.is_empty());

        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::HDel {
                key: "h".into(),
                fields: vec!["f1".into(), "missing".into()],
            },
        );
        assert!(matches!(resp, ShardResponse::Len(1)));
        assert!(matches!(&records[..], [AofRecord::HDel { fields, .. }] if fields == &["f1"]));

        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::SAdd {
                key: "s".into(),
                members: vec!["m1".into()],
            },
        );
        assert!(matches!(resp, ShardResponse::Len(1)));
        assert!(matches!(&records[..], [AofRecord::SAdd { .. }]));

        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::SAdd {
                key: "s".into(),
                members: vec!["m1".into()],
            },
        );
        assert!(matches!(resp, ShardResponse::Len(0)));
        assert!(records.is_empty());

        ks.set("dst".into(), Bytes::from("x"), None, SetCondition::Always);
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::Copy {
                source: "s".into(),
                destination: "dst".into(),
                replace: false,
            },
        );
        assert!(matches!(resp, ShardResponse::Bool(false)));
        assert!(records.is_empty());
    }

    #[cfg(feature = "vector")]
    #[test]
    fn aof_logging_for_vadd_and_vadd_batch() {
        let mut ks = Keyspace::new();
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::VAdd(Box::new(VAddRequest {
                key: "v".into(),
                element: "a".into(),
                vector: vec![1.0, 2.0],
                metric: 0,
                quantization: 0,
                connectivity: 16,
                expansion_add: 64,
            })),
        );
        assert!(matches!(resp, ShardResponse::Bool(true)));
        assert!(matches!(
            &records[..],
            [AofRecord::VAdd { element, .. }] if element == "a"
        ));

        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::VAddBatch(Box::new(VAddBatchRequest {
                key: "v".into(),
                entries: vec![("b".into(), vec![3.0, 4.0]), ("c".into(), vec![5.0, 6.0])],
                metric: 0,
                quantization: 0,
                connectivity: 16,
                expansion_add: 64,
            })),
        );
        assert!(matches!(resp, ShardResponse::Len(2)));
        assert_eq!(records.len(), 2);
    }

    #[cfg(feature = "protobuf")]
    #[test]
    fn proto_set_conditions_and_poisoned_register_error() {
        use std::sync::{Arc, RwLock};

        let mut ks = Keyspace::new();
        let make_proto_set = |condition, data: &'static [u8]| {
            ShardRequest::ProtoSet(Box::new(ProtoSetRequest {
                key: "p".into(),
                type_name: "pkg.Msg".into(),
                data: Bytes::from_static(data),
                expire: None,
                condition,
            }))
        };

        assert!(matches!(
            test_dispatch(&mut ks, make_proto_set(SetCondition::Xx, b"1")),
            ShardResponse::Value(None)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, make_proto_set(SetCondition::Nx, b"1")),
            ShardResponse::Ok
        ));
        assert!(matches!(
            test_dispatch(&mut ks, make_proto_set(SetCondition::Nx, b"2")),
            ShardResponse::Value(None)
        ));
        assert!(matches!(
            test_dispatch(&mut ks, make_proto_set(SetCondition::Xx, b"3")),
            ShardResponse::Ok
        ));

        // Poison the schema registry lock and confirm ProtoRegisterAof propagates Err.
        let registry = Arc::new(RwLock::new(crate::schema::SchemaRegistry::new()));
        let r2 = Arc::clone(&registry);
        let _ = std::thread::spawn(move || {
            let _guard = r2.write().unwrap();
            panic!("intentional poison");
        })
        .join();
        let mut records = aof::AofBatch::new();
        let resp = dispatch(
            &mut ks,
            ShardRequest::ProtoRegisterAof {
                name: "s".into(),
                descriptor: Bytes::from_static(b"x"),
            },
            Some(&mut records),
            Some(&registry),
        );
        assert!(matches!(resp, ShardResponse::Err(msg) if msg.starts_with("ERR ")));
        assert!(records.is_empty());
    }

    #[test]
    fn bitop_logs_computed_set_or_del_instead_of_bitop() {
        let mut ks = Keyspace::new();
        ks.set(
            "a".into(),
            Bytes::from_static(&[0xF0]),
            None,
            SetCondition::Always,
        );
        ks.set(
            "b".into(),
            Bytes::from_static(&[0x0F]),
            None,
            SetCondition::Always,
        );

        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::BitOp {
                op: ember_protocol::command::BitOpKind::Or,
                dest: "dest".into(),
                keys: vec!["a".into(), "b".into()],
            },
        );
        assert!(matches!(resp, ShardResponse::Integer(1)));
        assert_eq!(
            &records[..],
            &[AofRecord::Set {
                key: "dest".into(),
                value: Bytes::from_static(&[0xFF]),
                expire_ms: -1,
            }]
        );

        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::BitOp {
                op: ember_protocol::command::BitOpKind::Or,
                dest: "dest".into(),
                keys: vec!["missing".into()],
            },
        );
        assert!(matches!(resp, ShardResponse::Integer(0)));
        assert_eq!(&records[..], &[AofRecord::Del { key: "dest".into() }]);
    }

    #[test]
    fn self_move_lmove_and_smove_emit_pexpireat_preserving_ttl() {
        let mut ks = Keyspace::new();
        ks.rpush("l", &[Bytes::from("only")]).unwrap();
        ks.expire("l", 60);
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::LMove {
                source: "l".into(),
                destination: "l".into(),
                src_side: ListSide::Left,
                dst_side: ListSide::Right,
            },
        );
        assert!(matches!(resp, ShardResponse::Value(Some(_))));
        assert!(matches!(
            &records[..],
            [
                AofRecord::LPop { .. },
                AofRecord::RPush { .. },
                AofRecord::Pexpireat { .. }
            ]
        ));

        ks.sadd("s", &["only".into()]).unwrap();
        ks.expire("s", 60);
        let (resp, records) = test_dispatch_logged(
            &mut ks,
            ShardRequest::SMove {
                source: "s".into(),
                destination: "s".into(),
                member: "only".into(),
            },
        );
        assert!(matches!(resp, ShardResponse::Bool(true)));
        assert!(matches!(
            &records[..],
            [
                AofRecord::SRem { .. },
                AofRecord::SAdd { .. },
                AofRecord::Pexpireat { .. }
            ]
        ));
    }

    #[test]
    fn random_sample_negative_count_enforces_max_random_bytes() {
        let mut ks = Keyspace::new();
        let big = "a".repeat(128 * 1024); // 128 KiB
        ks.sadd("s", std::slice::from_ref(&big)).unwrap();
        ks.zadd("z", &[(1.0, big.clone())], &ZAddFlags::default())
            .unwrap();
        ks.hset("h", &[("f".into(), Bytes::from(big.clone()))])
            .unwrap();

        // 1000 * 128 KiB = 128 MiB > MAX_RANDOM_BYTES (64 MiB).
        for req in [
            ShardRequest::SRandMember {
                key: "s".into(),
                count: -1000,
            },
            ShardRequest::ZRandMember {
                key: "z".into(),
                count: Some(-1000),
                with_scores: false,
            },
            ShardRequest::HRandField {
                key: "h".into(),
                count: Some(-1000),
                with_values: true,
            },
        ] {
            assert!(matches!(
                test_dispatch(&mut ks, req),
                ShardResponse::Err(msg) if msg == "ERR random sample reply exceeds maximum size"
            ));
        }
    }

    #[test]
    fn zadd_nan_returns_err_and_rename_oom_returns_out_of_memory() {
        let mut ks = Keyspace::new();
        let resp = test_dispatch(
            &mut ks,
            ShardRequest::ZAdd {
                key: "z".into(),
                members: vec![(f64::NAN, "m".into())],
                flags: ZAddFlags::default(),
            },
        );
        assert!(matches!(resp, ShardResponse::Err(msg) if msg.starts_with("ERR ")));

        let mut ks = Keyspace::with_config(ShardConfig {
            max_memory: Some(256),
            eviction_policy: EvictionPolicy::NoEviction,
            ..ShardConfig::default()
        });
        ks.set("a".into(), Bytes::from("v"), None, SetCondition::Always);
        let resp = test_dispatch(
            &mut ks,
            ShardRequest::Rename {
                key: "a".into(),
                newkey: "x".repeat(512),
            },
        );
        assert!(matches!(resp, ShardResponse::OutOfMemory));
        assert!(ks.exists("a"));
    }

    #[cfg(feature = "protobuf")]
    #[test]
    fn restore_rejects_proto_when_schema_registry_missing() {
        let mut ks = Keyspace::new();
        let payload = snapshot::serialize_snap_value(&SnapValue::Proto {
            type_name: "pkg.Msg".into(),
            data: Bytes::from_static(b"abc"),
        })
        .unwrap();
        let resp = test_dispatch(
            &mut ks,
            ShardRequest::RestoreKey {
                key: "p".into(),
                ttl_ms: 0,
                data: Bytes::from(payload),
                replace: false,
            },
        );
        assert!(matches!(resp, ShardResponse::Err(msg) if msg.contains("protobuf")));
        assert!(!ks.exists("p"));
    }

    #[cfg(feature = "vector")]
    #[test]
    fn restore_rejects_huge_vector_before_constructing_index() {
        let mut ks = Keyspace::with_config(ShardConfig {
            max_memory: Some(512),
            eviction_policy: EvictionPolicy::NoEviction,
            ..ShardConfig::default()
        });
        let payload = snapshot::serialize_snap_value(&SnapValue::Vector {
            metric: 0,
            quantization: 0,
            connectivity: 16,
            expansion_add: 64,
            dim: 256,
            elements: vec![("v1".into(), vec![0.0; 256])],
        })
        .unwrap();
        let resp = test_dispatch(
            &mut ks,
            ShardRequest::RestoreKey {
                key: "v".into(),
                ttl_ms: 0,
                data: Bytes::from(payload),
                replace: false,
            },
        );
        assert!(matches!(resp, ShardResponse::OutOfMemory));
        assert!(!ks.exists("v"));
    }

    #[test]
    fn sparse_hll_estimate_matches_actual_footprint_and_fits_tight_memory_limit() {
        let mut hll = crate::types::hyperloglog::HyperLogLog::new();
        hll.add(b"alpha");
        hll.add(b"beta");
        let dense = hll.to_dense_bytes();
        let snap = SnapValue::HyperLogLog(dense.clone());
        let estimated = estimate_snap_value_size(&snap);
        assert_eq!(estimated, hll.memory_usage());
        assert!(
            estimated < 1024,
            "sparse HLL estimate should be tiny, got {estimated}"
        );

        // With max_memory = 2048 (well below dense 12 KiB), RESTORE of a sparse
        // HLL must succeed rather than rejecting with OOM.
        let mut ks = Keyspace::with_config(ShardConfig {
            max_memory: Some(2048),
            eviction_policy: EvictionPolicy::NoEviction,
            ..ShardConfig::default()
        });
        let payload = snapshot::serialize_snap_value(&snap).unwrap();
        let resp = test_dispatch(
            &mut ks,
            ShardRequest::RestoreKey {
                key: "hll".into(),
                ttl_ms: 0,
                data: Bytes::from(payload),
                replace: false,
            },
        );
        assert!(matches!(resp, ShardResponse::Ok), "got {resp:?}");
        assert_eq!(ks.pfcount("hll").unwrap(), 2);
    }

    #[test]
    fn replicate_restore_key_bypasses_max_memory_and_eviction() {
        let payload =
            snapshot::serialize_snap_value(&SnapValue::String(Bytes::from(vec![b'x'; 2048])))
                .unwrap();

        for policy in [EvictionPolicy::NoEviction, EvictionPolicy::AllKeysLru] {
            let mut ks = Keyspace::with_config(ShardConfig {
                max_memory: Some(512),
                eviction_policy: policy,
                ..ShardConfig::default()
            });
            // Pre-populate a small key to verify ReplicateRestoreKey does not evict it.
            ks.restore("existing".into(), Value::String(Bytes::from("keep")), None);
            let resp = test_dispatch(
                &mut ks,
                ShardRequest::ReplicateRestoreKey {
                    key: "big".into(),
                    ttl: Some(Duration::from_secs(60)),
                    data: Bytes::from(payload.clone()),
                },
            );
            assert!(matches!(resp, ShardResponse::Ok), "policy={policy:?}");
            assert!(ks.exists("existing"), "must not evict under {policy:?}");
            assert!(
                ks.exists("big"),
                "big key must be restored under {policy:?}"
            );
        }
    }
}
