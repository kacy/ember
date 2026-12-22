//! Maps single-key commands to the shard request that runs them.
//!
//! The pipelined path batches these requests by shard, and the serial path
//! (transactions and the special connection modes) sends them one at a
//! time. Both go through [`route`], so a command behaves the same either
//! way. Commands that aren't one request to one shard come back as
//! [`Routing::Other`] and run through `execute::execute_other`.

use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(feature = "protobuf")]
use ember_core::ProtoSetRequest;
use ember_core::{
    Engine, ExpiryUpdate, InsertPosition, LInsertRequest, SetCondition, ShardRequest, ZAddFlags,
    ZLexCountRequest, ZRangeByLexRequest,
};
#[cfg(feature = "vector")]
use ember_core::{VAddBatchRequest, VAddRequest};
use ember_protocol::{Command, Frame, SetExpire};

use crate::keyspace_notifications::{
    notify_keyspace_event, FLAG_DOLLAR, FLAG_G, FLAG_H, FLAG_L, FLAG_S, FLAG_Z,
};
use crate::pubsub::PubSubManager;
use crate::server::ServerContext;

use super::ResponseTag;

/// How a command runs.
pub(crate) enum Routing {
    /// One request to one shard.
    Shard(Route),
    /// Answered without a shard, such as an error found while routing.
    Reply(Frame),
    /// Anything else, which runs through `execute::execute_other`.
    Other(Command),
}

/// A request for one shard, with how to turn its response into a reply.
pub(crate) struct Route {
    pub(crate) shard_idx: usize,
    pub(crate) request: ShardRequest,
    pub(crate) tag: ResponseTag,
    /// The keyspace event to publish when the command succeeds.
    pub(crate) notify: Option<Notify>,
}

/// A keyspace event for a write, published once the reply shows the write
/// happened.
pub(crate) struct Notify {
    flag: u32,
    event: &'static str,
    key: String,
    /// Publish only when the reply counts at least one change, as for SADD.
    if_changed: bool,
}

impl Notify {
    /// Publishes the event if `reply` shows the write happened.
    pub(crate) fn send(self, reply: &Frame, ctx: &ServerContext, pubsub: &PubSubManager) {
        let happened = match reply {
            Frame::Error(_) | Frame::Null => false,
            Frame::Integer(n) => !self.if_changed || *n > 0,
            _ => true,
        };
        let flags = ctx.keyspace_event_flags.load(Ordering::Relaxed);
        if happened && flags != 0 {
            notify_keyspace_event(flags, self.flag, self.event, &self.key, pubsub);
        }
    }
}

/// Converts a protocol [`SetExpire`] option into a relative [`Duration`] from now.
fn set_expire_to_duration(expire: SetExpire) -> Duration {
    match expire {
        SetExpire::Ex(secs) => Duration::from_secs(secs),
        SetExpire::Px(millis) => Duration::from_millis(millis),
        SetExpire::ExAt(ts) => {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            Duration::from_secs(ts.saturating_sub(now))
        }
        SetExpire::PxAt(ts_ms) => {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            Duration::from_millis(ts_ms.saturating_sub(now_ms))
        }
    }
}

fn set_condition(nx: bool, xx: bool) -> Result<SetCondition, Frame> {
    match (nx, xx) {
        (true, true) => Err(Frame::Error(
            "ERR XX and NX options at the same time are not compatible".into(),
        )),
        (true, false) => Ok(SetCondition::Nx),
        (false, true) => Ok(SetCondition::Xx),
        (false, false) => Ok(SetCondition::Always),
    }
}

fn score_tag(with_scores: bool) -> ResponseTag {
    if with_scores {
        ResponseTag::Default
    } else {
        ResponseTag::StripScores
    }
}

fn count_tag<T>(count: Option<T>) -> ResponseTag {
    if count.is_none() {
        ResponseTag::FirstOrNull
    } else {
        ResponseTag::Default
    }
}

fn same_shard_or_err(engine: &Engine, src: &str, dst: &str) -> Option<Routing> {
    (!engine.same_shard(src, dst)).then(|| {
        Routing::Reply(Frame::Error(
            "ERR source and destination keys must hash to the same shard".into(),
        ))
    })
}

/// Routes `cmd`. `notify` says whether keyspace events are on, so the key
/// is only copied for an event when one could be sent.
pub(crate) fn route(cmd: Command, engine: &Engine, notify: bool) -> Routing {
    macro_rules! shard {
        ($key:expr, $req:expr) => {
            shard!($key, $req, ResponseTag::Default)
        };
        ($key:expr, $req:expr, notify($flag:expr, $event:expr, $if_changed:expr)) => {
            shard!(
                $key,
                $req,
                ResponseTag::Default,
                notify($flag, $event, $if_changed)
            )
        };
        ($key:expr, $req:expr, $tag:expr) => {{
            let shard_idx = engine.shard_for_key(&$key);
            Routing::Shard(Route {
                shard_idx,
                request: $req,
                tag: $tag,
                notify: None,
            })
        }};
        ($key:expr, $req:expr, $tag:expr, notify($flag:expr, $event:expr, $if_changed:expr)) => {{
            let shard_idx = engine.shard_for_key(&$key);
            let notify = notify.then(|| Notify {
                flag: $flag,
                event: $event,
                key: $key.clone(),
                if_changed: $if_changed,
            });
            Routing::Shard(Route {
                shard_idx,
                request: $req,
                tag: $tag,
                notify,
            })
        }};
    }

    match cmd {
        // -- strings & bitmaps --
        Command::Get { key } => shard!(key, ShardRequest::Get { key }),
        Command::Set {
            key,
            value,
            expire,
            nx,
            xx,
        } => {
            let condition = match set_condition(nx, xx) {
                Ok(c) => c,
                Err(err) => return Routing::Reply(err),
            };
            let expire = expire.map(set_expire_to_duration);
            shard!(
                key,
                ShardRequest::Set {
                    key,
                    value,
                    expire,
                    condition,
                },
                notify(FLAG_DOLLAR, "set", false)
            )
        }
        Command::Incr { key } => shard!(key, ShardRequest::Incr { key }),
        Command::Decr { key } => shard!(key, ShardRequest::Decr { key }),
        Command::IncrBy { key, delta } => shard!(key, ShardRequest::IncrBy { key, delta }),
        Command::DecrBy { key, delta } => shard!(key, ShardRequest::DecrBy { key, delta }),
        Command::IncrByFloat { key, delta } => {
            shard!(key, ShardRequest::IncrByFloat { key, delta })
        }
        Command::Append { key, value } => shard!(key, ShardRequest::Append { key, value }),
        Command::Strlen { key } => shard!(key, ShardRequest::Strlen { key }),
        Command::GetRange { key, start, end } => {
            shard!(key, ShardRequest::GetRange { key, start, end })
        }
        Command::SetRange { key, offset, value } => {
            shard!(key, ShardRequest::SetRange { key, offset, value })
        }
        Command::GetBit { key, offset } => shard!(key, ShardRequest::GetBit { key, offset }),
        Command::SetBit { key, offset, value } => {
            shard!(key, ShardRequest::SetBit { key, offset, value })
        }
        Command::BitCount { key, range } => shard!(key, ShardRequest::BitCount { key, range }),
        Command::BitPos { key, bit, range } => {
            shard!(key, ShardRequest::BitPos { key, bit, range })
        }
        Command::GetDel { key } => shard!(key, ShardRequest::GetDel { key }),
        Command::GetSet { key, value } => shard!(key, ShardRequest::GetSet { key, value }),
        Command::GetEx { key, expire } => {
            let expire = match expire {
                None => ExpiryUpdate::Keep,
                Some(None) => ExpiryUpdate::Persist,
                Some(Some(se)) => ExpiryUpdate::Set(set_expire_to_duration(se)),
            };
            shard!(key, ShardRequest::GetEx { key, expire })
        }

        // -- keyspace & TTL --
        Command::Expire { key, seconds } => shard!(
            key,
            ShardRequest::Expire { key, seconds },
            notify(FLAG_G, "expire", true)
        ),
        Command::Expireat { key, timestamp } => shard!(
            key,
            ShardRequest::Expireat { key, timestamp },
            notify(FLAG_G, "expireat", true)
        ),
        Command::Pexpire { key, milliseconds } => shard!(
            key,
            ShardRequest::Pexpire { key, milliseconds },
            notify(FLAG_G, "expire", true)
        ),
        Command::Pexpireat { key, timestamp_ms } => shard!(
            key,
            ShardRequest::Pexpireat { key, timestamp_ms },
            notify(FLAG_G, "pexpireat", true)
        ),
        Command::Persist { key } => shard!(key, ShardRequest::Persist { key }),
        Command::Ttl { key } => shard!(key, ShardRequest::Ttl { key }),
        Command::Pttl { key } => shard!(key, ShardRequest::Pttl { key }),
        Command::Expiretime { key } => shard!(key, ShardRequest::Expiretime { key }),
        Command::Pexpiretime { key } => shard!(key, ShardRequest::Pexpiretime { key }),
        Command::MemoryUsage { key } => shard!(key, ShardRequest::MemoryUsage { key }),
        Command::Type { key } => shard!(key, ShardRequest::Type { key }),
        Command::ObjectEncoding { key } => shard!(key, ShardRequest::ObjectEncoding { key }),
        Command::ObjectRefcount { key } => shard!(key, ShardRequest::Exists { key }),
        Command::Restore {
            key,
            ttl_ms,
            data,
            replace,
        } => shard!(
            key,
            ShardRequest::RestoreKey {
                key,
                ttl_ms,
                data,
                replace,
            }
        ),
        Command::Sort {
            key,
            desc,
            alpha,
            limit,
            store: None,
        } => shard!(
            key,
            ShardRequest::Sort {
                key,
                desc,
                alpha,
                limit,
            }
        ),
        Command::Rename { key, newkey } => same_shard_or_err(engine, &key, &newkey)
            .unwrap_or_else(|| shard!(key, ShardRequest::Rename { key, newkey })),
        Command::RenameNx { key, newkey } => same_shard_or_err(engine, &key, &newkey)
            .unwrap_or_else(|| shard!(key, ShardRequest::RenameNx { key, newkey })),
        Command::Copy {
            source,
            destination,
            replace,
        } => same_shard_or_err(engine, &source, &destination).unwrap_or_else(|| {
            shard!(
                source,
                ShardRequest::Copy {
                    source,
                    destination,
                    replace,
                }
            )
        }),

        // -- lists --
        Command::LPush { key, values } => shard!(
            key,
            ShardRequest::LPush { key, values },
            notify(FLAG_L, "lpush", false)
        ),
        Command::LPushX { key, values } => shard!(
            key,
            ShardRequest::LPushX { key, values },
            notify(FLAG_L, "lpush", true)
        ),
        Command::RPush { key, values } => shard!(
            key,
            ShardRequest::RPush { key, values },
            notify(FLAG_L, "rpush", false)
        ),
        Command::RPushX { key, values } => shard!(
            key,
            ShardRequest::RPushX { key, values },
            notify(FLAG_L, "rpush", true)
        ),
        Command::LPop { key, count: None } => shard!(key, ShardRequest::LPop { key }),
        Command::LPop {
            key,
            count: Some(count),
        } => shard!(key, ShardRequest::LPopCount { key, count }),
        Command::RPop { key, count: None } => shard!(key, ShardRequest::RPop { key }),
        Command::RPop {
            key,
            count: Some(count),
        } => shard!(key, ShardRequest::RPopCount { key, count }),
        Command::LRange { key, start, stop } => {
            shard!(key, ShardRequest::LRange { key, start, stop })
        }
        Command::LLen { key } => shard!(key, ShardRequest::LLen { key }),
        Command::LIndex { key, index } => shard!(key, ShardRequest::LIndex { key, index }),
        Command::LSet { key, index, value } => {
            shard!(key, ShardRequest::LSet { key, index, value })
        }
        Command::LTrim { key, start, stop } => {
            shard!(key, ShardRequest::LTrim { key, start, stop })
        }
        Command::LInsert {
            key,
            before,
            pivot,
            value,
        } => {
            let position = if before {
                InsertPosition::Before
            } else {
                InsertPosition::After
            };
            shard!(
                key,
                ShardRequest::LInsert(Box::new(LInsertRequest {
                    key,
                    position,
                    pivot,
                    value,
                }))
            )
        }
        Command::LRem { key, count, value } => {
            shard!(key, ShardRequest::LRem { key, count, value })
        }
        Command::LPos {
            key,
            element,
            rank,
            count,
            maxlen,
        } => {
            // When COUNT is not specified, fetch at most 1 match and return
            // a single integer or null; when specified, pass raw count (0 = all).
            let tag = count_tag(count);
            let shard_count = count.unwrap_or(1);
            shard!(
                key,
                ShardRequest::LPos {
                    key,
                    element,
                    rank,
                    count: shard_count,
                    maxlen,
                },
                tag
            )
        }

        // -- sorted sets --
        Command::ZAdd {
            key,
            flags,
            members,
        } => {
            let flags = ZAddFlags {
                nx: flags.nx,
                xx: flags.xx,
                gt: flags.gt,
                lt: flags.lt,
                ch: flags.ch,
            };
            shard!(
                key,
                ShardRequest::ZAdd {
                    key,
                    members,
                    flags,
                },
                notify(FLAG_Z, "zadd", true)
            )
        }
        Command::ZRem { key, members } => shard!(key, ShardRequest::ZRem { key, members }),
        Command::ZScore { key, member } => shard!(key, ShardRequest::ZScore { key, member }),
        Command::ZMScore { key, members } => shard!(key, ShardRequest::ZMScore { key, members }),
        Command::ZRank { key, member } => shard!(key, ShardRequest::ZRank { key, member }),
        Command::ZRevRank { key, member } => shard!(key, ShardRequest::ZRevRank { key, member }),
        Command::ZCard { key } => shard!(key, ShardRequest::ZCard { key }),
        Command::ZRange {
            key,
            start,
            stop,
            with_scores,
        } => shard!(
            key,
            ShardRequest::ZRange { key, start, stop },
            score_tag(with_scores)
        ),
        Command::ZRevRange {
            key,
            start,
            stop,
            with_scores,
        } => shard!(
            key,
            ShardRequest::ZRevRange { key, start, stop },
            score_tag(with_scores)
        ),
        Command::ZCount { key, min, max } => shard!(key, ShardRequest::ZCount { key, min, max }),
        Command::ZIncrBy {
            key,
            increment,
            member,
        } => shard!(
            key,
            ShardRequest::ZIncrBy {
                key,
                increment,
                member,
            }
        ),
        Command::ZRangeByScore {
            key,
            min,
            max,
            with_scores,
            offset,
            count,
        } => shard!(
            key,
            ShardRequest::ZRangeByScore {
                key,
                min,
                max,
                offset,
                count,
            },
            score_tag(with_scores)
        ),
        Command::ZRevRangeByScore {
            key,
            min,
            max,
            with_scores,
            offset,
            count,
        } => shard!(
            key,
            ShardRequest::ZRevRangeByScore {
                key,
                min,
                max,
                offset,
                count,
            },
            score_tag(with_scores)
        ),
        Command::ZRangeByLex {
            key,
            min,
            max,
            offset,
            count,
        } => shard!(
            key,
            ShardRequest::ZRangeByLex(Box::new(ZRangeByLexRequest {
                key,
                min,
                max,
                offset,
                count,
            }))
        ),
        Command::ZLexCount { key, min, max } => shard!(
            key,
            ShardRequest::ZLexCount(Box::new(ZLexCountRequest { key, min, max }))
        ),
        Command::ZPopMin { key, count } => shard!(key, ShardRequest::ZPopMin { key, count }),
        Command::ZPopMax { key, count } => shard!(key, ShardRequest::ZPopMax { key, count }),
        Command::ZRandMember {
            key,
            count,
            with_scores,
        } => {
            let tag = count_tag(count);
            shard!(
                key,
                ShardRequest::ZRandMember {
                    key,
                    count,
                    with_scores,
                },
                tag
            )
        }
        Command::ZScan {
            key,
            cursor,
            pattern,
            count,
        } => {
            let count = count.unwrap_or(10);
            shard!(
                key,
                ShardRequest::ZScan {
                    key,
                    cursor,
                    count,
                    pattern,
                }
            )
        }

        // -- hashes --
        Command::HSet { key, fields } => shard!(
            key,
            ShardRequest::HSet { key, fields },
            notify(FLAG_H, "hset", false)
        ),
        Command::HMSet { key, fields } => shard!(
            key,
            ShardRequest::HSet { key, fields },
            ResponseTag::LenAsOk,
            notify(FLAG_H, "hset", false)
        ),
        Command::HGet { key, field } => shard!(key, ShardRequest::HGet { key, field }),
        Command::HGetAll { key } => shard!(key, ShardRequest::HGetAll { key }),
        Command::HDel { key, fields } => shard!(key, ShardRequest::HDel { key, fields }),
        Command::HExists { key, field } => shard!(key, ShardRequest::HExists { key, field }),
        Command::HLen { key } => shard!(key, ShardRequest::HLen { key }),
        Command::HIncrBy { key, field, delta } => {
            shard!(key, ShardRequest::HIncrBy { key, field, delta })
        }
        Command::HIncrByFloat { key, field, delta } => {
            shard!(key, ShardRequest::HIncrByFloat { key, field, delta })
        }
        Command::HKeys { key } => shard!(key, ShardRequest::HKeys { key }),
        Command::HVals { key } => shard!(key, ShardRequest::HVals { key }),
        Command::HMGet { key, fields } => shard!(key, ShardRequest::HMGet { key, fields }),
        Command::HRandField {
            key,
            count,
            with_values,
        } => {
            let tag = count_tag(count);
            shard!(
                key,
                ShardRequest::HRandField {
                    key,
                    count,
                    with_values,
                },
                tag
            )
        }
        Command::HScan {
            key,
            cursor,
            pattern,
            count,
        } => {
            let count = count.unwrap_or(10);
            shard!(
                key,
                ShardRequest::HScan {
                    key,
                    cursor,
                    count,
                    pattern,
                }
            )
        }

        // -- sets --
        Command::SAdd { key, members } => shard!(
            key,
            ShardRequest::SAdd { key, members },
            notify(FLAG_S, "sadd", true)
        ),
        Command::SRem { key, members } => shard!(key, ShardRequest::SRem { key, members }),
        Command::SMembers { key } => shard!(key, ShardRequest::SMembers { key }),
        Command::SIsMember { key, member } => shard!(key, ShardRequest::SIsMember { key, member }),
        Command::SCard { key } => shard!(key, ShardRequest::SCard { key }),
        Command::SRandMember { key, count } => {
            let count = count.unwrap_or(1);
            shard!(key, ShardRequest::SRandMember { key, count })
        }
        Command::SPop { key, count } => shard!(key, ShardRequest::SPop { key, count }),
        Command::SMisMember { key, members } => {
            shard!(key, ShardRequest::SMisMember { key, members })
        }
        Command::SScan {
            key,
            cursor,
            pattern,
            count,
        } => {
            let count = count.unwrap_or(10);
            shard!(
                key,
                ShardRequest::SScan {
                    key,
                    cursor,
                    count,
                    pattern,
                }
            )
        }

        // -- hyperloglog --
        Command::PfAdd { key, elements } => shard!(key, ShardRequest::PfAdd { key, elements }),
        Command::PfCount { mut keys } if keys.len() == 1 => {
            let key = keys.pop().unwrap_or_default();
            shard!(key, ShardRequest::PfCount { key })
        }

        // -- vectors --
        #[cfg(feature = "vector")]
        Command::VAdd {
            key,
            element,
            vector,
            metric,
            quantization,
            connectivity,
            expansion_add,
        } => shard!(
            key,
            ShardRequest::VAdd(Box::new(VAddRequest {
                key,
                element,
                vector,
                metric,
                quantization,
                connectivity,
                expansion_add,
            }))
        ),
        #[cfg(feature = "vector")]
        Command::VAddBatch {
            key,
            entries,
            dim: _,
            metric,
            quantization,
            connectivity,
            expansion_add,
        } => shard!(
            key,
            ShardRequest::VAddBatch(Box::new(VAddBatchRequest {
                key,
                entries,
                metric,
                quantization,
                connectivity,
                expansion_add,
            }))
        ),
        #[cfg(feature = "vector")]
        Command::VSim {
            key,
            query,
            count,
            ef_search,
            with_scores,
        } => shard!(
            key,
            ShardRequest::VSim {
                key,
                query,
                count,
                ef_search,
            },
            score_tag(with_scores)
        ),
        #[cfg(feature = "vector")]
        Command::VRem { key, element } => shard!(key, ShardRequest::VRem { key, element }),
        #[cfg(feature = "vector")]
        Command::VGet { key, element } => shard!(key, ShardRequest::VGet { key, element }),
        #[cfg(feature = "vector")]
        Command::VCard { key } => shard!(key, ShardRequest::VCard { key }),
        #[cfg(feature = "vector")]
        Command::VDim { key } => shard!(key, ShardRequest::VDim { key }),
        #[cfg(feature = "vector")]
        Command::VInfo { key } => shard!(key, ShardRequest::VInfo { key }),

        // -- protobuf --
        #[cfg(feature = "protobuf")]
        Command::ProtoSet {
            key,
            type_name,
            data,
            expire,
            nx,
            xx,
        } => {
            let registry = match super::exec::protobuf::require_schema_registry(engine) {
                Ok(r) => r,
                Err(err) => return Routing::Reply(err),
            };
            {
                let reg = match super::exec::protobuf::read_schema_registry(registry) {
                    Ok(r) => r,
                    Err(err) => return Routing::Reply(err),
                };
                if let Err(e) = reg.validate(&type_name, &data) {
                    return Routing::Reply(Frame::Error(format!("ERR {e}")));
                }
            }
            let condition = match set_condition(nx, xx) {
                Ok(c) => c,
                Err(err) => return Routing::Reply(err),
            };
            let expire = expire.map(set_expire_to_duration);
            shard!(
                key,
                ShardRequest::ProtoSet(Box::new(ProtoSetRequest {
                    key,
                    type_name,
                    data,
                    expire,
                    condition,
                }))
            )
        }
        #[cfg(feature = "protobuf")]
        Command::ProtoGet { key } => match super::exec::protobuf::require_schema_registry(engine) {
            Err(err) => Routing::Reply(err),
            Ok(_) => shard!(key, ShardRequest::ProtoGet { key }),
        },
        #[cfg(feature = "protobuf")]
        Command::ProtoType { key } => {
            match super::exec::protobuf::require_schema_registry(engine) {
                Err(err) => Routing::Reply(err),
                Ok(_) => shard!(key, ShardRequest::ProtoType { key }),
            }
        }
        #[cfg(feature = "protobuf")]
        Command::ProtoSetField {
            key,
            field_path,
            value,
        } => match super::exec::protobuf::require_schema_registry(engine) {
            Err(err) => Routing::Reply(err),
            Ok(_) => shard!(
                key,
                ShardRequest::ProtoSetField {
                    key,
                    field_path,
                    value,
                }
            ),
        },
        #[cfg(feature = "protobuf")]
        Command::ProtoDelField { key, field_path } => {
            match super::exec::protobuf::require_schema_registry(engine) {
                Err(err) => Routing::Reply(err),
                Ok(_) => shard!(
                    key,
                    ShardRequest::ProtoDelField { key, field_path },
                    ResponseTag::OkAsOne
                ),
            }
        }

        cmd => Routing::Other(cmd),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn set_condition_rejects_nx_and_xx_together() {
        assert_eq!(set_condition(false, false), Ok(SetCondition::Always));
        assert_eq!(set_condition(true, false), Ok(SetCondition::Nx));
        assert_eq!(set_condition(false, true), Ok(SetCondition::Xx));
        assert!(matches!(
            set_condition(true, true),
            Err(Frame::Error(msg)) if msg.contains("not compatible")
        ));

        let engine = Engine::new(1);
        let routing = route(
            Command::Set {
                key: "k".into(),
                value: bytes::Bytes::from_static(b"v"),
                expire: None,
                nx: true,
                xx: true,
            },
            &engine,
            false,
        );
        assert!(matches!(
            routing,
            Routing::Reply(Frame::Error(msg)) if msg.contains("not compatible")
        ));
    }
}
