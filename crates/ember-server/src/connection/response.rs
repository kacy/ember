//! Response conversion — transforms ShardResponse into RESP3 frames.

use bytes::Bytes;
use ember_core::{ShardResponse, TtlResult, Value};
use ember_protocol::Frame;

use crate::pubsub::PubSubManager;
use crate::server::ServerContext;
use crate::slowlog::SlowLog;

use super::exec::{oom_error, scored_to_frame, wrongtype_error};
use super::{PendingResponse, ResponseTag};

/// Converts a remaining TTL to a reply integer. A TTL past `i64::MAX`
/// becomes `i64::MAX` instead of wrapping to a negative value, which a
/// client would read as "no expiry" or "missing key".
fn clamp_ttl(ttl: u64) -> i64 {
    i64::try_from(ttl).unwrap_or(i64::MAX)
}

/// Resolves a `PendingResponse` into a `Frame`, recording timing if
/// applicable and publishing the command's keyspace event.
pub(super) async fn resolve_response(
    pending: PendingResponse,
    ctx: &ServerContext,
    slow_log: &SlowLog,
    pubsub: &PubSubManager,
) -> Frame {
    match pending {
        PendingResponse::Immediate(frame) => frame,
        PendingResponse::Pending {
            rx,
            tag,
            start,
            cmd_name,
            notify,
        } => {
            let frame = match rx.await {
                Ok(resp) => resolve_shard_response(resp, tag),
                Err(_) => Frame::Error("ERR shard unavailable".into()),
            };
            if let Some(notify) = notify {
                notify.send(&frame, ctx, pubsub);
            }
            super::dispatch::record_telemetry(ctx, slow_log, cmd_name, start, &frame);
            frame
        }
    }
}

/// Converts a `ShardResponse` to a RESP3 `Frame`.
///
/// Most variants map 1:1 to a single RESP3 representation under
/// [`ResponseTag::Default`]. The remaining tags handle the few commands whose
/// wire format depends on command flags (`WITHSCORES`, optional `COUNT`, or
/// `PROTO.DELFIELD`'s integer `1` reply).
pub(super) fn resolve_shard_response(resp: ShardResponse, tag: ResponseTag) -> Frame {
    match resp {
        ShardResponse::WrongType => wrongtype_error(),
        ShardResponse::OutOfMemory => oom_error(),
        ShardResponse::Err(msg) => Frame::Error(msg),
        #[cfg(feature = "protobuf")]
        ShardResponse::Ok if matches!(tag, ResponseTag::OkAsOne) => Frame::Integer(1),
        ShardResponse::Ok => Frame::Simple("OK".into()),
        ShardResponse::Value(Some(Value::String(data))) => Frame::Bulk(data),
        ShardResponse::Value(None) => Frame::Null,
        ShardResponse::Integer(n) => Frame::Integer(n),
        ShardResponse::Bool(b) => Frame::Integer(i64::from(b)),
        ShardResponse::Len(_) if matches!(tag, ResponseTag::LenAsOk) => Frame::Simple("OK".into()),
        ShardResponse::Len(n) => Frame::Integer(n as i64),
        ShardResponse::Ttl(ttl) => match ttl {
            TtlResult::Seconds(v) | TtlResult::Milliseconds(v) => Frame::Integer(clamp_ttl(v)),
            TtlResult::NoExpiry => Frame::Integer(-1),
            TtlResult::NotFound => Frame::Integer(-2),
        },
        ShardResponse::TypeName(name) => Frame::Simple(name.into()),
        ShardResponse::EncodingName(name) => name.map_or(Frame::Null, |n| {
            Frame::Bulk(Bytes::from_static(n.as_bytes()))
        }),
        ShardResponse::Score(score) => {
            score.map_or(Frame::Null, |s| Frame::Bulk(Bytes::from(s.to_string())))
        }
        ShardResponse::Rank(rank) => rank.map_or(Frame::Null, |r| Frame::Integer(r as i64)),
        ShardResponse::OptionalInt(n) => n.map_or(Frame::Null, |v| Frame::Integer(v as i64)),
        ShardResponse::OptionalString(s) => s.map_or(Frame::Null, |v| Frame::Bulk(Bytes::from(v))),
        ShardResponse::BulkString(val) => Frame::Bulk(Bytes::from(val)),
        ShardResponse::Array(items) => Frame::Array(items.into_iter().map(Frame::Bulk).collect()),
        ShardResponse::StringArray(items) => Frame::Array(
            items
                .into_iter()
                .map(|s| Frame::Bulk(Bytes::from(s)))
                .collect(),
        ),
        ShardResponse::BoolArray(arr) => Frame::Array(
            arr.into_iter()
                .map(|b| Frame::Integer(i64::from(b)))
                .collect(),
        ),
        ShardResponse::OptionalArray(vals) => Frame::Array(
            vals.into_iter()
                .map(|v| v.map_or(Frame::Null, Frame::Bulk))
                .collect(),
        ),
        ShardResponse::OptionalScores(scores) => Frame::Array(
            scores
                .into_iter()
                .map(|s| s.map_or(Frame::Null, |v| Frame::Bulk(Bytes::from(v.to_string()))))
                .collect(),
        ),
        ShardResponse::HashFields(fields) => {
            let mut frames = Vec::with_capacity(fields.len() * 2);
            for (field, value) in fields {
                frames.push(Frame::Bulk(Bytes::from(field)));
                frames.push(Frame::Bulk(value));
            }
            Frame::Array(frames)
        }
        ShardResponse::ScoredArray(items) => {
            scored_to_frame(items, !matches!(tag, ResponseTag::StripScores))
        }
        ShardResponse::CollectionScan { cursor, items } => Frame::Array(vec![
            Frame::Bulk(Bytes::from(cursor.to_string())),
            Frame::Array(items.into_iter().map(Frame::Bulk).collect()),
        ]),
        ShardResponse::IntegerArray(positions) => {
            if matches!(tag, ResponseTag::FirstOrNull) {
                positions
                    .first()
                    .copied()
                    .map_or(Frame::Null, Frame::Integer)
            } else {
                Frame::Array(positions.into_iter().map(Frame::Integer).collect())
            }
        }
        ShardResponse::HRandFieldResult(pairs) => {
            if matches!(tag, ResponseTag::FirstOrNull) {
                pairs
                    .into_iter()
                    .next()
                    .map_or(Frame::Null, |(f, _)| Frame::Bulk(Bytes::from(f)))
            } else {
                let has_vals = pairs.first().is_some_and(|(_, v)| v.is_some());
                let mut frames = Vec::with_capacity(pairs.len() * if has_vals { 2 } else { 1 });
                for (f, v) in pairs {
                    frames.push(Frame::Bulk(Bytes::from(f)));
                    if let Some(val) = v {
                        frames.push(Frame::Bulk(val));
                    }
                }
                Frame::Array(frames)
            }
        }
        ShardResponse::ZRandMemberResult(pairs) => {
            if matches!(tag, ResponseTag::FirstOrNull) {
                pairs
                    .into_iter()
                    .next()
                    .map_or(Frame::Null, |(m, _)| Frame::Bulk(Bytes::from(m)))
            } else {
                let has_scores = pairs.first().is_some_and(|(_, s)| s.is_some());
                let mut frames = Vec::with_capacity(pairs.len() * if has_scores { 2 } else { 1 });
                for (m, s) in pairs {
                    frames.push(Frame::Bulk(Bytes::from(m)));
                    if let Some(score) = s {
                        frames.push(Frame::Bulk(Bytes::from(score.to_string())));
                    }
                }
                Frame::Array(frames)
            }
        }
        #[cfg(feature = "vector")]
        ShardResponse::VSimResult(results) => {
            let with_scores = !matches!(tag, ResponseTag::StripScores);
            let mut frames = Vec::with_capacity(results.len() * if with_scores { 2 } else { 1 });
            for (element, distance) in results {
                frames.push(Frame::Bulk(Bytes::from(element)));
                if with_scores {
                    frames.push(Frame::Bulk(Bytes::from(distance.to_string())));
                }
            }
            Frame::Array(frames)
        }
        #[cfg(feature = "vector")]
        ShardResponse::VectorData(vec) => vec.map_or(Frame::Null, |v| {
            Frame::Array(
                v.into_iter()
                    .map(|f| Frame::Bulk(Bytes::from(f.to_string())))
                    .collect(),
            )
        }),
        #[cfg(feature = "vector")]
        ShardResponse::VectorInfo(fields) => fields.map_or(Frame::Null, |fields| {
            let mut frames = Vec::with_capacity(fields.len() * 2);
            for (k, v) in fields {
                frames.push(Frame::Bulk(Bytes::from(k)));
                frames.push(Frame::Bulk(Bytes::from(v)));
            }
            Frame::Array(frames)
        }),
        #[cfg(feature = "protobuf")]
        ShardResponse::ProtoValue(val) => val.map_or(Frame::Null, |boxed| {
            let (type_name, data, _ttl) = *boxed;
            Frame::Array(vec![Frame::Bulk(Bytes::from(type_name)), Frame::Bulk(data)])
        }),
        other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
    }
}
