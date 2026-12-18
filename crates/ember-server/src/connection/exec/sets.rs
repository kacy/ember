//! Multi-key set command handlers (`SUNION`, `SINTER`, `SDIFF`, `*STORE`, `SMOVE`, `SINTERCARD`).

use std::collections::HashSet;

use bytes::Bytes;
use ember_core::{ShardRequest, ShardResponse};
use ember_protocol::Frame;

use crate::keyspace_notifications::FLAG_S;

use super::{ExecCtx, SetOp};

/// SUNION, SINTER and SDIFF. The keys may live on different shards.
pub(in crate::connection) async fn set_op(op: SetOp, keys: Vec<String>, cx: &ExecCtx<'_>) -> Frame {
    match combine(op, keys, cx).await {
        Ok(members) => Frame::Array(
            members
                .into_iter()
                .map(|m| Frame::Bulk(Bytes::from(m)))
                .collect(),
        ),
        Err(frame) => frame,
    }
}

/// SUNIONSTORE, SINTERSTORE and SDIFFSTORE. When `dest` and every key
/// share a shard, the shard computes and stores the result in one step.
pub(in crate::connection) async fn set_op_store(
    op: SetOp,
    dest: String,
    keys: Vec<String>,
    cx: &ExecCtx<'_>,
) -> Frame {
    let dest_idx = cx.engine.shard_for_key(&dest);
    let frame = if keys.iter().all(|k| cx.engine.shard_for_key(k) == dest_idx) {
        let dest = dest.clone();
        let req = match op {
            SetOp::Union => ShardRequest::SUnionStore { dest, keys },
            SetOp::Inter => ShardRequest::SInterStore { dest, keys },
            SetOp::Diff => ShardRequest::SDiffStore { dest, keys },
        };
        super::route_to_shard(cx, dest_idx, req, |resp| match resp {
            ShardResponse::Len(count) => Frame::Integer(count as i64),
            other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        })
        .await
    } else {
        match combine(op, keys, cx).await {
            Ok(members) => {
                let count = members.len();
                let add = (!members.is_empty()).then(|| ShardRequest::SAdd {
                    key: dest.clone(),
                    members,
                });
                super::store_result(cx, &dest, add, count).await
            }
            Err(frame) => frame,
        }
    };
    if matches!(frame, Frame::Integer(_)) {
        let event = match op {
            SetOp::Union => "sunionstore",
            SetOp::Inter => "sinterstore",
            SetOp::Diff => "sdiffstore",
        };
        cx.notify_write(FLAG_S, event, &dest);
    }
    frame
}

/// Computes `op` over sets that may live on different shards. Each shard
/// combines its own keys, then the per-shard results are merged here.
async fn combine(op: SetOp, keys: Vec<String>, cx: &ExecCtx<'_>) -> Result<Vec<String>, Frame> {
    let replies = super::per_shard(cx, op, keys, |op, keys| match op {
        SetOp::Union => ShardRequest::SUnion { keys },
        SetOp::Inter => ShardRequest::SInter { keys },
        SetOp::Diff => ShardRequest::SDiff { keys },
    })
    .await?;
    let mut parts = replies.into_iter().map(|resp| match resp {
        ShardResponse::StringArray(members) => Ok(members),
        other => Err(Frame::Error(format!(
            "ERR unexpected shard response: {other:?}"
        ))),
    });
    let first = parts.next().transpose()?.unwrap_or_default();
    let mut acc: HashSet<String> = first.into_iter().collect();
    for part in parts {
        let part = part?;
        match op {
            SetOp::Union => acc.extend(part),
            SetOp::Inter => {
                let part: HashSet<String> = part.into_iter().collect();
                acc.retain(|m| part.contains(m));
            }
            SetOp::Diff => {
                for m in &part {
                    acc.remove(m);
                }
            }
        }
    }
    Ok(acc.into_iter().collect())
}

pub(in crate::connection) async fn smove(
    source: String,
    destination: String,
    member: String,
    cx: &ExecCtx<'_>,
) -> Frame {
    let src_idx = cx.engine.shard_for_key(&source);
    let dst_idx = cx.engine.shard_for_key(&destination);

    if src_idx == dst_idx {
        // same shard — single atomic operation
        let req = ShardRequest::SMove {
            source,
            destination,
            member,
        };
        return super::route_to_shard(cx, src_idx, req, |resp| match resp {
            ShardResponse::Bool(moved) => Frame::Integer(i64::from(moved)),
            other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        })
        .await;
    }

    // across shards: check the destination, remove, then add, and put
    // the member back if the add fails so a failed move changes nothing
    if let Err(frame) = super::check_type(cx, dst_idx, &destination, "set").await {
        return frame;
    }
    let rem_req = ShardRequest::SRem {
        key: source.clone(),
        members: vec![member.clone()],
    };
    let removed = match cx.engine.send_to_shard(src_idx, rem_req).await {
        Ok(ShardResponse::Len(n)) => n,
        Ok(ShardResponse::WrongType) => return super::wrongtype_error(),
        Ok(ShardResponse::Err(msg)) => return Frame::Error(msg),
        Ok(other) => return Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        Err(e) => return Frame::Error(format!("ERR {e}")),
    };

    if removed == 0 {
        return Frame::Integer(0);
    }

    let add = |key: String| ShardRequest::SAdd {
        key,
        members: vec![member.clone()],
    };
    let added = super::route_to_shard(cx, dst_idx, add(destination), |_| Frame::Integer(1)).await;
    if matches!(added, Frame::Error(_)) {
        let _ = cx.engine.send_to_shard(src_idx, add(source)).await;
    }
    added
}

pub(in crate::connection) async fn sintercard(
    keys: Vec<String>,
    limit: usize,
    cx: &ExecCtx<'_>,
) -> Frame {
    let Some(first_key) = keys.first() else {
        return Frame::Integer(0);
    };

    // Fast path: all keys live on one shard — compute cardinality in-place.
    let first_idx = cx.engine.shard_for_key(first_key);
    if keys.iter().all(|k| cx.engine.shard_for_key(k) == first_idx) {
        let req = ShardRequest::SInterCard { keys, limit };
        return super::route_to_shard(cx, first_idx, req, |resp| match resp {
            ShardResponse::Integer(n) => Frame::Integer(n),
            other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        })
        .await;
    }

    // Cross-shard: intersect each shard's keys concurrently, then merge here.
    let replies = match super::per_shard(cx, SetOp::Inter, keys, |_, keys| ShardRequest::SInter {
        keys,
    })
    .await
    {
        Ok(r) => r,
        Err(frame) => return frame,
    };

    let mut sets: Vec<HashSet<String>> = Vec::with_capacity(replies.len());
    for resp in replies {
        match resp {
            ShardResponse::StringArray(members) => {
                if members.is_empty() {
                    return Frame::Integer(0);
                }
                sets.push(members.into_iter().collect());
            }
            other => return Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        }
    }

    // Start with the smallest set to minimize comparisons.
    sets.sort_unstable_by_key(HashSet::len);
    let Some((first, rest)) = sets.split_first() else {
        return Frame::Integer(0);
    };
    let mut count = 0usize;
    'outer: for member in first {
        for other in rest {
            if !other.contains(member.as_str()) {
                continue 'outer;
            }
        }
        count += 1;
        if limit > 0 && count >= limit {
            break;
        }
    }

    Frame::Integer(count as i64)
}
