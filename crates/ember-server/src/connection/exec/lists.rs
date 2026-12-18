//! Multi-key list command handlers (`LMOVE`, `LMPOP`).

use bytes::Bytes;
use ember_core::{ListSide, ShardRequest, ShardResponse};
use ember_protocol::Frame;

use super::ExecCtx;

fn list_side(left: bool) -> ListSide {
    if left {
        ListSide::Left
    } else {
        ListSide::Right
    }
}

pub(in crate::connection) async fn lmove(
    source: String,
    destination: String,
    src_left: bool,
    dst_left: bool,
    cx: &ExecCtx<'_>,
) -> Frame {
    let src_side = list_side(src_left);
    let dst_side = list_side(dst_left);
    let src_idx = cx.engine.shard_for_key(&source);
    let dst_idx = cx.engine.shard_for_key(&destination);
    if src_idx == dst_idx {
        // one shard moves the element atomically
        let req = ShardRequest::LMove {
            source,
            destination,
            src_side,
            dst_side,
        };
        return super::route_to_shard(cx, src_idx, req, super::resp_string_value).await;
    }

    // across shards: check the destination, pop, then push, and put the
    // element back if the push fails so a failed move changes nothing
    if let Err(frame) = super::check_type(cx, dst_idx, &destination, "list").await {
        return frame;
    }
    let pop = match src_side {
        ListSide::Left => ShardRequest::LPop {
            key: source.clone(),
        },
        ListSide::Right => ShardRequest::RPop {
            key: source.clone(),
        },
    };
    let value = match super::route_to_shard(cx, src_idx, pop, super::resp_string_value).await {
        Frame::Bulk(value) => value,
        other => return other,
    };
    let push = |key: String, side: ListSide| {
        let values = vec![value.clone()];
        match side {
            ListSide::Left => ShardRequest::LPush { key, values },
            ListSide::Right => ShardRequest::RPush { key, values },
        }
    };
    let pushed = super::route_to_shard(cx, dst_idx, push(destination, dst_side), |_| {
        Frame::Bulk(value.clone())
    })
    .await;
    if matches!(pushed, Frame::Error(_)) {
        let _ = cx
            .engine
            .send_to_shard(src_idx, push(source, src_side))
            .await;
    }
    pushed
}

pub(in crate::connection) async fn lmpop(
    keys: Vec<String>,
    left: bool,
    count: usize,
    cx: &ExecCtx<'_>,
) -> Frame {
    let side = list_side(left);
    for key in &keys {
        let idx = cx.engine.shard_for_key(key);
        let req = ShardRequest::LmpopSingle {
            key: key.clone(),
            side,
            count,
        };
        match cx.engine.send_to_shard(idx, req).await {
            Ok(ShardResponse::Array(items)) if !items.is_empty() => {
                let elems = Frame::Array(items.into_iter().map(Frame::Bulk).collect());
                return Frame::Array(vec![Frame::Bulk(Bytes::from(key.clone())), elems]);
            }
            Ok(ShardResponse::Array(_)) | Ok(ShardResponse::Value(None)) => continue,
            Ok(ShardResponse::WrongType) => return super::wrongtype_error(),
            Ok(ShardResponse::Err(msg)) => return Frame::Error(msg),
            Ok(other) => return Frame::Error(format!("ERR unexpected shard response: {other:?}")),
            Err(e) => return Frame::Error(format!("ERR {e}")),
        }
    }
    Frame::Null
}

/// Blocking list ops are handled by `handle_blocking_pop_cmd` in the main loop;
/// reaching here means they were queued inside a transaction.
pub(in crate::connection) fn blocking_in_tx() -> Frame {
    Frame::Error("ERR blocking commands are not allowed inside transactions".into())
}
