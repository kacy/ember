//! Shared execution context and helpers for multi-key/broadcast command handlers.

use bytes::Bytes;
use ember_core::{BroadcastError, Engine, ShardRequest, ShardResponse, Value};
use ember_protocol::Frame;

use crate::pubsub::PubSubManager;
use crate::server::ServerContext;
use crate::session::Session;
use crate::slowlog::SlowLog;

pub(super) mod cluster;
pub(super) mod hyperloglog;
pub(super) mod keyspace;
pub(super) mod lists;
#[cfg(feature = "protobuf")]
pub(super) mod protobuf;
pub(super) mod server;
pub(super) mod sets;
pub(super) mod sorted_sets;
pub(super) mod strings;

/// Shared execution context passed to command handlers.
///
/// Bundles the borrowed server dependencies: engine for shard routing,
/// server context for config/cluster state, pub/sub manager for
/// notifications, and slow log.
#[derive(Clone, Copy)]
pub(crate) struct ExecCtx<'a> {
    pub engine: &'a Engine,
    pub ctx: &'a ServerContext,
    pub pubsub: &'a PubSubManager,
    pub slow_log: &'a SlowLog,
    #[cfg_attr(not(feature = "protobuf"), allow(dead_code))]
    pub session: &'a Session,
}

impl ExecCtx<'_> {
    /// Emits keyspace/keyevent notifications for a successful write command.
    ///
    /// No-op when `notify-keyspace-events` is `""` / zero (the common case).
    /// A single atomic load guards the allocation path.
    #[inline]
    pub fn notify_write(&self, event_flag: u32, event: &str, key: &str) {
        let flags = self
            .ctx
            .keyspace_event_flags
            .load(std::sync::atomic::Ordering::Relaxed);
        if flags != 0 {
            crate::keyspace_notifications::notify_keyspace_event(
                flags,
                event_flag,
                event,
                key,
                self.pubsub,
            );
        }
    }
}

/// Fans out a boolean-result command across shards for multiple keys
/// and returns the count of `true` results as an integer frame.
pub(in crate::connection) async fn multi_key_bool<F>(
    engine: &Engine,
    keys: &[String],
    make_req: F,
) -> Frame
where
    F: Fn(String) -> ShardRequest,
{
    match engine.route_multi(keys, make_req).await {
        Ok(responses) => {
            let count = responses
                .iter()
                .filter(|r| matches!(r, ShardResponse::Bool(true)))
                .count();
            Frame::Integer(count as i64)
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

/// Returns the standard WRONGTYPE error frame.
#[inline]
pub(in crate::connection) fn wrongtype_error() -> Frame {
    Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
}

/// Returns the standard OOM error frame.
#[inline]
pub(in crate::connection) fn oom_error() -> Frame {
    Frame::Error("OOM command not allowed when used memory > 'maxmemory'".into())
}

/// Broadcasts `make_req` to all shards and sums all `ShardResponse::Len` replies.
pub(in crate::connection) async fn broadcast_sum_len(
    cx: &ExecCtx<'_>,
    make_req: impl Fn() -> ShardRequest,
) -> Frame {
    match cx.engine.broadcast(make_req).await {
        Ok(responses) => {
            let total: usize = responses
                .iter()
                .map(|r| match r {
                    ShardResponse::Len(n) => *n,
                    _ => 0,
                })
                .sum();
            Frame::Integer(total as i64)
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

/// Converts a failed `Engine::broadcast_ok` into a RESP error frame.
pub(in crate::connection) fn broadcast_error(e: BroadcastError) -> Frame {
    match e {
        BroadcastError::Shard(e) => Frame::Error(format!("ERR {e}")),
        BroadcastError::Command(msg) => Frame::Error(msg),
        BroadcastError::OutOfMemory => oom_error(),
        BroadcastError::WrongType => wrongtype_error(),
    }
}

/// Routes a single request to its owning shard and maps the response.
///
/// Handles WrongType, OutOfMemory, Err, and channel errors uniformly.
pub(in crate::connection) async fn route_to_shard<F>(
    cx: &ExecCtx<'_>,
    shard_idx: usize,
    req: ShardRequest,
    map_ok: F,
) -> Frame
where
    F: FnOnce(ShardResponse) -> Frame,
{
    match cx.engine.send_to_shard(shard_idx, req).await {
        Ok(ShardResponse::WrongType) => wrongtype_error(),
        Ok(ShardResponse::OutOfMemory) => oom_error(),
        Ok(ShardResponse::Err(msg)) => Frame::Error(msg),
        Ok(resp) => map_ok(resp),
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

/// Maps `Value(Some(String(data)))` → `Bulk`, `Value(None)` → `Null`.
pub(in crate::connection) fn resp_string_value(resp: ShardResponse) -> Frame {
    match resp {
        ShardResponse::Value(Some(Value::String(data))) => Frame::Bulk(data),
        ShardResponse::Value(None) => Frame::Null,
        other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
    }
}

/// Cursor-based multi-shard scan shared by `SCAN`, `PROTO.SCAN`, and `PROTO.FIND`.
///
/// Cursor encoding: `(shard_id << 48) | position_within_shard` (16 bits for
/// shard index, 48 bits for within-shard position; `0` means start/done).
pub(in crate::connection) async fn shard_scan<F>(
    cursor: u64,
    count: Option<usize>,
    cx: &ExecCtx<'_>,
    make_req: F,
) -> Frame
where
    F: FnMut(u64, usize) -> ShardRequest,
{
    shard_scan_filtered(cursor, count, cx, make_req, |_| true).await
}

/// Like [`shard_scan`], filtering returned keys through `allow_key` (e.g., to
/// enforce per-tenant ACL key patterns on `PROTO.SCAN` / `PROTO.FIND`).
pub(in crate::connection) async fn shard_scan_filtered<F, P>(
    cursor: u64,
    count: Option<usize>,
    cx: &ExecCtx<'_>,
    mut make_req: F,
    mut allow_key: P,
) -> Frame
where
    F: FnMut(u64, usize) -> ShardRequest,
    P: FnMut(&str) -> bool,
{
    let shard_count = cx.engine.shard_count();
    let count = count.unwrap_or(10);

    let (mut current_shard, mut current_pos) = if cursor == 0 {
        (0usize, 0u64)
    } else {
        let shard_id = (cursor >> 48) as usize;
        let position = cursor & 0xFFFF_FFFF_FFFF;
        if shard_id >= shard_count {
            return Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"0")),
                Frame::Array(vec![]),
            ]);
        }
        (shard_id, position)
    };

    let mut all_keys = Vec::new();
    while all_keys.len() < count && current_shard < shard_count {
        let req = make_req(current_pos, count.saturating_sub(all_keys.len()));
        match cx.engine.send_to_shard(current_shard, req).await {
            Ok(ShardResponse::Scan {
                cursor: next_pos,
                keys,
            }) => {
                all_keys.extend(keys.into_iter().filter(|k| allow_key(k)));
                if next_pos == 0 {
                    current_shard += 1;
                    current_pos = 0;
                } else {
                    current_pos = next_pos;
                    break;
                }
            }
            Ok(ShardResponse::Err(msg)) => return Frame::Error(msg),
            Ok(other) => {
                return Frame::Error(format!("ERR unexpected shard response: {other:?}"));
            }
            Err(e) => return Frame::Error(format!("ERR {e}")),
        }
    }

    let next_cursor = if current_shard >= shard_count {
        0
    } else {
        ((current_shard as u64) << 48) | current_pos
    };

    Frame::Array(vec![
        Frame::Bulk(Bytes::from(next_cursor.to_string())),
        Frame::Array(
            all_keys
                .into_iter()
                .map(|k| Frame::Bulk(Bytes::from(k)))
                .collect(),
        ),
    ])
}

/// A set operation over several keys, for SUNION/SINTER/SDIFF and the
/// sorted-set equivalents.
#[derive(Clone, Copy)]
pub(in crate::connection) enum SetOp {
    Union,
    Inter,
    Diff,
}

impl SetOp {
    /// What the shard holding the group of keys at position `group` runs.
    /// A difference subtracts everything outside the first key's group, so
    /// the other groups only need the union of their keys.
    fn for_group(self, group: usize) -> SetOp {
        match self {
            SetOp::Diff if group > 0 => SetOp::Union,
            op => op,
        }
    }
}

/// Splits `keys` by shard. Groups follow the order in which their shards
/// first appear, so the first group holds `keys[0]`.
pub(super) fn group_by_shard(engine: &Engine, keys: Vec<String>) -> Vec<(usize, Vec<String>)> {
    let mut groups: Vec<(usize, Vec<String>)> = Vec::new();
    for key in keys {
        let idx = engine.shard_for_key(&key);
        match groups.iter_mut().find(|(i, _)| *i == idx) {
            Some((_, group)) => group.push(key),
            None => groups.push((idx, vec![key])),
        }
    }
    groups
}

/// Runs `op` over `keys` split by shard: each shard applies the operation
/// to its own keys through `make_req`, and the replies come back in group
/// order. With every key on one shard this is a single request.
pub(in crate::connection) async fn per_shard(
    cx: &ExecCtx<'_>,
    op: SetOp,
    keys: Vec<String>,
    make_req: impl Fn(SetOp, Vec<String>) -> ShardRequest,
) -> Result<Vec<ShardResponse>, Frame> {
    let mut pending = Vec::new();
    for (group, (idx, keys)) in group_by_shard(cx.engine, keys).into_iter().enumerate() {
        let req = make_req(op.for_group(group), keys);
        let rx = cx
            .engine
            .dispatch_to_shard(idx, req)
            .await
            .map_err(|e| Frame::Error(format!("ERR {e}")))?;
        pending.push(rx);
    }
    let mut replies = Vec::with_capacity(pending.len());
    for rx in pending {
        match rx.await {
            Ok(ShardResponse::WrongType) => return Err(wrongtype_error()),
            Ok(resp) => replies.push(resp),
            Err(_) => return Err(Frame::Error("ERR shard unavailable".into())),
        }
    }
    Ok(replies)
}

/// Replaces `dest` with the result of a multi-key command: deletes it, then
/// sends `write` to create the new value. `write` is `None` for an empty
/// result, which leaves `dest` deleted. Replies with `count`.
pub(in crate::connection) async fn store_result(
    cx: &ExecCtx<'_>,
    dest: &str,
    write: Option<ShardRequest>,
    count: usize,
) -> Frame {
    let idx = cx.engine.shard_for_key(dest);
    let del = ShardRequest::Del {
        key: dest.to_owned(),
    };
    if let Err(e) = cx.engine.send_to_shard(idx, del).await {
        return Frame::Error(format!("ERR {e}"));
    }
    match write {
        Some(req) => route_to_shard(cx, idx, req, |_| Frame::Integer(count as i64)).await,
        None => Frame::Integer(count as i64),
    }
}

/// Checks that `key` on shard `idx` is missing or holds `kind` (a TYPE
/// name such as "list"), so a cross-shard move can tell before it takes
/// anything from the source whether the destination write can succeed.
pub(in crate::connection) async fn check_type(
    cx: &ExecCtx<'_>,
    idx: usize,
    key: &str,
    kind: &str,
) -> Result<(), Frame> {
    let req = ShardRequest::Type {
        key: key.to_owned(),
    };
    match cx.engine.send_to_shard(idx, req).await {
        Ok(ShardResponse::TypeName(name)) if name == "none" || name == kind => Ok(()),
        Ok(ShardResponse::TypeName(_)) => Err(wrongtype_error()),
        Ok(other) => Err(Frame::Error(format!(
            "ERR unexpected shard response: {other:?}"
        ))),
        Err(e) => Err(Frame::Error(format!("ERR {e}"))),
    }
}

/// Converts a scored array into RESP frames, optionally interleaving scores.
pub(in crate::connection) fn scored_to_frame(
    items: Vec<(String, f64)>,
    with_scores: bool,
) -> Frame {
    let mut frames = Vec::with_capacity(items.len() * if with_scores { 2 } else { 1 });
    for (member, score) in items {
        frames.push(Frame::Bulk(Bytes::from(member)));
        if with_scores {
            frames.push(Frame::Bulk(Bytes::from(score.to_string())));
        }
    }
    Frame::Array(frames)
}
