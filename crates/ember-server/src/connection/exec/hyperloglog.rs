//! Multi-key HyperLogLog command handlers (`PFCOUNT`, `PFMERGE`).
//!
//! Single-key `PFCOUNT` and `PFADD` are routed directly to the owning shard
//! in `route.rs`. Multi-key `PFCOUNT` and `PFMERGE` run here with a fast path
//! when all keys share a shard and a concurrent scatter-gather merge when keys
//! span multiple shards.

use ember_core::{HyperLogLog, ShardRequest, ShardResponse, Value};
use ember_protocol::Frame;

use super::ExecCtx;

/// `PFCOUNT key [key ...]`. Single-shard multi-key runs in-place on one shard;
/// cross-shard fans out one `PfMergeRead` per involved shard and merges locally.
pub(in crate::connection) async fn pfcount(keys: Vec<String>, cx: &ExecCtx<'_>) -> Frame {
    let Some(first_key) = keys.first() else {
        return Frame::Integer(0);
    };

    let first_idx = cx.engine.shard_for_key(first_key);
    if keys.iter().all(|k| cx.engine.shard_for_key(k) == first_idx) {
        let req = ShardRequest::PfCountMulti { keys };
        return super::route_to_shard(cx, first_idx, req, |resp| match resp {
            ShardResponse::Integer(n) => Frame::Integer(n),
            other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        })
        .await;
    }

    let merged = match gather_merged_hll(keys, cx).await {
        Ok(hll) => hll,
        Err(frame) => return frame,
    };
    let count = merged.map_or(0, |hll| hll.count().min(i64::MAX as u64) as i64);
    Frame::Integer(count)
}

/// `PFMERGE destkey [sourcekey ...]`.
///
/// When `dest` and all `sources` hash to the same shard (including the 0-source
/// case), executes atomically in a single shard request. When keys span shards,
/// gathers and merges all source HyperLogLogs across shards, then atomically
/// merges the combined registers into `dest` on `dest`'s shard (which also logs
/// `AofRecord::PfSetRegisters` for faithful crash recovery and replication).
pub(in crate::connection) async fn pfmerge(
    dest: String,
    sources: Vec<String>,
    cx: &ExecCtx<'_>,
) -> Frame {
    let dest_idx = cx.engine.shard_for_key(&dest);
    if sources
        .iter()
        .all(|k| cx.engine.shard_for_key(k) == dest_idx)
    {
        let req = ShardRequest::PfMerge { dest, sources };
        return super::route_to_shard(cx, dest_idx, req, |resp| match resp {
            ShardResponse::Ok => Frame::Simple("OK".into()),
            other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        })
        .await;
    }

    let merged_sources = match gather_merged_hll(sources, cx).await {
        Ok(Some(hll)) => hll,
        Ok(None) => HyperLogLog::new(),
        Err(frame) => return frame,
    };

    let req = ShardRequest::PfMergeRegisters {
        key: dest,
        registers: merged_sources.to_dense_bytes(),
    };
    super::route_to_shard(cx, dest_idx, req, |resp| match resp {
        ShardResponse::Ok => Frame::Simple("OK".into()),
        other => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
    })
    .await
}

/// Fans out one `PfMergeRead` per involved shard, verifies every key is either
/// missing or a HyperLogLog (`WRONGTYPE` on any mismatch), and returns the
/// combined HyperLogLog (or `Ok(None)` if none of the keys existed).
async fn gather_merged_hll(
    keys: Vec<String>,
    cx: &ExecCtx<'_>,
) -> Result<Option<HyperLogLog>, Frame> {
    let groups = super::group_by_shard(cx.engine, keys);
    let mut pending = Vec::with_capacity(groups.len());
    for (shard_idx, shard_keys) in groups {
        let rx = cx
            .engine
            .dispatch_to_shard(shard_idx, ShardRequest::PfMergeRead { keys: shard_keys })
            .await
            .map_err(|e| Frame::Error(format!("ERR {e}")))?;
        pending.push(rx);
    }

    let mut acc: Option<HyperLogLog> = None;
    for rx in pending {
        match rx.await {
            Ok(ShardResponse::Value(Some(Value::HyperLogLog(hll)))) => match acc {
                Some(ref mut existing) => {
                    existing.merge(&hll);
                }
                None => acc = Some(*hll),
            },
            Ok(ShardResponse::Value(None)) => {}
            Ok(ShardResponse::WrongType) => return Err(super::wrongtype_error()),
            Ok(ShardResponse::OutOfMemory) => return Err(super::oom_error()),
            Ok(ShardResponse::Err(msg)) => return Err(Frame::Error(msg)),
            Ok(other) => {
                return Err(Frame::Error(format!(
                    "ERR unexpected shard response: {other:?}"
                )));
            }
            Err(_) => return Err(Frame::Error("ERR shard unavailable".into())),
        }
    }
    Ok(acc)
}
