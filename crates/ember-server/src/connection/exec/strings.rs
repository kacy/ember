//! Multi-key string and bitmap command handlers (`BITOP`, `MGET`, `MSET`, `MSETNX`).

use std::collections::HashMap;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use ember_core::{SetCondition, ShardRequest, ShardResponse, Value};
use ember_protocol::{command::BitOpKind, Frame};

use crate::keyspace_notifications::{notify_keyspace_event, FLAG_DOLLAR};

use super::ExecCtx;

/// Maximum number of source keys accepted by a single `BITOP` command.
const MAX_BITOP_KEYS: usize = 4096;

pub(in crate::connection) async fn bitop(
    op: BitOpKind,
    dest: String,
    keys: Vec<String>,
    cx: &ExecCtx<'_>,
) -> Frame {
    if keys.len() > MAX_BITOP_KEYS {
        return Frame::Error(format!(
            "ERR too many keys for BITOP ({}, max {MAX_BITOP_KEYS})",
            keys.len()
        ));
    }
    if matches!(op, BitOpKind::Not) && keys.len() != 1 {
        return Frame::Error("ERR BITOP NOT must be called with a single source key".into());
    }

    // Read source keys from their respective shards, then compute the
    // bitwise result here and write it to dest's shard.
    let responses = match cx
        .engine
        .route_multi(&keys, |k| ShardRequest::Get { key: k })
        .await
    {
        Ok(r) => r,
        Err(e) => return Frame::Error(format!("ERR {e}")),
    };

    let mut sources: Vec<Bytes> = Vec::with_capacity(responses.len());
    for r in responses {
        match r {
            ShardResponse::Value(Some(Value::String(b))) => sources.push(b),
            ShardResponse::WrongType => return super::wrongtype_error(),
            _ => sources.push(Bytes::new()),
        }
    }

    let result_len = sources.iter().map(|s| s.len()).max().unwrap_or(0);
    if result_len > cx.ctx.limits.max_value_len {
        return Frame::Error(format!(
            "ERR BITOP result length {result_len} exceeds limit of {} bytes",
            cx.ctx.limits.max_value_len
        ));
    }
    let mut result = vec![0u8; result_len];
    match op {
        BitOpKind::Not => {
            let src = sources.first().map(|b| b.as_ref()).unwrap_or(&[]);
            for (i, b) in result.iter_mut().enumerate() {
                *b = if i < src.len() { !src[i] } else { 0xFF };
            }
        }
        BitOpKind::And => {
            if let Some(first) = sources.first() {
                for (i, b) in result.iter_mut().enumerate() {
                    *b = if i < first.len() { first[i] } else { 0 };
                }
            }
            for src in sources.iter().skip(1) {
                for (i, b) in result.iter_mut().enumerate() {
                    *b &= if i < src.len() { src[i] } else { 0 };
                }
            }
        }
        BitOpKind::Or => {
            for src in &sources {
                for (i, b) in result.iter_mut().enumerate() {
                    if i < src.len() {
                        *b |= src[i];
                    }
                }
            }
        }
        BitOpKind::Xor => {
            for src in &sources {
                for (i, b) in result.iter_mut().enumerate() {
                    if i < src.len() {
                        *b ^= src[i];
                    }
                }
            }
        }
    }

    let dest_idx = cx.engine.shard_for_key(&dest);
    // an empty result deletes dest, as in Redis, rather than storing ""
    let req = if result.is_empty() {
        ShardRequest::Del { key: dest }
    } else {
        ShardRequest::Set {
            key: dest,
            value: Bytes::from(result),
            expire: None,
            condition: SetCondition::Always,
        }
    };
    match cx.engine.send_to_shard(dest_idx, req).await {
        Ok(ShardResponse::Ok | ShardResponse::Value(_) | ShardResponse::Bool(_)) => {
            Frame::Integer(result_len as i64)
        }
        Ok(ShardResponse::OutOfMemory) => super::oom_error(),
        Ok(ShardResponse::Err(msg)) => Frame::Error(msg),
        Ok(other) => Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn mget(keys: Vec<String>, cx: &ExecCtx<'_>) -> Frame {
    match cx
        .engine
        .route_multi(&keys, |k| ShardRequest::Get { key: k })
        .await
    {
        Ok(responses) => {
            let max_reply = cx.ctx.limits.max_command_memory;
            let mut total_bytes = 0usize;
            let mut frames = Vec::with_capacity(responses.len().min(65_536));
            for r in responses {
                match r {
                    ShardResponse::Value(Some(Value::String(data))) => {
                        total_bytes = total_bytes.saturating_add(data.len()).saturating_add(16);
                        if total_bytes > max_reply {
                            return Frame::Error("ERR reply exceeds maximum allowed size".into());
                        }
                        frames.push(Frame::Bulk(data));
                    }
                    // MGET on missing or wrong-type keys returns null per Redis behavior
                    _ => {
                        total_bytes = total_bytes.saturating_add(3);
                        if total_bytes > max_reply {
                            return Frame::Error("ERR reply exceeds maximum allowed size".into());
                        }
                        frames.push(Frame::Null);
                    }
                }
            }
            Frame::Array(frames)
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn mset(pairs: Vec<(String, Bytes)>, cx: &ExecCtx<'_>) -> Frame {
    // Fan out individual SET requests — MSET always succeeds (or OOMs).
    // A HashMap keeps the last value for duplicate keys (Redis last-write-wins).
    let keys: Vec<String> = pairs.iter().map(|(k, _)| k.clone()).collect();
    let values: HashMap<String, Bytes> = pairs.into_iter().collect();

    match cx
        .engine
        .route_multi(&keys, |k| {
            let value = values.get(&k).cloned().unwrap_or_default();
            ShardRequest::Set {
                key: k,
                value,
                expire: None,
                condition: SetCondition::Always,
            }
        })
        .await
    {
        Ok(responses) => {
            for r in &responses {
                match r {
                    ShardResponse::OutOfMemory => return super::oom_error(),
                    ShardResponse::Err(msg) => return Frame::Error(msg.clone()),
                    _ => {}
                }
            }
            let flags = cx.ctx.keyspace_event_flags.load(Ordering::Relaxed);
            if flags != 0 {
                for key in &keys {
                    notify_keyspace_event(flags, FLAG_DOLLAR, "set", key, cx.pubsub);
                }
            }
            Frame::Simple("OK".into())
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn msetnx(pairs: Vec<(String, Bytes)>, cx: &ExecCtx<'_>) -> Frame {
    if pairs.is_empty() {
        return Frame::Error("ERR wrong number of arguments for 'MSETNX' command".into());
    }

    let keys: Vec<String> = pairs.iter().map(|(k, _)| k.clone()).collect();

    // phase 1: check existence across shards
    let exists_responses = match cx
        .engine
        .route_multi(&keys, |k| ShardRequest::Exists { key: k })
        .await
    {
        Ok(r) => r,
        Err(e) => return Frame::Error(format!("ERR {e}")),
    };

    if exists_responses
        .iter()
        .any(|r| matches!(r, ShardResponse::Bool(true)))
    {
        return Frame::Integer(0);
    }

    // phase 2: write all pairs
    let values: HashMap<String, Bytes> = pairs.into_iter().collect();
    match cx
        .engine
        .route_multi(&keys, |k| {
            let value = values.get(&k).cloned().unwrap_or_default();
            ShardRequest::Set {
                key: k,
                value,
                expire: None,
                condition: SetCondition::Always,
            }
        })
        .await
    {
        Ok(responses) => {
            for r in &responses {
                match r {
                    ShardResponse::OutOfMemory => return super::oom_error(),
                    ShardResponse::Err(msg) => return Frame::Error(msg.clone()),
                    _ => {}
                }
            }
            let flags = cx.ctx.keyspace_event_flags.load(Ordering::Relaxed);
            if flags != 0 {
                for key in &keys {
                    notify_keyspace_event(flags, FLAG_DOLLAR, "set", key, cx.pubsub);
                }
            }
            Frame::Integer(1)
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}
