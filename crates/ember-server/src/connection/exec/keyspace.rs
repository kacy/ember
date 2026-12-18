//! Multi-key and broadcast keyspace handlers (`DEL`, `UNLINK`, `EXISTS`, `TOUCH`, `KEYS`, `SCAN`, `RANDOMKEY`, `SORT ... STORE`).

use std::sync::atomic::Ordering;

use bytes::Bytes;
use ember_core::{ShardRequest, ShardResponse};
use ember_protocol::Frame;

use crate::keyspace_notifications::{notify_keyspace_event, FLAG_G};

use super::ExecCtx;

async fn delete_keys<F>(
    keys: Vec<String>,
    event: &'static str,
    make_req: F,
    cx: &ExecCtx<'_>,
) -> Frame
where
    F: Fn(String) -> ShardRequest,
{
    match cx.engine.route_multi(&keys, make_req).await {
        Ok(responses) => {
            let flags = cx.ctx.keyspace_event_flags.load(Ordering::Relaxed);
            let mut count = 0i64;
            for (key, resp) in keys.iter().zip(&responses) {
                match resp {
                    ShardResponse::Bool(true) => {
                        count += 1;
                        if flags != 0 {
                            notify_keyspace_event(flags, FLAG_G, event, key, cx.pubsub);
                        }
                    }
                    ShardResponse::Err(msg) => return Frame::Error(msg.clone()),
                    _ => {}
                }
            }
            Frame::Integer(count)
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn del(keys: Vec<String>, cx: &ExecCtx<'_>) -> Frame {
    delete_keys(keys, "del", |key| ShardRequest::Del { key }, cx).await
}

pub(in crate::connection) async fn unlink(keys: Vec<String>, cx: &ExecCtx<'_>) -> Frame {
    delete_keys(keys, "unlink", |key| ShardRequest::Unlink { key }, cx).await
}

pub(in crate::connection) async fn exists(keys: Vec<String>, cx: &ExecCtx<'_>) -> Frame {
    super::multi_key_bool(cx.engine, &keys, |key| ShardRequest::Exists { key }).await
}

pub(in crate::connection) async fn touch(keys: Vec<String>, cx: &ExecCtx<'_>) -> Frame {
    super::multi_key_bool(cx.engine, &keys, |key| ShardRequest::Touch { key }).await
}

pub(in crate::connection) async fn keys(pattern: String, cx: &ExecCtx<'_>) -> Frame {
    match cx
        .engine
        .broadcast(|| ShardRequest::Keys {
            pattern: pattern.clone(),
        })
        .await
    {
        Ok(responses) => {
            let mut all_keys = Vec::new();
            for r in responses {
                if let ShardResponse::StringArray(ks) = r {
                    all_keys.extend(ks);
                }
            }
            Frame::Array(
                all_keys
                    .into_iter()
                    .map(|k| Frame::Bulk(Bytes::from(k)))
                    .collect(),
            )
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

pub(in crate::connection) async fn scan(
    cursor: u64,
    pattern: Option<String>,
    count: Option<usize>,
    cx: &ExecCtx<'_>,
) -> Frame {
    super::shard_scan(cursor, count, cx, |pos, rem| ShardRequest::Scan {
        cursor: pos,
        count: rem,
        pattern: pattern.clone(),
    })
    .await
}

pub(in crate::connection) async fn randomkey(cx: &ExecCtx<'_>) -> Frame {
    match cx.engine.broadcast(|| ShardRequest::RandomKey).await {
        Ok(responses) => {
            let ks: Vec<String> = responses
                .into_iter()
                .filter_map(|r| match r {
                    ShardResponse::OptionalString(k) => k,
                    _ => None,
                })
                .collect();
            use rand::seq::IndexedRandom;
            let mut rng = rand::rng();
            match ks.choose(&mut rng) {
                Some(k) => Frame::Bulk(Bytes::from(k.to_owned())),
                None => Frame::Null,
            }
        }
        Err(e) => Frame::Error(format!("ERR {e}")),
    }
}

/// SORT ... STORE: sorts on the source key's shard, then replaces `dest`
/// with the result as a list. Returns the number of stored elements.
pub(in crate::connection) async fn sort_store(
    key: String,
    desc: bool,
    alpha: bool,
    limit: Option<(i64, i64)>,
    dest: String,
    cx: &ExecCtx<'_>,
) -> Frame {
    let src_idx = cx.engine.shard_for_key(&key);
    let sort = ShardRequest::Sort {
        key,
        desc,
        alpha,
        limit,
    };
    let items = match cx.engine.send_to_shard(src_idx, sort).await {
        Ok(ShardResponse::Array(items)) => items,
        Ok(ShardResponse::WrongType) => return super::wrongtype_error(),
        Ok(ShardResponse::Err(msg)) => return Frame::Error(msg),
        Ok(other) => return Frame::Error(format!("ERR unexpected shard response: {other:?}")),
        Err(e) => return Frame::Error(format!("ERR {e}")),
    };

    let count = items.len();
    let push = (!items.is_empty()).then(|| ShardRequest::RPush {
        key: dest.clone(),
        values: items,
    });
    super::store_result(cx, &dest, push, count).await
}
