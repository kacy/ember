//! Server management command handlers (`INFO`, `CONFIG`, `BGSAVE`, `FLUSHDB`, `WAIT`, `SLOWLOG`, etc.).

use std::fmt::Write as _;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ember_core::{Engine, ShardRequest, ShardResponse};
use ember_protocol::command::ClientKillTarget;
use ember_protocol::Frame;
use tracing::warn;

use crate::process_stats::{get_rss_bytes, human_bytes};
use crate::server::{BgOpGuard, BgOpKind, ServerContext};

use super::{broadcast_error, ExecCtx};

/// Maximum duration a `WAIT` command may block (300 seconds), including when
/// the client passes `timeout_ms = 0`.
const MAX_WAIT_TIMEOUT_MS: u64 = 300_000;

pub(in crate::connection) async fn dbsize(cx: &ExecCtx<'_>) -> Frame {
    match cx.engine.broadcast(|| ShardRequest::DbSize).await {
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

pub(in crate::connection) async fn info(cx: &ExecCtx<'_>, section: Option<&str>) -> Frame {
    render_info(cx.engine, cx.ctx, section).await
}

pub(in crate::connection) fn config_get(pattern: String, cx: &ExecCtx<'_>) -> Frame {
    let pairs = cx.ctx.config.get_matching(&pattern);
    let mut frames = Vec::with_capacity(pairs.len() * 2);
    for (key, value) in pairs {
        frames.push(Frame::Bulk(Bytes::from(key)));
        frames.push(Frame::Bulk(Bytes::from(value)));
    }
    Frame::Array(frames)
}

/// Handles CONFIG SET: stores the value, then applies it to the running server.
pub(in crate::connection) async fn config_set(param: &str, value: &str, cx: &ExecCtx<'_>) -> Frame {
    // each shard enforces its share of maxmemory, and a share of 0 bytes
    // would refuse every write
    if param.eq_ignore_ascii_case("maxmemory") {
        if let Ok(total) = crate::config::parse_byte_size(value) {
            if total > 0 && crate::config::per_shard_memory(total, cx.engine.shard_count()) == 0 {
                return Frame::Error(format!(
                    "ERR maxmemory {value} is less than one byte per shard ({} shards)",
                    cx.engine.shard_count()
                ));
            }
        }
    }
    if let Err(e) = cx.ctx.config.set(param, value) {
        return Frame::Error(e);
    }
    // `set` has already validated the value, so these parses succeed
    match param.to_ascii_lowercase().as_str() {
        "slowlog-log-slower-than" => {
            if let Ok(us) = value.parse() {
                cx.slow_log.update_threshold(us);
            }
        }
        "slowlog-max-len" => {
            if let Ok(len) = value.parse() {
                cx.slow_log.update_max_len(len);
            }
        }
        "maxmemory" | "maxmemory-policy" => {
            let limit = cx.ctx.config.memory_limit();
            let policy = cx.ctx.config.eviction_policy();
            // each shard enforces its share of the total, as at startup
            let per_shard =
                limit.map(|total| crate::config::per_shard_memory(total, cx.engine.shard_count()));
            // the value is already stored, so a failed broadcast is not fatal
            let _ = cx
                .engine
                .broadcast(move || ShardRequest::UpdateMemoryConfig {
                    max_memory: per_shard,
                    eviction_policy: policy,
                })
                .await;
            cx.ctx
                .max_memory_limit
                .store(limit.unwrap_or(0) as u64, Ordering::Relaxed);
        }
        "notify-keyspace-events" => {
            let flags = crate::keyspace_notifications::parse_keyspace_event_flags(value);
            cx.ctx.keyspace_event_flags.store(flags, Ordering::Relaxed);
        }
        _ => {}
    }
    Frame::Simple("OK".into())
}

pub(in crate::connection) async fn config_rewrite(cx: &ExecCtx<'_>) -> Frame {
    let Some(path) = cx.ctx.config_path.clone() else {
        return Frame::Error("ERR The server is running without a config file".into());
    };
    let registry = cx.ctx.config.clone();
    // Offload synchronous file I/O + fsync so it never stalls the worker's shard.
    // `rewrite` reads live params after acquiring the rewrite mutex so concurrent
    // CONFIG SET + CONFIG REWRITE cannot overwrite newer config with stale values.
    match tokio::task::spawn_blocking(move || registry.rewrite(&path)).await {
        Ok(Ok(())) => Frame::Simple("OK".into()),
        Ok(Err(e)) => Frame::Error(e),
        Err(e) => Frame::Error(format!("ERR CONFIG REWRITE task failed: {e}")),
    }
}

pub(in crate::connection) async fn acl_save(cx: &ExecCtx<'_>) -> Frame {
    let Some(path) = cx.ctx.acl_path.clone() else {
        return Frame::Error(
            "ERR This Ember instance is not configured to use an ACL file. Please configure --aclfile."
                .into(),
        );
    };
    let acl = Arc::clone(&cx.ctx.acl);
    match tokio::task::spawn_blocking(move || crate::acl::save_to_file(&acl, &path)).await {
        Ok(Ok(())) => Frame::Simple("OK".into()),
        Ok(Err(e)) => Frame::Error(e),
        Err(e) => Frame::Error(format!("ERR ACL SAVE task failed: {e}")),
    }
}

pub(in crate::connection) async fn acl_load(cx: &ExecCtx<'_>) -> Frame {
    let Some(path) = cx.ctx.acl_path.clone() else {
        return Frame::Error(
            "ERR This Ember instance is not configured to use an ACL file. Please configure --aclfile."
                .into(),
        );
    };
    let acl = Arc::clone(&cx.ctx.acl);
    match tokio::task::spawn_blocking(move || crate::acl::load_from_file(&acl, &path)).await {
        Ok(Ok(())) => Frame::Simple("OK".into()),
        Ok(Err(e)) => Frame::Error(e),
        Err(e) => Frame::Error(format!("ERR ACL LOAD task failed: {e}")),
    }
}

pub(in crate::connection) fn client_kill(
    target: ClientKillTarget,
    cx: &ExecCtx<'_>,
    caller_id: u64,
) -> Frame {
    match target {
        ClientKillTarget::Addr(addr) => {
            if cx.ctx.kill_client_by_addr(&addr) {
                Frame::Simple("OK".into())
            } else {
                Frame::Error("ERR No such client".into())
            }
        }
        ClientKillTarget::Filter {
            id,
            addr,
            client_type,
            skip_me,
        } => {
            let killed =
                cx.ctx
                    .kill_clients_filtered(caller_id, id, addr.as_deref(), client_type, skip_me);
            Frame::Integer(killed as i64)
        }
    }
}

pub(in crate::connection) async fn bgsave(cx: &ExecCtx<'_>) -> Frame {
    start_bg_persistence_op(cx, BgOpKind::BgSave).await
}

pub(in crate::connection) async fn bgrewriteaof(cx: &ExecCtx<'_>) -> Frame {
    start_bg_persistence_op(cx, BgOpKind::BgRewriteAof).await
}

/// Non-blocking coordinator for `BGSAVE` and `BGREWRITEAOF`.
///
/// Atomically claims the operation's in-progress flag (rejecting duplicate
/// invocations immediately), starts point-in-time background snapshots on all
/// shards without blocking on disk or encryption I/O, spawns a lightweight
/// completion task to record the outcome and release the flag, and returns the
/// Redis-compatible status reply immediately.
async fn start_bg_persistence_op(cx: &ExecCtx<'_>, kind: BgOpKind) -> Frame {
    if !cx.ctx.persistence_enabled {
        return Frame::Error("ERR persistence not configured".into());
    }

    let bg = &cx.ctx.bg_persistence;
    if !bg.try_claim(kind) {
        let msg = match kind {
            BgOpKind::BgSave => "ERR Background save already in progress",
            BgOpKind::BgRewriteAof => {
                "ERR Background append only file rewriting already in progress"
            }
        };
        return Frame::Error(msg.into());
    }

    let guard = BgOpGuard::new(Arc::clone(bg), kind);
    let ok_reply = match kind {
        BgOpKind::BgSave => Frame::Simple("Background saving started".into()),
        BgOpKind::BgRewriteAof => {
            Frame::Simple("Background append only file rewriting started".into())
        }
    };

    match Arc::clone(&bg.op_lock).try_lock_owned() {
        Ok(permit) => match cx.engine.start_background_snapshot().await {
            Ok(done_rxs) => {
                tokio::spawn(async move {
                    let res = Engine::wait_background_snapshots(done_rxs).await;
                    let ok = match &res {
                        Ok(()) => true,
                        Err(e) => {
                            warn!(?kind, "background persistence failed: {e}");
                            false
                        }
                    };
                    guard.bg.record_completion(kind, ok);
                    drop(permit);
                    guard.finish();
                });
                ok_reply
            }
            Err((err, started_rxs)) => {
                if started_rxs.is_empty() {
                    drop(permit);
                    guard.finish();
                } else {
                    tokio::spawn(async move {
                        let _ = Engine::wait_background_snapshots(started_rxs).await;
                        guard.bg.record_completion(kind, false);
                        drop(permit);
                        guard.finish();
                    });
                }
                broadcast_error(err)
            }
        },
        Err(_) => {
            // The complementary background operation (e.g. BGSAVE while BGREWRITEAOF
            // was requested) currently holds `op_lock`. Serialize cleanly behind it
            // so shards never collide on temp files, while returning immediately.
            // If server shutdown begins before `op_lock` is acquired, exit cleanly
            // without launching a brand-new save on shutting-down shards.
            let engine = cx.engine.clone();
            let mut shutdown = cx.ctx.shutdown.clone();
            tokio::spawn(async move {
                let permit = tokio::select! {
                    biased;
                    _ = crate::server::wait_shutdown(&mut shutdown) => {
                        guard.finish();
                        return;
                    }
                    permit = Arc::clone(&guard.bg.op_lock).lock_owned() => permit,
                };
                if *shutdown.borrow() {
                    drop(permit);
                    guard.finish();
                    return;
                }
                let res = match engine.start_background_snapshot().await {
                    Ok(done_rxs) => Engine::wait_background_snapshots(done_rxs).await,
                    Err((err, started_rxs)) => {
                        if !started_rxs.is_empty() {
                            let _ = Engine::wait_background_snapshots(started_rxs).await;
                        }
                        Err(err.to_string())
                    }
                };
                let ok = match &res {
                    Ok(()) => true,
                    Err(e) => {
                        warn!(?kind, "queued background persistence failed: {e}");
                        false
                    }
                };
                guard.bg.record_completion(kind, ok);
                drop(permit);
                guard.finish();
            });
            ok_reply
        }
    }
}

pub(in crate::connection) fn time() -> Frame {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Frame::Array(vec![
        Frame::Bulk(Bytes::from(dur.as_secs().to_string())),
        Frame::Bulk(Bytes::from(dur.subsec_micros().to_string())),
    ])
}

pub(in crate::connection) fn lastsave(cx: &ExecCtx<'_>) -> Frame {
    Frame::Integer(cx.ctx.bg_persistence.last_save_timestamp() as i64)
}

pub(in crate::connection) fn role(cx: &ExecCtx<'_>) -> Frame {
    if let Some(ref cluster) = cx.ctx.cluster {
        use ember_cluster::NodeRole;
        let info = cluster.replication_info();
        match info.role {
            NodeRole::Primary => Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"master")),
                Frame::Integer(0),
                Frame::Array(vec![]),
            ]),
            NodeRole::Replica => {
                let (host, port) = match info.primary_addr {
                    Some(addr) => (addr.ip().to_string(), i64::from(addr.port())),
                    None => (String::new(), 0),
                };
                Frame::Array(vec![
                    Frame::Bulk(Bytes::from_static(b"slave")),
                    Frame::Bulk(Bytes::from(host)),
                    Frame::Integer(port),
                    Frame::Bulk(Bytes::from_static(b"connected")),
                    Frame::Integer(0),
                ])
            }
        }
    } else {
        Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"master")),
            Frame::Integer(0),
            Frame::Array(vec![]),
        ])
    }
}

pub(in crate::connection) async fn flushdb(async_mode: bool, cx: &ExecCtx<'_>) -> Frame {
    let req = if async_mode {
        || ShardRequest::FlushDbAsync
    } else {
        || ShardRequest::FlushDb
    };
    match cx.engine.broadcast_ok(req).await {
        Ok(()) => Frame::Simple("OK".into()),
        Err(e) => broadcast_error(e),
    }
}

pub(in crate::connection) async fn flushall(async_mode: bool, cx: &ExecCtx<'_>) -> Frame {
    // Ember is single-database, so FLUSHALL is identical to FLUSHDB.
    flushdb(async_mode, cx).await
}

pub(in crate::connection) fn slowlog_get(count: Option<usize>, cx: &ExecCtx<'_>) -> Frame {
    let entries = cx.slow_log.get(count);
    let frames: Vec<Frame> = entries
        .into_iter()
        .map(|e| {
            let ts = e
                .timestamp
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            Frame::Array(vec![
                Frame::Integer(i64::try_from(e.id).unwrap_or(i64::MAX)),
                Frame::Integer(i64::try_from(ts).unwrap_or(i64::MAX)),
                Frame::Integer(i64::try_from(e.duration.as_micros()).unwrap_or(i64::MAX)),
                Frame::Array(vec![Frame::Bulk(Bytes::from(e.command))]),
            ])
        })
        .collect();
    Frame::Array(frames)
}

pub(in crate::connection) fn slowlog_len(cx: &ExecCtx<'_>) -> Frame {
    Frame::Integer(cx.slow_log.len() as i64)
}

pub(in crate::connection) fn slowlog_reset(cx: &ExecCtx<'_>) -> Frame {
    cx.slow_log.reset();
    Frame::Simple("OK".into())
}

/// Implements the WAIT command: blocks until `needed` replicas have
/// acknowledged all writes at or before the current primary offset,
/// or until `timeout_ms` milliseconds elapse (capped at [`MAX_WAIT_TIMEOUT_MS`],
/// including when `timeout_ms == 0`).
///
/// Returns the count of replicas that acknowledged in time as a RESP integer.
/// Returns immediately if no replicas are connected, all replicas disconnect,
/// or server shutdown begins.
pub(in crate::connection) async fn handle_wait(
    ctx: &ServerContext,
    engine: &Engine,
    numreplicas: u64,
    timeout_ms: u64,
) -> Frame {
    let needed = usize::try_from(numreplicas).unwrap_or(usize::MAX);
    let tracker = &ctx.replica_tracker;

    // fast path: no replicas connected
    if tracker.connected_count() == 0 {
        return Frame::Integer(0);
    }

    // every write this client has had a reply for is already counted in
    // the shards' offsets, so reaching them means those writes arrived
    let target = engine.replication_offsets();
    let deadline = wait_deadline(tokio::time::Instant::now(), timeout_ms);
    let shutdown = ctx.wait_shutdown();
    tokio::pin!(shutdown);

    loop {
        // Register the waiter BEFORE checking offsets and connected_count so a
        // concurrent replica ack or disconnect cannot slip between the check
        // and the await.
        let notified = tracker.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let count = tracker.count_caught_up(&target);
        if count >= needed || tracker.connected_count() == 0 {
            return Frame::Integer(count as i64);
        }

        tokio::select! {
            biased;
            _ = &mut shutdown => {
                return Frame::Integer(tracker.count_caught_up(&target) as i64);
            }
            res = tokio::time::timeout_at(deadline, notified) => {
                if res.is_err() {
                    return Frame::Integer(tracker.count_caught_up(&target) as i64);
                }
            }
        }
    }
}

/// Returns when a WAIT started at `now` gives up. Both `0` ("indefinite") and
/// values larger than [`MAX_WAIT_TIMEOUT_MS`] are capped at 300 seconds so a
/// client cannot pin a worker task forever.
fn wait_deadline(now: tokio::time::Instant, timeout_ms: u64) -> tokio::time::Instant {
    let bounded_ms = if timeout_ms == 0 {
        MAX_WAIT_TIMEOUT_MS
    } else {
        timeout_ms.min(MAX_WAIT_TIMEOUT_MS)
    };
    now + std::time::Duration::from_millis(bounded_ms)
}

/// Renders the INFO response with multiple sections.
///
/// With no argument, returns all sections. With a section name,
/// returns only that section. Matches Redis convention of `#` headers
/// followed by `key:value` pairs separated by `\r\n`.
async fn render_info(engine: &Engine, ctx: &ServerContext, section: Option<&str>) -> Frame {
    let section_upper = section.map(str::to_ascii_uppercase);
    let want_all = section_upper.is_none();
    let want = |name: &str| want_all || section_upper.as_deref() == Some(name);

    // only broadcast to shards if we need keyspace/memory/stats sections
    let stats = if want("KEYSPACE") || want("MEMORY") || want("STATS") {
        match engine.broadcast(|| ShardRequest::Stats).await {
            Ok(responses) => Some(crate::metrics::aggregate_keyspace_stats(&responses)),
            Err(e) => return Frame::Error(format!("ERR {e}")),
        }
    } else {
        None
    };

    let mut out = String::with_capacity(512);

    if want("SERVER") {
        let uptime = ctx.start_time.elapsed().as_secs();
        let _ = write!(
            out,
            "# Server\r\n\
             ember_version:{}\r\n\
             process_id:{}\r\n\
             uptime_in_seconds:{uptime}\r\n\
             shard_count:{}\r\n\
             tcp_port:{}\r\n\
             hz:10\r\n",
            ctx.version,
            std::process::id(),
            ctx.shard_count,
            ctx.bind_addr.port(),
        );
        match &ctx.config_path {
            Some(path) => {
                let _ = write!(out, "config_file:{}\r\n", path.display());
            }
            None => out.push_str("config_file:\r\n"),
        }
        out.push_str("\r\n");
    }

    if want("CLIENTS") {
        let connected = ctx.connections_active.load(Ordering::Relaxed);
        let _ = write!(
            out,
            "# Clients\r\n\
             connected_clients:{connected}\r\n\
             max_clients:{}\r\n\r\n",
            ctx.max_connections,
        );
    }

    if want("MEMORY") {
        if let Some(ref stats) = stats {
            let peak = ctx.update_memory_peak(stats.used_bytes as u64) as usize;
            let _ = write!(
                out,
                "# Memory\r\n\
                 used_memory:{}\r\n\
                 used_memory_human:{}\r\n\
                 used_memory_peak:{peak}\r\n\
                 used_memory_peak_human:{}\r\n",
                stats.used_bytes,
                human_bytes(stats.used_bytes),
                human_bytes(peak),
            );
            let rss = get_rss_bytes();
            if let Some(rss) = rss {
                let _ = write!(
                    out,
                    "used_memory_rss:{rss}\r\n\
                     used_memory_rss_human:{}\r\n",
                    human_bytes(rss),
                );
            }
            let frag_ratio = match rss {
                Some(rss) if stats.used_bytes > 0 => rss as f64 / stats.used_bytes as f64,
                _ => 1.0,
            };
            let _ = write!(out, "mem_fragmentation_ratio:{frag_ratio:.2}\r\n");
            let max_bytes = ctx.max_memory_limit.load(Ordering::Relaxed) as usize;
            if max_bytes > 0 {
                let effective = ember_core::memory::effective_limit(max_bytes);
                let _ = write!(
                    out,
                    "max_memory:{max_bytes}\r\n\
                     max_memory_human:{}\r\n\
                     max_memory_effective:{effective}\r\n\
                     max_memory_effective_human:{}\r\n",
                    human_bytes(max_bytes),
                    human_bytes(effective),
                );
            } else {
                out.push_str("max_memory:0\r\nmax_memory_human:unlimited\r\n");
            }
            out.push_str("\r\n");
        }
    }

    if want("PERSISTENCE") {
        let bg = &ctx.bg_persistence;
        let rdb_in_progress = bg.in_progress(BgOpKind::BgSave);
        let aof_in_progress = bg.in_progress(BgOpKind::BgRewriteAof);
        let last_save = bg.last_save_timestamp();
        let rdb_status = if bg.last_ok(BgOpKind::BgSave) {
            "ok"
        } else {
            "err"
        };
        let aof_status = if bg.last_ok(BgOpKind::BgRewriteAof) {
            "ok"
        } else {
            "err"
        };
        let _ = write!(
            out,
            "# Persistence\r\n\
             persistence_enabled:{}\r\n\
             aof_enabled:{}\r\n\
             aof_rewrite_in_progress:{}\r\n\
             aof_last_bgrewrite_status:{aof_status}\r\n\
             rdb_bgsave_in_progress:{}\r\n\
             rdb_last_save_time:{last_save}\r\n\
             rdb_last_bgsave_status:{rdb_status}\r\n\r\n",
            u8::from(ctx.persistence_enabled),
            u8::from(ctx.aof_enabled),
            u8::from(aof_in_progress),
            u8::from(rdb_in_progress),
        );
    }

    if want("STATS") {
        let total_conns = ctx.connections_accepted.load(Ordering::Relaxed);
        let total_cmds = ctx.commands_processed.load(Ordering::Relaxed);
        let ops_per_sec = ctx.ops_rate.ops_per_sec(total_cmds);
        let rejected_conns = ctx.connections_rejected.load(Ordering::Relaxed);
        let _ = write!(
            out,
            "# Stats\r\n\
             total_connections_received:{total_conns}\r\n\
             total_commands_processed:{total_cmds}\r\n\
             instantaneous_ops_per_sec:{ops_per_sec}\r\n\
             rejected_connections:{rejected_conns}\r\n",
        );
        if let Some(ref stats) = stats {
            let _ = write!(
                out,
                "expired_keys:{}\r\n\
                 evicted_keys:{}\r\n\
                 oom_rejections:{}\r\n\
                 keyspace_hits:{}\r\n\
                 keyspace_misses:{}\r\n",
                stats.keys_expired,
                stats.keys_evicted,
                stats.oom_rejections,
                stats.keyspace_hits,
                stats.keyspace_misses,
            );
        }
        out.push_str("\r\n");
    }

    if want("KEYSPACE") {
        if let Some(ref stats) = stats {
            out.push_str("# Keyspace\r\n");
            if stats.key_count > 0 {
                let _ = write!(
                    out,
                    "db0:keys={},expires={},used_bytes={}\r\n",
                    stats.key_count, stats.keys_with_expiry, stats.used_bytes,
                );
            }
            out.push_str("\r\n");
        }
    }

    if want("REPLICATION") {
        out.push_str("# Replication\r\n");
        if let Some(ref cluster) = ctx.cluster {
            let info = cluster.replication_info();
            use ember_cluster::NodeRole;
            match info.role {
                NodeRole::Primary => {
                    let _ = write!(
                        out,
                        "role:primary\r\n\
                         connected_replicas:{}\r\n\
                         sync_full:{}\r\n",
                        ctx.replica_tracker.connected_count(),
                        ctx.replica_tracker.full_syncs(),
                    );
                }
                NodeRole::Replica => {
                    out.push_str("role:replica\r\n");
                    if let Some(addr) = info.primary_addr {
                        let _ = write!(
                            out,
                            "master_host:{}\r\n\
                             master_port:{}\r\n\
                             master_link_status:up\r\n",
                            addr.ip(),
                            addr.port(),
                        );
                    } else {
                        out.push_str("master_link_status:down\r\n");
                    }
                }
            }
        } else {
            out.push_str("role:primary\r\nconnected_replicas:0\r\n");
        }
        out.push_str("\r\n");
    }

    // trim trailing blank line
    if out.ends_with("\r\n\r\n") {
        out.truncate(out.len() - 2);
    }

    Frame::Bulk(Bytes::from(out))
}

#[cfg(test)]
mod tests {
    use super::{wait_deadline, MAX_WAIT_TIMEOUT_MS};
    use std::time::Duration;

    #[tokio::test]
    async fn wait_deadline_caps_zero_and_huge_timeouts() {
        let now = tokio::time::Instant::now();
        let max_dur = Duration::from_millis(MAX_WAIT_TIMEOUT_MS);
        assert_eq!(wait_deadline(now, 0), now + max_dur);
        assert_eq!(wait_deadline(now, u64::MAX), now + max_dur);
        assert_eq!(wait_deadline(now, 1500), now + Duration::from_millis(1500));
    }
}
