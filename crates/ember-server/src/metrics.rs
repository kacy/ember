//! Prometheus metrics and health check HTTP server.
//!
//! When `--metrics-port` is set, installs a prometheus recorder and starts
//! a custom HTTP server serving both `/metrics` and `/health`. The hot path
//! records per-command counters and latency histograms through the `metrics`
//! crate's global recorder. A background stats poller periodically broadcasts
//! `ShardRequest::Stats` and updates gauge and counter values.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ember_core::{Engine, KeyspaceStats, ShardRequest, ShardResponse};
use http_body_util::Full;
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use metrics::{counter, gauge, histogram};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::server::{BgOpKind, BgPersistenceState, ServerContext};

/// Histogram buckets tuned for cache latency (10µs to 100ms).
const HISTOGRAM_BUCKETS: &[f64] = &[
    0.000_01,  // 10µs
    0.000_025, // 25µs
    0.000_05,  // 50µs
    0.000_1,   // 100µs
    0.000_25,  // 250µs
    0.000_5,   // 500µs
    0.001,     // 1ms
    0.002_5,   // 2.5ms
    0.005,     // 5ms
    0.01,      // 10ms
    0.025,     // 25ms
    0.05,      // 50ms
    0.1,       // 100ms
];

/// Sums per-shard [`ShardResponse::Stats`] replies into a single server-wide
/// [`KeyspaceStats`] snapshot. Shared between the metrics poller and `INFO`.
pub(crate) fn aggregate_keyspace_stats(responses: &[ShardResponse]) -> KeyspaceStats {
    let mut total = KeyspaceStats {
        key_count: 0,
        used_bytes: 0,
        keys_with_expiry: 0,
        keys_expired: 0,
        keys_evicted: 0,
        oom_rejections: 0,
        keyspace_hits: 0,
        keyspace_misses: 0,
        aof_failing: false,
        aof_sync_failed: false,
    };
    for r in responses {
        if let ShardResponse::Stats(stats) = r {
            total.key_count += stats.key_count;
            total.used_bytes += stats.used_bytes;
            total.keys_with_expiry += stats.keys_with_expiry;
            total.keys_expired += stats.keys_expired;
            total.keys_evicted += stats.keys_evicted;
            total.oom_rejections += stats.oom_rejections;
            total.keyspace_hits += stats.keyspace_hits;
            total.keyspace_misses += stats.keyspace_misses;
            total.aof_failing |= stats.aof_failing;
            total.aof_sync_failed |= stats.aof_sync_failed;
        }
    }
    total
}

/// Installs the prometheus recorder without starting an HTTP server.
///
/// Returns a handle that can render metrics on demand. The caller is
/// responsible for spawning both the upkeep task and the HTTP server.
pub(crate) fn install_recorder() -> Result<PrometheusHandle, Box<dyn std::error::Error>> {
    let handle = PrometheusBuilder::new()
        .set_buckets(HISTOGRAM_BUCKETS)
        .map_err(|e| format!("failed to set histogram buckets: {e}"))?
        .install_recorder()
        .map_err(|e| format!("failed to install prometheus recorder: {e}"))?;

    Ok(handle)
}

/// Most metrics and health connections served at once. Prometheus and a
/// health checker need a handful.
const MAX_HTTP_CONNECTIONS: usize = 64;

/// How long a client has to send its request headers.
const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a metrics or health connection may stay open in all.
const HTTP_CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);

/// Spawns the HTTP server for `/metrics` and `/health` on the given address.
///
/// It follows protected mode like the RESP listeners, serves at most
/// [`MAX_HTTP_CONNECTIONS`] connections at once, and closes slow ones, so
/// clients that open connections and send nothing can't use up its file
/// descriptors.
///
/// Also spawns the prometheus upkeep task (required when using `install_recorder`
/// instead of `install`). Both tasks stop when `shutdown` signals `true`.
pub(crate) fn spawn_http_server(
    addr: SocketAddr,
    handle: PrometheusHandle,
    ctx: Arc<ServerContext>,
    mut shutdown: watch::Receiver<bool>,
) {
    // spawn periodic upkeep for histogram aggregation
    let upkeep_handle = handle.clone();
    let mut upkeep_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let stop = crate::server::wait_shutdown(&mut upkeep_shutdown);
        tokio::pin!(stop);

        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                _ = interval.tick() => upkeep_handle.run_upkeep(),
            }
        }
    });

    tokio::spawn(async move {
        let listener = match TcpListener::bind(addr).await {
            Ok(l) => l,
            Err(e) => {
                warn!("failed to bind metrics/health server on {addr}: {e}");
                return;
            }
        };

        info!("metrics and health endpoint on http://{addr}");
        let slots = Arc::new(tokio::sync::Semaphore::new(MAX_HTTP_CONNECTIONS));
        let stop = crate::server::wait_shutdown(&mut shutdown);
        tokio::pin!(stop);

        loop {
            let (stream, peer) = tokio::select! {
                biased;
                _ = &mut stop => break,
                res = listener.accept() => match res {
                    Ok(conn) => conn,
                    Err(e) => {
                        warn!("metrics listener accept error: {e}");
                        tokio::time::sleep(crate::server::ACCEPT_ERROR_BACKOFF).await;
                        continue;
                    }
                },
            };
            if crate::server::is_protected_mode_violation(&ctx, Some(peer.ip())) {
                continue;
            }
            let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                continue;
            };

            let handle = handle.clone();
            let ctx = Arc::clone(&ctx);

            tokio::spawn(async move {
                let service = service_fn(move |req| {
                    let handle = handle.clone();
                    let ctx = Arc::clone(&ctx);
                    async move { handle_request(req, &handle, &ctx) }
                });

                let connection = http1::Builder::new()
                    .timer(TokioTimer::new())
                    .header_read_timeout(HTTP_HEADER_TIMEOUT)
                    .serve_connection(TokioIo::new(stream), service);
                // a connection reset or a client gone is not worth a warning,
                // and running out of time just closes the connection
                if let Ok(Err(e)) = tokio::time::timeout(HTTP_CONNECTION_TIMEOUT, connection).await
                {
                    tracing::debug!("http connection error: {e}");
                }
                drop(slot);
            });
        }
    });
}

/// Builds an HTTP response infallibly without `Response::builder().expect(...)`.
fn make_response(
    status: StatusCode,
    content_type: Option<&'static str>,
    body: Bytes,
) -> Response<Full<Bytes>> {
    let mut resp = Response::new(Full::new(body));
    *resp.status_mut() = status;
    if let Some(ct) = content_type {
        resp.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static(ct));
    }
    resp
}

/// Routes HTTP requests to the appropriate handler.
fn handle_request(
    req: Request<hyper::body::Incoming>,
    handle: &PrometheusHandle,
    ctx: &ServerContext,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let response = match req.uri().path() {
        "/metrics" => make_response(
            StatusCode::OK,
            Some("text/plain; version=0.0.4; charset=utf-8"),
            Bytes::from(handle.render()),
        ),
        "/health" => build_health_response(ctx),
        _ => make_response(
            StatusCode::NOT_FOUND,
            None,
            Bytes::from_static(b"not found"),
        ),
    };

    Ok(response)
}

/// Builds the `/health` JSON response.
///
/// Returns 200 for healthy servers, 503 for unhealthy. A standalone
/// (non-cluster) node is healthy if it's running. A cluster node is
/// healthy only when all 16384 slots are covered (`cluster_state:ok`).
fn build_health_response(ctx: &ServerContext) -> Response<Full<Bytes>> {
    let uptime = ctx.start_time.elapsed().as_secs();
    let used_bytes = ctx.memory_used_bytes.load(Ordering::Relaxed);
    // the limit CONFIG SET maxmemory last applied, not the startup one
    let max_bytes = ctx.max_memory_limit.load(Ordering::Relaxed);

    let (cluster_json, is_healthy) = if let Some(ref coordinator) = ctx.cluster {
        let summary = coordinator.health_summary();
        let healthy = summary.state == "ok";
        let json = serde_json::json!({
            "enabled": true,
            "state": summary.state,
            "known_nodes": summary.known_nodes,
            "slots_assigned": summary.slots_assigned,
        });
        (Some(json), healthy)
    } else {
        (None, true)
    };

    let status = if is_healthy { "healthy" } else { "unhealthy" };
    let code = if is_healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    let body = serde_json::json!({
        "status": status,
        "version": ctx.version,
        "uptime_secs": uptime,
        "memory": {
            "used_bytes": used_bytes,
            "max_bytes": max_bytes,
        },
        "shards": ctx.shard_count,
        "cluster": cluster_json,
    });

    make_response(
        code,
        Some("application/json"),
        Bytes::from(body.to_string()),
    )
}

/// Increments a Prometheus counter by the delta since the previous poll.
fn update_counter(name: &'static str, current: u64, last: &mut u64) {
    let delta = current.saturating_sub(*last);
    if delta > 0 {
        counter!(name).increment(delta);
    }
    *last = current;
}

/// Publishes persistence outcome and last-save timestamp gauges to Prometheus.
pub(crate) fn record_persistence_gauges(bg: &BgPersistenceState) {
    gauge!("ember_persistence_last_bgsave_ok").set(if bg.last_ok(BgOpKind::BgSave) {
        1.0
    } else {
        0.0
    });
    gauge!("ember_persistence_last_bgrewriteaof_ok").set(if bg.last_ok(BgOpKind::BgRewriteAof) {
        1.0
    } else {
        0.0
    });
    gauge!("ember_persistence_last_save_timestamp_seconds").set(bg.last_save_timestamp() as f64);
}

/// Publishes server-context memory limit and persistence health gauges to
/// Prometheus. Called on stats poller startup/ticks and on live config updates.
pub(crate) fn record_context_gauges(ctx: &ServerContext) {
    gauge!("ember_memory_max_bytes").set(ctx.max_memory_limit.load(Ordering::Relaxed) as f64);
    record_persistence_gauges(&ctx.bg_persistence);
}

/// Spawns a background task that polls shard stats and publishes them
/// as prometheus gauges and counters. Stops when `shutdown` signals `true`.
///
/// Keeps `ember-core` free of metrics dependencies; the poller
/// pulls stats through the existing `ShardRequest::Stats` broadcast.
pub(crate) fn spawn_stats_poller(
    engine: Engine,
    ctx: Arc<ServerContext>,
    poll_interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(poll_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let stop = crate::server::wait_shutdown(&mut shutdown);
        tokio::pin!(stop);

        // Publish initial memory-limit and persistence gauges immediately on startup.
        record_context_gauges(&ctx);

        // track cumulative shard totals from the previous poll so all
        // monotonic `*_total` metrics are published as Prometheus counters.
        let mut last_expired: u64 = 0;
        let mut last_evicted: u64 = 0;
        let mut last_oom: u64 = 0;
        let mut last_hits: u64 = 0;
        let mut last_misses: u64 = 0;

        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                _ = interval.tick() => {}
            }

            record_context_gauges(&ctx);

            match engine.broadcast(|| ShardRequest::Stats).await {
                Ok(responses) => {
                    let total = aggregate_keyspace_stats(&responses);

                    gauge!("ember_keys_total").set(total.key_count as f64);
                    gauge!("ember_memory_used_bytes").set(total.used_bytes as f64);

                    update_counter(
                        "ember_oom_rejections_total",
                        total.oom_rejections,
                        &mut last_oom,
                    );
                    update_counter(
                        "ember_keyspace_hits_total",
                        total.keyspace_hits,
                        &mut last_hits,
                    );
                    update_counter(
                        "ember_keyspace_misses_total",
                        total.keyspace_misses,
                        &mut last_misses,
                    );
                    update_counter(
                        "ember_expired_keys_total",
                        total.keys_expired,
                        &mut last_expired,
                    );
                    update_counter(
                        "ember_evicted_keys_total",
                        total.keys_evicted,
                        &mut last_evicted,
                    );

                    // Replication lag (how many records each replica is behind),
                    // published as max and count so alerting rules are straightforward.
                    let lags = ctx
                        .replica_tracker
                        .replica_lags(&engine.replication_offsets());
                    let replica_count = lags.len() as f64;
                    let max_lag = lags.iter().max().copied().unwrap_or(0) as f64;
                    gauge!("ember_replication_connected_replicas").set(replica_count);
                    gauge!("ember_replication_max_lag_records").set(max_lag);

                    // update atomics for /health endpoint and INFO memory peak
                    let used_bytes = total.used_bytes as u64;
                    ctx.memory_used_bytes.store(used_bytes, Ordering::Relaxed);
                    ctx.update_memory_peak(used_bytes);
                }
                Err(e) => {
                    warn!("stats poller broadcast failed: {e}");
                }
            }
        }
    });
}

/// Records a command execution in prometheus metrics.
///
/// Called from the connection handler after each command completes.
#[inline]
pub(crate) fn record_command(cmd_name: &'static str, duration: Duration, is_error: bool) {
    let labels = [("cmd", cmd_name)];
    counter!("ember_commands_total", &labels).increment(1);
    histogram!("ember_commands_duration_seconds", &labels).record(duration.as_secs_f64());
    if is_error {
        counter!("ember_commands_errors_total", &labels).increment(1);
    }
}

/// Increments the active connection gauge and total counter.
#[inline]
pub(crate) fn on_connection_accepted() {
    gauge!("ember_connections_active").increment(1.0);
    counter!("ember_connections_total").increment(1);
}

/// Decrements the active connection gauge.
#[inline]
pub(crate) fn on_connection_closed() {
    gauge!("ember_connections_active").decrement(1.0);
}

/// Records a rejected connection (limit reached).
#[inline]
pub(crate) fn on_connection_rejected() {
    counter!("ember_connections_rejected").increment(1);
}

/// Records an authentication failure.
///
/// `reason` is a static label describing why auth failed:
/// - `"wrongpass"`: bad password or unknown user
/// - `"noauth"`: command sent without authenticating first
/// - `"acl_deny"`: authenticated but ACL denied the command
#[inline]
pub(crate) fn on_auth_failure(reason: &'static str) {
    let labels = [("reason", reason)];
    counter!("ember_auth_failures_total", &labels).increment(1);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_keyspace_stats_sums_shards() {
        let responses = vec![
            ShardResponse::Stats(Box::new(KeyspaceStats {
                key_count: 10,
                used_bytes: 1000,
                keys_with_expiry: 3,
                keys_expired: 2,
                keys_evicted: 1,
                oom_rejections: 4,
                keyspace_hits: 50,
                keyspace_misses: 5,
                aof_failing: false,
                aof_sync_failed: false,
            })),
            ShardResponse::Stats(Box::new(KeyspaceStats {
                key_count: 20,
                used_bytes: 2500,
                keys_with_expiry: 7,
                keys_expired: 8,
                keys_evicted: 2,
                oom_rejections: 1,
                keyspace_hits: 70,
                keyspace_misses: 15,
                aof_failing: true,
                aof_sync_failed: true,
            })),
            ShardResponse::Ok,
        ];
        let total = aggregate_keyspace_stats(&responses);
        assert_eq!(total.key_count, 30);
        assert_eq!(total.used_bytes, 3500);
        assert_eq!(total.keys_with_expiry, 10);
        assert_eq!(total.keys_expired, 10);
        assert_eq!(total.keys_evicted, 3);
        assert_eq!(total.oom_rejections, 5);
        assert_eq!(total.keyspace_hits, 120);
        assert_eq!(total.keyspace_misses, 20);
        assert!(total.aof_failing);
        assert!(total.aof_sync_failed);
    }

    #[test]
    fn record_context_gauges_exports_memory_and_persistence_metrics() {
        let acl = Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let ctx = ServerContext::test_default(acl);
        ctx.max_memory_limit
            .store(64 * 1024 * 1024, Ordering::Relaxed);
        ctx.bg_persistence.record_completion(BgOpKind::BgSave, true);
        ctx.bg_persistence
            .record_completion(BgOpKind::BgRewriteAof, false);

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            record_context_gauges(&ctx);
        });
        let rendered = handle.render();
        assert!(
            rendered.contains("ember_memory_max_bytes 67108864"),
            "missing ember_memory_max_bytes in:\n{rendered}"
        );
        assert!(
            rendered.contains("ember_persistence_last_bgsave_ok 1"),
            "missing ember_persistence_last_bgsave_ok in:\n{rendered}"
        );
        assert!(
            rendered.contains("ember_persistence_last_bgrewriteaof_ok 0"),
            "missing ember_persistence_last_bgrewriteaof_ok in:\n{rendered}"
        );
        let expected_ts = ctx.bg_persistence.last_save_timestamp();
        assert!(expected_ts > 0);
        assert!(
            rendered.contains(&format!(
                "ember_persistence_last_save_timestamp_seconds {expected_ts}"
            )),
            "missing ember_persistence_last_save_timestamp_seconds in:\n{rendered}"
        );
    }
}
