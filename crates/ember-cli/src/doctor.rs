//! Server health check (`ember-cli doctor`).
//!
//! Connects to an ember server and prints a concise diagnostic snapshot:
//! `PING` latency, `INFO` highlights (server, clients, memory, stats,
//! persistence), `DBSIZE`, `SLOWLOG LEN`, and optional cluster status.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use colored::{ColoredString, Colorize};
use ember_client::{Client, ClientError, TlsClientConfig};
use ember_protocol::Frame;

use crate::connect::{self, AuthCredentials};

/// Runs `ember-cli doctor` against `host:port` inside a Tokio runtime.
pub(crate) fn run_doctor(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    connect::run_with_runtime(run_doctor_async(host, port, auth, tls))
}

/// Optional cluster state probed via `CLUSTER INFO`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ClusterSnapshot {
    Standalone,
    Enabled {
        state: String,
        slots_assigned: String,
        known_nodes: String,
    },
    Unavailable,
}

/// Collected diagnostic snapshot from a live server.
#[derive(Debug)]
struct DoctorSnapshot {
    target: String,
    ping_latency: Duration,
    info: HashMap<String, String>,
    dbsize: Option<i64>,
    slowlog_len: Option<i64>,
    cluster: ClusterSnapshot,
}

async fn run_doctor_async(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    let mut conn = match connect::connect_and_auth(host, port, auth, tls).await {
        Ok(c) => c,
        Err(code) => return code,
    };

    let result = collect_snapshot(&mut conn, host, port).await;
    conn.disconnect().await;

    let snapshot = match result {
        Ok(s) => s,
        Err(code) => return code,
    };

    let color = colored::control::SHOULD_COLORIZE.should_colorize();
    let warnings = evaluate_warnings(&snapshot);
    print!("{}", render_report(&snapshot, &warnings, color));

    if warnings.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Returns `true` if a server error message indicates missing authentication
/// (`NOAUTH`) or insufficient ACL permissions (`NOPERM`).
fn is_auth_or_perm_error(msg: &str) -> bool {
    let code = msg.split_whitespace().next().unwrap_or("");
    code == "NOAUTH" || code == "NOPERM"
}

fn is_client_auth_or_perm_error(err: &ClientError) -> bool {
    match err {
        ClientError::AuthFailed(_) => true,
        ClientError::Server(msg) => is_auth_or_perm_error(msg),
        _ => false,
    }
}

/// Evaluates a non-critical diagnostic probe: aborts if the connection broke
/// or the server returned an auth/permission error (`NOAUTH`/`NOPERM`),
/// otherwise degrades gracefully to `None`.
fn check_probe<T>(
    res: Result<T, ClientError>,
    conn: &Client,
    cmd: &str,
    target: &str,
    warn: bool,
) -> Result<Option<T>, ExitCode> {
    match res {
        Ok(val) => Ok(Some(val)),
        Err(e) if conn.is_broken() || is_client_auth_or_perm_error(&e) => {
            eprintln!("{}", format!("{cmd} failed on {target}: {e}").red());
            Err(ExitCode::FAILURE)
        }
        Err(e) => {
            if warn {
                eprintln!("{}", format!("warning: {cmd} unavailable: {e}").yellow());
            }
            Ok(None)
        }
    }
}

async fn collect_snapshot(
    conn: &mut Client,
    host: &str,
    port: u16,
) -> Result<DoctorSnapshot, ExitCode> {
    let target = format!("{host}:{port}");

    let ping_start = Instant::now();
    if let Err(e) = conn.ping().await {
        eprintln!("{}", format!("PING failed on {target}: {e}").red());
        return Err(ExitCode::FAILURE);
    }
    let ping_latency = ping_start.elapsed();

    let info_raw = match conn.info(None).await {
        Ok(raw) => raw,
        Err(e) => {
            eprintln!("{}", format!("INFO failed on {target}: {e}").red());
            return Err(ExitCode::FAILURE);
        }
    };
    let dbsize = check_probe(conn.dbsize().await, conn, "DBSIZE", &target, false)?;
    let slowlog_len = check_probe(
        conn.slowlog_len().await,
        conn,
        "SLOWLOG LEN",
        &target,
        false,
    )?;

    let cluster = match conn.send(&["CLUSTER", "INFO"]).await {
        Ok(Frame::Bulk(b)) => parse_cluster_snapshot(&String::from_utf8_lossy(&b)),
        Ok(Frame::Simple(s)) => parse_cluster_snapshot(&s),
        Ok(Frame::Error(e)) if is_auth_or_perm_error(&e) => {
            eprintln!("{}", format!("CLUSTER INFO failed on {target}: {e}").red());
            return Err(ExitCode::FAILURE);
        }
        Ok(_) => ClusterSnapshot::Unavailable,
        Err(e) if conn.is_broken() || is_client_auth_or_perm_error(&e) => {
            eprintln!("{}", format!("CLUSTER INFO failed on {target}: {e}").red());
            return Err(ExitCode::FAILURE);
        }
        Err(_) => ClusterSnapshot::Unavailable,
    };

    Ok(DoctorSnapshot {
        target,
        ping_latency,
        info: parse_info_map(&info_raw),
        dbsize,
        slowlog_len,
        cluster,
    })
}

/// Parses `INFO` (`key:value` lines, skipping `#` section headers and blank lines).
fn parse_info_map(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            map.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    map
}

fn parse_cluster_snapshot(raw: &str) -> ClusterSnapshot {
    let fields = parse_info_map(raw);
    if fields.get("cluster_enabled").map(String::as_str) == Some("0") {
        return ClusterSnapshot::Standalone;
    }
    match fields.get("cluster_state") {
        Some(state) => ClusterSnapshot::Enabled {
            state: state.clone(),
            slots_assigned: fields
                .get("cluster_slots_assigned")
                .cloned()
                .unwrap_or_else(|| "?".into()),
            known_nodes: fields
                .get("cluster_known_nodes")
                .cloned()
                .unwrap_or_else(|| "?".into()),
        },
        None => ClusterSnapshot::Standalone,
    }
}

/// Formats an uptime in seconds into a compact human-readable string.
fn format_uptime(secs: u64) -> String {
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let mins = (secs % 3_600) / 60;
    let rem = secs % 60;
    if days > 0 {
        format!("{days}d {hours}h {mins}m")
    } else if hours > 0 {
        format!("{hours}h {mins}m {rem}s")
    } else if mins > 0 {
        format!("{mins}m {rem}s")
    } else {
        format!("{rem}s")
    }
}

/// Formats a round-trip latency cleanly in ms (or µs when sub-millisecond).
fn format_latency(d: Duration) -> String {
    let micros = d.as_micros();
    if micros < 1_000 {
        format!("{micros}µs")
    } else {
        format!("{:.2}ms", d.as_secs_f64() * 1_000.0)
    }
}

struct InfoView<'a>(&'a HashMap<String, String>);

impl<'a> InfoView<'a> {
    fn str(&self, key: &str) -> Option<&'a str> {
        self.0.get(key).map(String::as_str)
    }

    fn u64(&self, key: &str) -> Option<u64> {
        self.str(key)?.parse().ok()
    }
}

fn paint<'a>(text: &'a str, color: bool, style: impl FnOnce(&'a str) -> ColoredString) -> String {
    if color {
        style(text).to_string()
    } else {
        text.to_string()
    }
}

/// Evaluates diagnostic warnings from a collected server snapshot.
fn evaluate_warnings(snap: &DoctorSnapshot) -> Vec<String> {
    let info = InfoView(&snap.info);
    let mut warnings = Vec::new();

    if let Some(oom) = info.u64("oom_rejections") {
        if oom > 0 {
            warnings.push(format!("{oom} OOM write rejections recorded"));
        }
    }
    if info.str("rdb_last_bgsave_status") == Some("err") {
        warnings.push("last BGSAVE failed (rdb_last_bgsave_status:err)".into());
    }
    if info.str("aof_last_bgrewrite_status") == Some("err") {
        warnings.push("last BGREWRITEAOF failed (aof_last_bgrewrite_status:err)".into());
    }
    if let (Some(connected), Some(max)) = (info.u64("connected_clients"), info.u64("max_clients")) {
        if max > 0 && connected.saturating_mul(10) >= max.saturating_mul(9) {
            warnings.push(format!("client connections near limit ({connected}/{max})"));
        }
    }
    if let ClusterSnapshot::Enabled { ref state, .. } = snap.cluster {
        if state != "ok" {
            warnings.push(format!("cluster state is '{state}' (expected 'ok')"));
        }
    }

    warnings
}

fn format_cluster_line(cluster: &ClusterSnapshot, color: bool) -> String {
    match cluster {
        ClusterSnapshot::Standalone => "disabled (standalone)".into(),
        ClusterSnapshot::Enabled {
            state,
            slots_assigned,
            known_nodes,
        } => {
            let state_fmt = if state == "ok" {
                paint(state, color, Colorize::green)
            } else {
                paint(state, color, Colorize::red)
            };
            format!("{state_fmt} (slots: {slots_assigned}/16384, nodes: {known_nodes})")
        }
        ClusterSnapshot::Unavailable => "unavailable".into(),
    }
}

/// Renders the formatted health report from a snapshot and its warnings.
fn render_report(snap: &DoctorSnapshot, warnings: &[String], color: bool) -> String {
    let info = InfoView(&snap.info);
    let mut out = String::with_capacity(512);

    let _ = writeln!(
        out,
        "{}",
        paint("=== ember doctor ===", color, Colorize::bold)
    );
    let _ = writeln!(out, "target:      {}", snap.target);

    let status_label = if warnings.is_empty() {
        paint("OK", color, Colorize::green)
    } else {
        paint("WARN", color, Colorize::yellow)
    };
    let _ = writeln!(
        out,
        "status:      {status_label} (ping {})",
        format_latency(snap.ping_latency)
    );
    let _ = writeln!(out);

    let version = info
        .str("ember_version")
        .or_else(|| info.str("redis_version"))
        .unwrap_or("unknown");
    let pid = info.str("process_id").unwrap_or("?");
    let shards = info.str("shard_count").unwrap_or("?");
    let uptime = info
        .u64("uptime_in_seconds")
        .map(format_uptime)
        .unwrap_or_else(|| "?".into());
    let role = info.str("role").unwrap_or("primary");
    let _ = writeln!(
        out,
        "server:      ember {version} (pid {pid}, shards {shards}, uptime {uptime}, role {role})"
    );

    let connected = info.str("connected_clients").unwrap_or("?");
    let max_clients = info.str("max_clients").unwrap_or("?");
    let _ = writeln!(out, "clients:     {connected} / {max_clients} connected");

    let used_mem = info
        .str("used_memory_human")
        .or_else(|| info.str("used_memory"))
        .unwrap_or("?");
    let max_mem = info.str("max_memory_human").unwrap_or("unlimited");
    if let Some(rss) = info.str("used_memory_rss_human") {
        let _ = writeln!(
            out,
            "memory:      {used_mem} used (rss {rss}, limit {max_mem})"
        );
    } else {
        let _ = writeln!(out, "memory:      {used_mem} used (limit {max_mem})");
    }

    let keys_str = snap.dbsize.map_or_else(|| "?".into(), |n| n.to_string());
    let slowlog_str = snap
        .slowlog_len
        .map_or_else(|| "n/a".into(), |n| n.to_string());
    let _ = writeln!(
        out,
        "keyspace:    {keys_str} keys (slowlog: {slowlog_str} entries)"
    );

    let total_cmds = info.str("total_commands_processed").unwrap_or("?");
    let total_conns = info.str("total_connections_received").unwrap_or("?");
    let hits = info.u64("keyspace_hits").unwrap_or(0);
    let misses = info.u64("keyspace_misses").unwrap_or(0);
    let total_lookups = hits.saturating_add(misses);
    let hit_rate = if total_lookups > 0 {
        format!("{:.1}%", hits as f64 / total_lookups as f64 * 100.0)
    } else {
        "n/a".into()
    };
    let expired = info.str("expired_keys").unwrap_or("0");
    let evicted = info.str("evicted_keys").unwrap_or("0");
    let oom = info.str("oom_rejections").unwrap_or("0");
    let _ = writeln!(
        out,
        "stats:       {total_cmds} cmds, {total_conns} conns, hit rate {hit_rate} ({hits}/{misses}), expired {expired}, evicted {evicted}, oom {oom}"
    );

    let persistence_state = if info.str("persistence_enabled") == Some("1") {
        "enabled"
    } else {
        "disabled"
    };
    let aof_state = if info.str("aof_enabled") == Some("1") {
        "on"
    } else {
        "off"
    };
    let rdb_status = info.str("rdb_last_bgsave_status").unwrap_or("unknown");
    let aof_status = info.str("aof_last_bgrewrite_status").unwrap_or("unknown");
    let _ = writeln!(
        out,
        "persistence: {persistence_state} (aof: {aof_state}, rdb: {rdb_status}, aof_rewrite: {aof_status})"
    );

    let _ = writeln!(
        out,
        "cluster:     {}",
        format_cluster_line(&snap.cluster, color)
    );

    if warnings.is_empty() {
        let _ = writeln!(
            out,
            "\n{}",
            paint("all checks passed", color, Colorize::green)
        );
    } else {
        let _ = writeln!(out);
        let prefix = paint("[WARN]", color, Colorize::yellow);
        for w in warnings {
            let _ = writeln!(out, "{prefix} {w}");
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use std::process::ExitCode;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{
        evaluate_warnings, format_latency, format_uptime, parse_cluster_snapshot, parse_info_map,
        render_report, run_doctor_async, ClusterSnapshot, DoctorSnapshot,
    };

    const SAMPLE_INFO: &str = "\
# Server\r\n\
ember_version:0.4.10\r\n\
process_id:4242\r\n\
uptime_in_seconds:3665\r\n\
shard_count:4\r\n\
tcp_port:6379\r\n\
config_file:\r\n\
\r\n\
# Clients\r\n\
connected_clients:3\r\n\
max_clients:10000\r\n\
\r\n\
# Memory\r\n\
used_memory:1048576\r\n\
used_memory_human:1.00 MiB\r\n\
used_memory_rss:8388608\r\n\
used_memory_rss_human:8.00 MiB\r\n\
max_memory:0\r\n\
max_memory_human:unlimited\r\n\
\r\n\
# Persistence\r\n\
persistence_enabled:1\r\n\
aof_enabled:1\r\n\
aof_last_bgrewrite_status:ok\r\n\
rdb_last_bgsave_status:ok\r\n\
\r\n\
# Stats\r\n\
total_connections_received:12\r\n\
total_commands_processed:500\r\n\
expired_keys:2\r\n\
evicted_keys:0\r\n\
oom_rejections:0\r\n\
keyspace_hits:80\r\n\
keyspace_misses:20\r\n\
\r\n\
# Replication\r\n\
role:primary\r\n";

    #[test]
    fn parse_info_map_extracts_fields_and_skips_headers() {
        let map = parse_info_map(SAMPLE_INFO);
        assert_eq!(map.get("ember_version").map(String::as_str), Some("0.4.10"));
        assert_eq!(map.get("shard_count").map(String::as_str), Some("4"));
        assert_eq!(map.get("config_file").map(String::as_str), Some(""));
        assert!(!map.contains_key("# Server"));
    }

    #[test]
    fn format_uptime_and_latency_cover_ranges() {
        assert_eq!(format_uptime(0), "0s");
        assert_eq!(format_uptime(59), "59s");
        assert_eq!(format_uptime(125), "2m 5s");
        assert_eq!(format_uptime(3665), "1h 1m 5s");
        assert_eq!(format_uptime(90_061), "1d 1h 1m");

        assert_eq!(format_latency(Duration::from_micros(450)), "450µs");
        assert_eq!(format_latency(Duration::from_micros(1_250)), "1.25ms");
    }

    #[test]
    fn parse_cluster_snapshot_standalone_and_enabled() {
        assert_eq!(
            parse_cluster_snapshot("cluster_enabled:0\r\n"),
            ClusterSnapshot::Standalone
        );
        assert_eq!(
            parse_cluster_snapshot(
                "cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_known_nodes:3\r\n"
            ),
            ClusterSnapshot::Enabled {
                state: "ok".into(),
                slots_assigned: "16384".into(),
                known_nodes: "3".into(),
            }
        );
    }

    #[test]
    fn render_report_healthy_and_warning_states() {
        let healthy = DoctorSnapshot {
            target: "127.0.0.1:6379".into(),
            ping_latency: Duration::from_micros(320),
            info: parse_info_map(SAMPLE_INFO),
            dbsize: Some(42),
            slowlog_len: Some(0),
            cluster: ClusterSnapshot::Standalone,
        };
        let warnings = evaluate_warnings(&healthy);
        let out = render_report(&healthy, &warnings, false);
        assert!(warnings.is_empty(), "{warnings:?}");
        assert!(out.contains("ember 0.4.10"));
        assert!(out.contains("42 keys"));
        assert!(out.contains("hit rate 80.0%"));
        assert!(out.contains("disabled (standalone)"));
        assert!(out.contains("all checks passed"));

        let mut degraded_info = parse_info_map(SAMPLE_INFO);
        degraded_info.insert("oom_rejections".into(), "7".into());
        degraded_info.insert("rdb_last_bgsave_status".into(), "err".into());
        let degraded = DoctorSnapshot {
            target: "127.0.0.1:6379".into(),
            ping_latency: Duration::from_millis(2),
            info: degraded_info,
            dbsize: Some(10),
            slowlog_len: Some(3),
            cluster: ClusterSnapshot::Enabled {
                state: "fail".into(),
                slots_assigned: "8192".into(),
                known_nodes: "2".into(),
            },
        };
        let warnings = evaluate_warnings(&degraded);
        let out = render_report(&degraded, &warnings, false);
        assert_eq!(warnings.len(), 3, "{warnings:?}");
        assert!(out.contains("[WARN] 7 OOM write rejections"));
        assert!(out.contains("[WARN] last BGSAVE failed"));
        assert!(out.contains("[WARN] cluster state is 'fail'"));
    }

    fn bulk(s: &str) -> Vec<u8> {
        format!("${}\r\n{s}\r\n", s.len()).into_bytes()
    }

    #[tokio::test]
    async fn run_doctor_async_succeeds_against_mock_server_and_fails_when_unreachable() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 512];
            // 1. PING
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b"+PONG\r\n").await.unwrap();
            // 2. INFO
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(&bulk(SAMPLE_INFO)).await.unwrap();
            // 3. DBSIZE
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b":15\r\n").await.unwrap();
            // 4. SLOWLOG LEN
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(b":0\r\n").await.unwrap();
            // 5. CLUSTER INFO
            let _ = sock.read(&mut buf).await.unwrap();
            sock.write_all(&bulk("cluster_enabled:0\r\n"))
                .await
                .unwrap();
        });

        let ok = run_doctor_async("127.0.0.1", port, None, None).await;
        server.await.unwrap();
        assert_eq!(ok, ExitCode::SUCCESS);

        // Unreachable port returns non-zero ExitCode::FAILURE.
        let fail = run_doctor_async("127.0.0.1", 1, None, None).await;
        assert_eq!(fail, ExitCode::FAILURE);
    }

    async fn run_mock_doctor(replies: Vec<Vec<u8>>) -> ExitCode {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 512];
            for reply in replies {
                let n = sock.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                sock.write_all(&reply).await.unwrap();
            }
        });

        let code = run_doctor_async("127.0.0.1", port, None, None).await;
        server.await.unwrap();
        code
    }

    #[tokio::test]
    async fn run_doctor_async_fails_on_noauth_noperm_and_info_errors() {
        // NOAUTH on INFO must fail rather than degrading to OK.
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            b"-NOAUTH Authentication required.\r\n".to_vec(),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);

        // NOPERM on INFO must fail.
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            b"-NOPERM this user has no permissions to run 'info'\r\n".to_vec(),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);

        // Generic server error on INFO must fail.
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            b"-ERR info probe failed\r\n".to_vec(),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);

        // NOPERM on DBSIZE must fail.
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            bulk(SAMPLE_INFO),
            b"-NOPERM no permission for dbsize\r\n".to_vec(),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);

        // NOPERM on CLUSTER INFO must fail.
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            bulk(SAMPLE_INFO),
            b":0\r\n".to_vec(),
            b":0\r\n".to_vec(),
            b"-NOPERM no permission for cluster|info\r\n".to_vec(),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);
    }

    #[tokio::test]
    async fn run_doctor_async_returns_failure_when_warnings_are_present() {
        // Unhealthy BGSAVE status triggers a warning -> ExitCode::FAILURE.
        let bad_bgsave =
            SAMPLE_INFO.replace("rdb_last_bgsave_status:ok", "rdb_last_bgsave_status:err");
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            bulk(&bad_bgsave),
            b":10\r\n".to_vec(),
            b":0\r\n".to_vec(),
            bulk("cluster_enabled:0\r\n"),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);

        // OOM rejections trigger a warning -> ExitCode::FAILURE.
        let oom_info = SAMPLE_INFO.replace("oom_rejections:0", "oom_rejections:3");
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            bulk(&oom_info),
            b":10\r\n".to_vec(),
            b":0\r\n".to_vec(),
            bulk("cluster_enabled:0\r\n"),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);

        // Degraded cluster state triggers a warning -> ExitCode::FAILURE.
        let code = run_mock_doctor(vec![
            b"+PONG\r\n".to_vec(),
            bulk(SAMPLE_INFO),
            b":10\r\n".to_vec(),
            b":0\r\n".to_vec(),
            bulk("cluster_state:fail\r\ncluster_slots_assigned:8192\r\ncluster_known_nodes:2\r\n"),
        ])
        .await;
        assert_eq!(code, ExitCode::FAILURE);
    }
}
