//! Integration tests for snapshot and AOF persistence/recovery, including
//! non-blocking `BGSAVE` / `BGREWRITEAOF` point-in-time consistency and
//! concurrent mutation durability.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use ember_protocol::{parse_frame, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::helpers::{server_binary, ServerOptions, TestClient, TestServer};

/// Extracts `field:<value>` from an `INFO` bulk response string.
fn parse_info_field<'a>(info: &'a str, field: &str) -> Option<&'a str> {
    let prefix = format!("{field}:");
    info.lines()
        .map(|l| l.trim_end_matches('\r'))
        .find_map(|line| line.strip_prefix(&prefix))
}

/// Polls `INFO persistence` until `field` reaches `"0"`, failing on timeout.
async fn wait_info_flag_zero(c: &mut TestClient, field: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let info = c
            .get_bulk(&["INFO", "persistence"])
            .await
            .expect("INFO persistence must return bulk string");
        if parse_info_field(&info, field) == Some("0") {
            return info;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {field}:0; last INFO persistence:\n{info}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Minimal RESP3 client for [`PersistenceServer`] (supports snapshot-only and
/// encrypted server configurations not exposed by [`ServerOptions`]).
struct RawClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl RawClient {
    async fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .unwrap_or_else(|e| panic!("failed to connect to 127.0.0.1:{port}: {e}"));
        Self {
            stream,
            buf: BytesMut::with_capacity(4096),
        }
    }

    async fn send_cmd(&mut self, args: &[&str]) {
        let parts: Vec<Frame> = args
            .iter()
            .map(|a| Frame::Bulk(Bytes::copy_from_slice(a.as_bytes())))
            .collect();
        let mut out = BytesMut::new();
        Frame::Array(parts).serialize(&mut out);
        self.stream.write_all(&out).await.unwrap();
    }

    async fn read_frame(&mut self) -> Frame {
        loop {
            match parse_frame(&self.buf) {
                Ok(Some((frame, consumed))) => {
                    let _ = self.buf.split_to(consumed);
                    return frame;
                }
                Ok(None) => {
                    let n = self.stream.read_buf(&mut self.buf).await.unwrap();
                    assert!(n > 0, "server closed connection while waiting for frame");
                }
                Err(e) => panic!("protocol error: {e}"),
            }
        }
    }

    async fn cmd(&mut self, args: &[&str]) -> Frame {
        self.send_cmd(args).await;
        self.read_frame().await
    }

    async fn ok(&mut self, args: &[&str]) {
        match self.cmd(args).await {
            Frame::Simple(s) if s == "OK" => {}
            other => panic!("expected OK for {args:?}, got {other:?}"),
        }
    }

    async fn get_bulk(&mut self, args: &[&str]) -> Option<String> {
        match self.cmd(args).await {
            Frame::Bulk(data) => Some(String::from_utf8_lossy(&data).to_string()),
            Frame::Null => None,
            other => panic!("expected Bulk or Null for {args:?}, got {other:?}"),
        }
    }

    async fn get_int(&mut self, args: &[&str]) -> i64 {
        match self.cmd(args).await {
            Frame::Integer(n) => n,
            other => panic!("expected Integer for {args:?}, got {other:?}"),
        }
    }

    async fn wait_flag_zero(&mut self, field: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let info = self
                .get_bulk(&["INFO", "persistence"])
                .await
                .expect("INFO persistence must return bulk string");
            if parse_info_field(&info, field) == Some("0") {
                return info;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {field}:0; last INFO persistence:\n{info}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Custom server launcher for snapshot-only (`--data-dir` without `--appendonly`)
/// and encrypted persistence (`--encryption-key-file`) scenarios.
struct PersistenceServer {
    child: Child,
    port: u16,
}

impl PersistenceServer {
    fn start(
        data_dir: &Path,
        appendonly: bool,
        appendfsync: Option<&str>,
        encryption_key_file: Option<&Path>,
        shards: usize,
    ) -> Self {
        let binary = server_binary();
        let port = allocate_persistence_port();

        let mut cmd = Command::new(&binary);
        cmd.arg("--port")
            .arg(port.to_string())
            .arg("--host")
            .arg("127.0.0.1")
            .arg("--shards")
            .arg(shards.to_string())
            .arg("--data-dir")
            .arg(data_dir)
            .env("RUST_LOG", "error");

        if appendonly {
            cmd.arg("--appendonly");
            cmd.arg("--appendfsync")
                .arg(appendfsync.unwrap_or("always"));
        }
        if let Some(key_file) = encryption_key_file {
            cmd.arg("--encryption-key-file").arg(key_file);
        }
        if server_has_grpc_flag(&binary) {
            cmd.arg("--no-grpc");
        }

        let child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn ember-server: {e}"));

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(
                Instant::now() < deadline,
                "ember-server failed to start within 5s on port {port}"
            );
            if ping_ready_sync(port) {
                break;
            }
            std::thread::sleep(Duration::from_millis(30));
        }

        Self { child, port }
    }

    async fn connect(&self) -> RawClient {
        RawClient::connect(self.port).await
    }

    /// Sends `SIGTERM` to the server process and waits up to `timeout` for it
    /// to exit cleanly without force-killing it.
    #[cfg(unix)]
    fn sigterm_and_wait(&mut self, timeout: Duration) -> ExitStatus {
        let pid = self.child.id();
        let status = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("failed to invoke kill -TERM");
        assert!(status.success(), "kill -TERM {pid} failed: {status}");

        let deadline = Instant::now() + timeout;
        loop {
            if let Some(exit) = self.child.try_wait().expect("try_wait failed") {
                return exit;
            }
            assert!(
                Instant::now() < deadline,
                "ember-server (pid {pid}) did not exit within {timeout:?} after SIGTERM"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for PersistenceServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn allocate_persistence_port() -> u16 {
    // Use a dedicated port band outside both helpers::PortPool's cluster range
    // (10_000..30_500) and OS ephemeral port ranges (32_768..65_535) so parallel
    // integration tests never collide on bind.
    const RANGE_START: u16 = 31_000;
    const RANGE_LEN: u16 = 1_700;
    static NEXT_OFFSET: AtomicU16 = AtomicU16::new(u16::MAX);

    let initial = (std::process::id() as u16) % RANGE_LEN;
    let _ = NEXT_OFFSET.compare_exchange(u16::MAX, initial, Ordering::AcqRel, Ordering::Acquire);

    for _ in 0..RANGE_LEN {
        let offset = NEXT_OFFSET.fetch_add(1, Ordering::Relaxed) % RANGE_LEN;
        let port = RANGE_START + offset;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn ping_ready_sync(port: u16) -> bool {
    let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
        return false;
    }
    let mut buf = [0u8; 64];
    match stream.read(&mut buf) {
        Ok(n) if n > 0 => buf[..n].starts_with(b"+PONG"),
        _ => false,
    }
}

fn server_has_grpc_flag(binary: &Path) -> bool {
    static HAS_GRPC: OnceLock<bool> = OnceLock::new();
    *HAS_GRPC.get_or_init(|| {
        let out = Command::new(binary)
            .arg("--help")
            .output()
            .expect("ember-server --help failed");
        String::from_utf8_lossy(&out.stdout).contains("--no-grpc")
    })
}

/// Checks once whether the compiled `ember-server` binary includes the
/// `encryption` feature.
fn server_has_encryption() -> bool {
    static HAS_ENC: OnceLock<bool> = OnceLock::new();
    *HAS_ENC.get_or_init(|| {
        let out = Command::new(server_binary())
            .arg("--encryption-key-file")
            .arg("/nonexistent-ember-encryption-probe-key")
            .output()
            .expect("failed to probe ember-server encryption support");
        let stderr = String::from_utf8_lossy(&out.stderr);
        !stderr.contains("has no encryption support")
    })
}

fn write_test_key_file(dir: &Path) -> PathBuf {
    let key_path = dir.join("test.key");
    std::fs::write(&key_path, [0x42u8; 32]).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    key_path
}

/// Simulates a hard crash: writes N keys with `appendfsync always`, then
/// SIGKILLs the server without any grace period. Every acknowledged write
/// must survive: under appendfsync always it was fsynced before the reply,
/// and under everysec and no it was written to the OS, which a process
/// crash doesn't lose.
async fn writes_survive_sigkill(appendfsync: &'static str) {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();
    let start = || {
        TestServer::start_with(ServerOptions {
            appendonly: true,
            appendfsync: Some(appendfsync),
            data_dir_path: Some(path.clone()),
            ..Default::default()
        })
    };

    const KEY_COUNT: usize = 50;

    {
        let server = start();
        let mut c = server.connect().await;
        for i in 0..KEY_COUNT {
            c.ok(&["SET", &format!("crash:{i}"), &format!("v{i}")])
                .await;
        }
        // drop immediately — no sleep, no graceful shutdown. Child::kill()
        // sends SIGKILL on unix, which is the worst-case crash scenario.
    }

    let server = start();
    let mut c = server.connect().await;
    for i in 0..KEY_COUNT {
        let val = c.get_bulk(&["GET", &format!("crash:{i}")]).await;
        assert_eq!(
            val,
            Some(format!("v{i}")),
            "key crash:{i} missing after a crash with appendfsync {appendfsync}"
        );
    }
}

#[tokio::test]
async fn sigkill_crash_recovery() {
    writes_survive_sigkill("always").await;
}

#[tokio::test]
async fn sigkill_crash_recovery_everysec() {
    writes_survive_sigkill("everysec").await;
}

#[tokio::test]
async fn sigkill_crash_recovery_no_fsync() {
    writes_survive_sigkill("no").await;
}

#[tokio::test]
async fn bgsave_and_snapshot_recovery() {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();

    // start server, write keys, trigger snapshot
    {
        let server = TestServer::start_with(ServerOptions {
            appendonly: true,
            data_dir_path: Some(path.clone()),
            ..Default::default()
        });
        let mut c = server.connect().await;

        c.ok(&["SET", "snap:a", "alpha"]).await;
        c.ok(&["SET", "snap:b", "beta"]).await;

        let resp = c.cmd(&["BGSAVE"]).await;
        assert!(matches!(resp, Frame::Simple(ref s) if s.contains("saving started")));

        // wait for background save to complete before killing the server
        let info = wait_info_flag_zero(&mut c, "rdb_bgsave_in_progress").await;
        assert_eq!(
            parse_info_field(&info, "rdb_last_bgsave_status"),
            Some("ok")
        );
    }
    // server killed on drop, but data_dir still alive

    // restart with same data directory
    let server = TestServer::start_with(ServerOptions {
        appendonly: true,
        data_dir_path: Some(path),
        ..Default::default()
    });
    let mut c = server.connect().await;

    assert_eq!(c.get_bulk(&["GET", "snap:a"]).await, Some("alpha".into()));
    assert_eq!(c.get_bulk(&["GET", "snap:b"]).await, Some("beta".into()));

    // keep data_dir alive until assertions complete
    drop(data_dir);
}

#[tokio::test]
async fn aof_recovery() {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();

    // start server with AOF (fsync=always), write keys
    {
        let server = TestServer::start_with(ServerOptions {
            appendonly: true,
            data_dir_path: Some(path.clone()),
            ..Default::default()
        });
        let mut c = server.connect().await;

        c.ok(&["SET", "aof:x", "100"]).await;
        c.ok(&["SET", "aof:y", "200"]).await;
        c.get_int(&["INCR", "aof:x"]).await;

        // small sleep to ensure fsync completes
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // restart — AOF replay should restore state
    let server = TestServer::start_with(ServerOptions {
        appendonly: true,
        data_dir_path: Some(path),
        ..Default::default()
    });
    let mut c = server.connect().await;

    assert_eq!(c.get_bulk(&["GET", "aof:x"]).await, Some("101".into()));
    assert_eq!(c.get_bulk(&["GET", "aof:y"]).await, Some("200".into()));

    drop(data_dir);
}

/// GETEX with a deadline already past deletes the key, and replay must
/// not bring it back.
#[tokio::test]
async fn getex_with_a_past_deadline_stays_deleted_after_restart() {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();
    let start = || {
        TestServer::start_with(ServerOptions {
            appendonly: true,
            data_dir_path: Some(path.clone()),
            ..Default::default()
        })
    };

    {
        let server = start();
        let mut c = server.connect().await;
        c.ok(&["SET", "k", "v"]).await;
        assert_eq!(
            c.get_bulk(&["GETEX", "k", "PXAT", "1"]).await,
            Some("v".into())
        );
        assert_eq!(c.get_bulk(&["GET", "k"]).await, None);
    }

    let server = start();
    let mut c = server.connect().await;
    assert_eq!(c.get_bulk(&["GET", "k"]).await, None);
}

#[tokio::test]
async fn info_persistence_reports_accurate_status_and_timestamps() {
    // Non-persistent server reports persistence_enabled:0 and rejects BGSAVE/BGREWRITEAOF.
    {
        let server = TestServer::start();
        let mut c = server.connect().await;
        let info = c.get_bulk(&["INFO", "persistence"]).await.unwrap();
        assert_eq!(parse_info_field(&info, "persistence_enabled"), Some("0"));
        assert_eq!(parse_info_field(&info, "aof_enabled"), Some("0"));
        assert_eq!(parse_info_field(&info, "rdb_bgsave_in_progress"), Some("0"));
        assert_eq!(
            parse_info_field(&info, "aof_rewrite_in_progress"),
            Some("0")
        );
        assert_eq!(
            parse_info_field(&info, "rdb_last_bgsave_status"),
            Some("ok")
        );
        assert_eq!(parse_info_field(&info, "rdb_last_save_time"), Some("0"));

        let err = c.err(&["BGSAVE"]).await;
        assert!(err.contains("persistence not configured"), "{err}");
        let err = c.err(&["BGREWRITEAOF"]).await;
        assert!(err.contains("persistence not configured"), "{err}");
    }

    // Persistent server reports accurate flags, status, and LASTSAVE timestamp.
    let server = TestServer::start_with(ServerOptions {
        appendonly: true,
        ..Default::default()
    });
    let mut c = server.connect().await;
    let info = c.get_bulk(&["INFO", "persistence"]).await.unwrap();
    assert_eq!(parse_info_field(&info, "persistence_enabled"), Some("1"));
    assert_eq!(parse_info_field(&info, "aof_enabled"), Some("1"));
    assert_eq!(parse_info_field(&info, "rdb_last_save_time"), Some("0"));

    c.ok(&["SET", "info:k", "v"]).await;
    let resp = c.cmd(&["BGSAVE"]).await;
    assert_eq!(resp, Frame::Simple("Background saving started".into()));
    let info = wait_info_flag_zero(&mut c, "rdb_bgsave_in_progress").await;
    assert_eq!(
        parse_info_field(&info, "rdb_last_bgsave_status"),
        Some("ok")
    );
    let save_time: i64 = parse_info_field(&info, "rdb_last_save_time")
        .unwrap()
        .parse()
        .unwrap();
    assert!(save_time > 0, "expected positive rdb_last_save_time");
    assert_eq!(c.get_int(&["LASTSAVE"]).await, save_time);

    let resp = c.cmd(&["BGREWRITEAOF"]).await;
    assert_eq!(
        resp,
        Frame::Simple("Background append only file rewriting started".into())
    );
    let info = wait_info_flag_zero(&mut c, "aof_rewrite_in_progress").await;
    assert_eq!(
        parse_info_field(&info, "aof_last_bgrewrite_status"),
        Some("ok")
    );
}

/// Runs concurrent `SET`, `DEL`, `INCR`, `HSET`, `LPUSH`, and new key creations
/// while `BGSAVE` or `BGREWRITEAOF` is actively executing, then SIGKILLs and
/// restarts the server to verify ZERO lost writes.
async fn run_concurrent_mutations_with_aof(command: &str, progress_field: &str) {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();
    let start = || {
        TestServer::start_with(ServerOptions {
            appendonly: true,
            appendfsync: Some("always"),
            data_dir_path: Some(path.clone()),
            shards: Some(2),
            ..Default::default()
        })
    };

    const PRE_KEYS: usize = 1000;

    {
        let server = start();
        let mut c = server.connect().await;

        // Pre-populate dataset across strings, counters, hashes, and lists.
        for i in 0..PRE_KEYS {
            c.ok(&["SET", &format!("k:{i}"), &format!("orig:{i}")])
                .await;
        }
        c.ok(&["SET", "cnt", "100"]).await;
        c.get_int(&["HSET", "h:1", "f1", "old", "f2", "keep"]).await;
        c.get_int(&["LPUSH", "l:1", "a", "b"]).await;

        let resp = c.cmd(&[command]).await;
        assert!(matches!(resp, Frame::Simple(_)), "unexpected {resp:?}");

        // Immediately hammer concurrent writes from multiple connections while
        // the background operation streams entries and fsyncs on worker threads.
        let mut writer1 = server.connect().await;
        let mut writer2 = server.connect().await;

        let t1 = tokio::spawn(async move {
            for i in 0..250 {
                writer1
                    .ok(&["SET", &format!("k:{i}"), &format!("mut:{i}")])
                    .await;
            }
            for i in 250..500 {
                writer1.get_int(&["DEL", &format!("k:{i}")]).await;
            }
            for i in 0..50 {
                writer1.get_int(&["INCR", "cnt"]).await;
                writer1
                    .ok(&["SET", &format!("new:{i}"), &format!("post:{i}")])
                    .await;
            }
        });

        let t2 = tokio::spawn(async move {
            writer2
                .get_int(&["HSET", "h:1", "f1", "new_val", "f3", "added"])
                .await;
            for i in 0..20 {
                writer2
                    .get_int(&["LPUSH", "l:1", &format!("item:{i}")])
                    .await;
            }
            for i in 50..100 {
                writer2
                    .ok(&["SET", &format!("new:{i}"), &format!("post:{i}")])
                    .await;
            }
        });

        t1.await.unwrap();
        t2.await.unwrap();

        let info = wait_info_flag_zero(&mut c, progress_field).await;
        if command == "BGSAVE" {
            assert_eq!(
                parse_info_field(&info, "rdb_last_bgsave_status"),
                Some("ok")
            );
        } else {
            assert_eq!(
                parse_info_field(&info, "aof_last_bgrewrite_status"),
                Some("ok")
            );
        }
    }

    // Restart from disk and verify every single mutation survived.
    let server = start();
    let mut c = server.connect().await;

    for i in 0..250 {
        assert_eq!(
            c.get_bulk(&["GET", &format!("k:{i}")]).await,
            Some(format!("mut:{i}"))
        );
    }
    for i in 250..500 {
        assert_eq!(c.get_bulk(&["GET", &format!("k:{i}")]).await, None);
    }
    for i in 500..PRE_KEYS {
        assert_eq!(
            c.get_bulk(&["GET", &format!("k:{i}")]).await,
            Some(format!("orig:{i}"))
        );
    }
    for i in 0..100 {
        assert_eq!(
            c.get_bulk(&["GET", &format!("new:{i}")]).await,
            Some(format!("post:{i}"))
        );
    }
    assert_eq!(c.get_bulk(&["GET", "cnt"]).await, Some("150".into()));
    assert_eq!(
        c.get_bulk(&["HGET", "h:1", "f1"]).await,
        Some("new_val".into())
    );
    assert_eq!(
        c.get_bulk(&["HGET", "h:1", "f2"]).await,
        Some("keep".into())
    );
    assert_eq!(
        c.get_bulk(&["HGET", "h:1", "f3"]).await,
        Some("added".into())
    );
    assert_eq!(c.get_int(&["LLEN", "l:1"]).await, 22);

    drop(data_dir);
}

#[tokio::test]
async fn bgsave_concurrent_mutations_and_recovery_aof() {
    run_concurrent_mutations_with_aof("BGSAVE", "rdb_bgsave_in_progress").await;
}

#[tokio::test]
async fn bgrewriteaof_concurrent_mutations_and_recovery_aof() {
    run_concurrent_mutations_with_aof("BGREWRITEAOF", "aof_rewrite_in_progress").await;
}

#[tokio::test]
async fn bgsave_concurrent_flushdb_preserves_post_flush_writes_with_aof() {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();
    let start = || {
        TestServer::start_with(ServerOptions {
            appendonly: true,
            appendfsync: Some("always"),
            data_dir_path: Some(path.clone()),
            shards: Some(2),
            ..Default::default()
        })
    };

    {
        let server = start();
        let mut c = server.connect().await;
        for i in 0..800 {
            c.ok(&["SET", &format!("pre:{i}"), &format!("v:{i}")]).await;
        }

        let resp = c.cmd(&["BGSAVE"]).await;
        assert_eq!(resp, Frame::Simple("Background saving started".into()));

        // Immediately FLUSHDB and write new keys while BGSAVE is active.
        c.ok(&["FLUSHDB"]).await;
        c.ok(&["SET", "survivor:1", "alive"]).await;
        c.ok(&["SET", "survivor:2", "still_alive"]).await;

        let info = wait_info_flag_zero(&mut c, "rdb_bgsave_in_progress").await;
        assert_eq!(
            parse_info_field(&info, "rdb_last_bgsave_status"),
            Some("ok")
        );
    }

    let server = start();
    let mut c = server.connect().await;
    assert_eq!(c.get_int(&["DBSIZE"]).await, 2);
    assert_eq!(
        c.get_bulk(&["GET", "survivor:1"]).await,
        Some("alive".into())
    );
    assert_eq!(
        c.get_bulk(&["GET", "survivor:2"]).await,
        Some("still_alive".into())
    );
    assert_eq!(c.get_bulk(&["GET", "pre:0"]).await, None);

    drop(data_dir);
}

#[tokio::test]
async fn bgsave_snapshot_only_preserves_point_in_time_under_concurrent_mutations_and_flushdb() {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();

    const PRE_KEYS: usize = 800;

    {
        // Snapshot-only mode: --data-dir WITHOUT --appendonly.
        let server = PersistenceServer::start(&path, false, None, None, 2);
        let mut c = server.connect().await;

        let info = c.get_bulk(&["INFO", "persistence"]).await.unwrap();
        assert_eq!(parse_info_field(&info, "persistence_enabled"), Some("1"));
        assert_eq!(parse_info_field(&info, "aof_enabled"), Some("0"));

        for i in 0..PRE_KEYS {
            c.ok(&["SET", &format!("pit:{i}"), &format!("t0:{i}")])
                .await;
        }
        c.ok(&["SET", "pit:cnt", "42"]).await;
        c.get_int(&["HSET", "pit:hash", "f", "orig"]).await;
        c.get_int(&["LPUSH", "pit:list", "one"]).await;

        let resp = c.cmd(&["BGSAVE"]).await;
        assert_eq!(resp, Frame::Simple("Background saving started".into()));

        // Immediately overwrite, increment, delete, push, create new keys, and FLUSHDB!
        for i in 0..200 {
            c.ok(&["SET", &format!("pit:{i}"), &format!("mutated:{i}")])
                .await;
        }
        for i in 200..400 {
            c.get_int(&["DEL", &format!("pit:{i}")]).await;
        }
        c.get_int(&["INCR", "pit:cnt"]).await;
        c.get_int(&["HSET", "pit:hash", "f", "changed"]).await;
        c.get_int(&["LPUSH", "pit:list", "two"]).await;
        c.ok(&["SET", "post:new", "must_not_be_in_snapshot"]).await;
        c.ok(&["FLUSHDB"]).await;
        c.ok(&["SET", "post:after_flush", "nope"]).await;

        let info = c.wait_flag_zero("rdb_bgsave_in_progress").await;
        assert_eq!(
            parse_info_field(&info, "rdb_last_bgsave_status"),
            Some("ok")
        );
    }

    // Restart in snapshot-only mode: MUST see the exact T_0 point-in-time state!
    let server = PersistenceServer::start(&path, false, None, None, 2);
    let mut c = server.connect().await;

    for i in 0..PRE_KEYS {
        assert_eq!(
            c.get_bulk(&["GET", &format!("pit:{i}")]).await,
            Some(format!("t0:{i}")),
            "snapshot-only recovery mismatch for pit:{i}"
        );
    }
    assert_eq!(c.get_bulk(&["GET", "pit:cnt"]).await, Some("42".into()));
    assert_eq!(
        c.get_bulk(&["HGET", "pit:hash", "f"]).await,
        Some("orig".into())
    );
    assert_eq!(c.get_int(&["LLEN", "pit:list"]).await, 1);
    assert_eq!(c.get_bulk(&["GET", "post:new"]).await, None);
    assert_eq!(c.get_bulk(&["GET", "post:after_flush"]).await, None);

    drop(data_dir);
}

#[tokio::test]
async fn concurrent_bgsave_and_bgrewriteaof_are_rejected_while_in_progress() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = PersistenceServer::start(data_dir.path(), true, Some("no"), None, 2);
    let mut c = server.connect().await;

    // Populate ~12 MiB across 192 keys so writing + fsyncing the snapshot takes
    // long enough for concurrent BGSAVE / BGREWRITEAOF calls to observe it active.
    let payload = "x".repeat(64 * 1024);
    for chunk in 0..12 {
        let mut args: Vec<String> = Vec::with_capacity(33);
        args.push("MSET".into());
        for j in 0..16 {
            let idx = chunk * 16 + j;
            args.push(format!("big:{idx}"));
            args.push(payload.clone());
        }
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        c.ok(&refs).await;
    }

    // Pipeline two BGSAVE commands back-to-back on the same connection so the
    // second executes immediately after the first claims bgsave_in_progress.
    c.send_cmd(&["BGSAVE"]).await;
    c.send_cmd(&["BGSAVE"]).await;
    let first = c.read_frame().await;
    let second = c.read_frame().await;
    assert_eq!(first, Frame::Simple("Background saving started".into()));
    assert!(
        matches!(second, Frame::Error(ref msg) if msg.contains("Background save already in progress")),
        "expected concurrent BGSAVE rejection, got {second:?}"
    );

    // While BGSAVE runs, normal commands remain served immediately.
    c.ok(&["SET", "hot:ping", "pong"]).await;
    assert_eq!(c.get_bulk(&["GET", "hot:ping"]).await, Some("pong".into()));

    let info = c.wait_flag_zero("rdb_bgsave_in_progress").await;
    assert_eq!(
        parse_info_field(&info, "rdb_last_bgsave_status"),
        Some("ok")
    );

    // Repeat for BGREWRITEAOF: back-to-back pipelined commands must reject the second.
    c.send_cmd(&["BGREWRITEAOF"]).await;
    c.send_cmd(&["BGREWRITEAOF"]).await;
    let first = c.read_frame().await;
    let second = c.read_frame().await;
    assert_eq!(
        first,
        Frame::Simple("Background append only file rewriting started".into())
    );
    assert!(
        matches!(second, Frame::Error(ref msg) if msg.contains("rewriting already in progress")),
        "expected concurrent BGREWRITEAOF rejection, got {second:?}"
    );

    let info = c.wait_flag_zero("aof_rewrite_in_progress").await;
    assert_eq!(
        parse_info_field(&info, "aof_last_bgrewrite_status"),
        Some("ok")
    );
}

#[tokio::test]
async fn encrypted_bgsave_concurrent_mutations_snapshot_only_and_aof() {
    if !server_has_encryption() {
        // Skip when ember-server was built without `--features encryption`.
        return;
    }

    // 1. Encrypted snapshot + AOF with concurrent mutations and FLUSHDB check.
    {
        let key_dir = tempfile::tempdir().unwrap();
        let key_file = write_test_key_file(key_dir.path());
        let data_dir = tempfile::tempdir().unwrap();

        {
            let server =
                PersistenceServer::start(data_dir.path(), true, Some("always"), Some(&key_file), 2);
            let mut c = server.connect().await;
            for i in 0..400 {
                c.ok(&["SET", &format!("ek:{i}"), &format!("v0:{i}")]).await;
            }
            c.ok(&["SET", "ecnt", "10"]).await;

            let resp = c.cmd(&["BGSAVE"]).await;
            assert_eq!(resp, Frame::Simple("Background saving started".into()));

            for i in 0..100 {
                c.ok(&["SET", &format!("ek:{i}"), &format!("v1:{i}")]).await;
            }
            for i in 100..200 {
                c.get_int(&["DEL", &format!("ek:{i}")]).await;
            }
            for _ in 0..15 {
                c.get_int(&["INCR", "ecnt"]).await;
            }
            c.ok(&["SET", "epost", "saved"]).await;

            let info = c.wait_flag_zero("rdb_bgsave_in_progress").await;
            assert_eq!(
                parse_info_field(&info, "rdb_last_bgsave_status"),
                Some("ok")
            );
        }

        let server =
            PersistenceServer::start(data_dir.path(), true, Some("always"), Some(&key_file), 2);
        let mut c = server.connect().await;
        for i in 0..100 {
            assert_eq!(
                c.get_bulk(&["GET", &format!("ek:{i}")]).await,
                Some(format!("v1:{i}"))
            );
        }
        for i in 100..200 {
            assert_eq!(c.get_bulk(&["GET", &format!("ek:{i}")]).await, None);
        }
        for i in 200..400 {
            assert_eq!(
                c.get_bulk(&["GET", &format!("ek:{i}")]).await,
                Some(format!("v0:{i}"))
            );
        }
        assert_eq!(c.get_bulk(&["GET", "ecnt"]).await, Some("25".into()));
        assert_eq!(c.get_bulk(&["GET", "epost"]).await, Some("saved".into()));
    }

    // 2. Encrypted snapshot-only point-in-time verification under concurrent writes.
    {
        let key_dir = tempfile::tempdir().unwrap();
        let key_file = write_test_key_file(key_dir.path());
        let data_dir = tempfile::tempdir().unwrap();

        {
            let server = PersistenceServer::start(data_dir.path(), false, None, Some(&key_file), 2);
            let mut c = server.connect().await;
            for i in 0..400 {
                c.ok(&["SET", &format!("ep:{i}"), &format!("t0:{i}")]).await;
            }

            let resp = c.cmd(&["BGSAVE"]).await;
            assert_eq!(resp, Frame::Simple("Background saving started".into()));

            for i in 0..200 {
                c.ok(&["SET", &format!("ep:{i}"), &format!("mut:{i}")])
                    .await;
            }
            c.ok(&["FLUSHDB"]).await;
            c.ok(&["SET", "ep:post", "after"]).await;

            let info = c.wait_flag_zero("rdb_bgsave_in_progress").await;
            assert_eq!(
                parse_info_field(&info, "rdb_last_bgsave_status"),
                Some("ok")
            );
        }

        let server = PersistenceServer::start(data_dir.path(), false, None, Some(&key_file), 2);
        let mut c = server.connect().await;
        for i in 0..400 {
            assert_eq!(
                c.get_bulk(&["GET", &format!("ep:{i}")]).await,
                Some(format!("t0:{i}"))
            );
        }
        assert_eq!(c.get_bulk(&["GET", "ep:post"]).await, None);
    }
}

/// Sends `SIGTERM` to `ember-server` mid-`BGSAVE` (with ~12 MiB of data so the
/// background save is genuinely in flight) and verifies:
/// 1. The server drains cleanly and exits with status 0 (even with idle open
///    client sockets and a queued complementary `BGREWRITEAOF` on `op_lock`).
/// 2. No `.snap.tmp` / `.aof.tmp` temp files remain on disk.
/// 3. Restarting recovers the complete snapshot (and all post-`BGSAVE` writes
///    under AOF mode) with zero truncation and zero data loss.
#[cfg(unix)]
#[tokio::test]
async fn sigterm_mid_bgsave_completes_snapshot_gracefully_with_zero_data_loss() {
    const CHUNKS: usize = 12;
    const PER_CHUNK: usize = 16;
    const TOTAL_BIG_KEYS: usize = CHUNKS * PER_CHUNK;
    let payload = "s".repeat(64 * 1024);

    // 1. Snapshot-only mode: verify the full 48 MiB snapshot completes on SIGTERM
    //    (never truncated, never overwritten with a partial snapshot).
    {
        let data_dir = tempfile::tempdir().unwrap();
        {
            let mut server = PersistenceServer::start(data_dir.path(), false, None, None, 2);
            let mut c = server.connect().await;

            // Establish an initial small snapshot on disk first, then overwrite with
            // the large dataset so any partial-rename bug would corrupt/truncate it.
            c.ok(&["SET", "seed", "initial"]).await;
            assert_eq!(
                c.cmd(&["BGSAVE"]).await,
                Frame::Simple("Background saving started".into())
            );
            c.wait_flag_zero("rdb_bgsave_in_progress").await;

            for chunk in 0..CHUNKS {
                let mut args: Vec<String> = Vec::with_capacity(1 + PER_CHUNK * 2);
                args.push("MSET".into());
                for j in 0..PER_CHUNK {
                    let idx = chunk * PER_CHUNK + j;
                    args.push(format!("sig:{idx}"));
                    args.push(payload.clone());
                }
                let refs: Vec<&str> = args.iter().map(String::as_str).collect();
                c.ok(&refs).await;
            }

            // Trigger BGSAVE and immediately send SIGTERM while it is in flight.
            assert_eq!(
                c.cmd(&["BGSAVE"]).await,
                Frame::Simple("Background saving started".into())
            );
            let exit = server.sigterm_and_wait(Duration::from_secs(15));
            assert!(
                exit.success(),
                "expected graceful exit 0 after SIGTERM mid-BGSAVE, got {exit}"
            );
        }

        // Verify no leftover temp files remain.
        for entry in std::fs::read_dir(data_dir.path()).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !name.ends_with(".tmp"),
                "leftover temp file after graceful shutdown: {name}"
            );
        }

        // Restart in snapshot-only mode and verify every key and payload length.
        let server = PersistenceServer::start(data_dir.path(), false, None, None, 2);
        let mut c = server.connect().await;
        assert_eq!(c.get_int(&["DBSIZE"]).await, (TOTAL_BIG_KEYS + 1) as i64);
        assert_eq!(c.get_bulk(&["GET", "seed"]).await, Some("initial".into()));
        for idx in [0, 1, 127, TOTAL_BIG_KEYS / 2, TOTAL_BIG_KEYS - 1] {
            let val = c.get_bulk(&["GET", &format!("sig:{idx}")]).await;
            assert_eq!(val.as_deref(), Some(payload.as_str()), "mismatch at {idx}");
        }
    }

    // 2. Snapshot + AOF mode with post-BGSAVE mutations AND a queued complementary
    //    BGREWRITEAOF waiting on `op_lock`: SIGTERM must not hang, must complete
    //    the in-flight BGSAVE + re-anchor AOF with all post-start writes.
    {
        let data_dir = tempfile::tempdir().unwrap();
        {
            let mut server =
                PersistenceServer::start(data_dir.path(), true, Some("always"), None, 2);
            let mut c = server.connect().await;

            for chunk in 0..CHUNKS {
                let mut args: Vec<String> = Vec::with_capacity(1 + PER_CHUNK * 2);
                args.push("MSET".into());
                for j in 0..PER_CHUNK {
                    let idx = chunk * PER_CHUNK + j;
                    args.push(format!("aofsig:{idx}"));
                    args.push(payload.clone());
                }
                let refs: Vec<&str> = args.iter().map(String::as_str).collect();
                c.ok(&refs).await;
            }

            // Start BGSAVE, immediately queue complementary BGREWRITEAOF, apply
            // post-start writes, then immediately send SIGTERM while in flight.
            assert_eq!(
                c.cmd(&["BGSAVE"]).await,
                Frame::Simple("Background saving started".into())
            );
            assert_eq!(
                c.cmd(&["BGREWRITEAOF"]).await,
                Frame::Simple("Background append only file rewriting started".into())
            );
            for i in 0..25 {
                c.ok(&["SET", &format!("post:{i}"), &format!("val:{i}")])
                    .await;
            }
            c.get_int(&["INCR", "post:counter"]).await;
            c.get_int(&["INCR", "post:counter"]).await;

            let exit = server.sigterm_and_wait(Duration::from_secs(15));
            assert!(
                exit.success(),
                "expected graceful exit 0 after SIGTERM mid-BGSAVE+queued BGREWRITEAOF, got {exit}"
            );
        }

        for entry in std::fs::read_dir(data_dir.path()).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !name.ends_with(".tmp"),
                "leftover temp file after graceful shutdown: {name}"
            );
        }

        // Restart and verify ALL pre-BGSAVE keys AND ALL post-BGSAVE writes survived.
        let server = PersistenceServer::start(data_dir.path(), true, Some("always"), None, 2);
        let mut c = server.connect().await;
        assert_eq!(
            c.get_int(&["DBSIZE"]).await,
            (TOTAL_BIG_KEYS + 25 + 1) as i64
        );
        for idx in [0, 100, TOTAL_BIG_KEYS / 2, TOTAL_BIG_KEYS - 1] {
            let val = c.get_bulk(&["GET", &format!("aofsig:{idx}")]).await;
            assert_eq!(val.as_deref(), Some(payload.as_str()), "mismatch at {idx}");
        }
        for i in 0..25 {
            assert_eq!(
                c.get_bulk(&["GET", &format!("post:{i}")]).await,
                Some(format!("val:{i}"))
            );
        }
        assert_eq!(c.get_bulk(&["GET", "post:counter"]).await, Some("2".into()));
    }
}

#[tokio::test]
async fn post_snapshot_persist_and_expired_key_reuse_survive_restart() {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();

    {
        let server = PersistenceServer::start(&path, true, Some("always"), None, 2);
        let mut c = server.connect().await;

        let info = c.get_bulk(&["INFO", "persistence"]).await.unwrap();
        assert_eq!(parse_info_field(&info, "aof_failing"), Some("0"));
        assert_eq!(parse_info_field(&info, "aof_sync_failed"), Some("0"));

        // Short-TTL keys captured in BGSAVE, then extended/persisted in post-snapshot AOF.
        c.ok(&["SET", "persisted_k", "keep_forever", "PX", "400"])
            .await;
        c.ok(&["SET", "extended_k", "keep_longer", "PX", "400"])
            .await;
        c.ok(&["SET", "ephemeral_k", "must_expire", "PX", "400"])
            .await;
        assert_eq!(
            c.cmd(&["BGSAVE"]).await,
            Frame::Simple("Background saving started".into())
        );
        let info = c.wait_flag_zero("rdb_bgsave_in_progress").await;
        assert_eq!(
            parse_info_field(&info, "rdb_last_bgsave_status"),
            Some("ok")
        );
        assert_eq!(c.get_int(&["PERSIST", "persisted_k"]).await, 1);
        assert_eq!(c.get_int(&["EXPIRE", "extended_k", "3600"]).await, 1);

        // Keys that expire and are immediately reused with INCR / LPUSH.
        c.ok(&["SET", "reuse_ctr", "41", "PX", "120"]).await;
        c.ok(&["SET", "reuse_list", "old_string", "PX", "120"])
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(c.get_int(&["INCR", "reuse_ctr"]).await, 1);
        assert_eq!(c.get_int(&["LPUSH", "reuse_list", "fresh"]).await, 1);
    }

    // Wait past the original 400ms snapshot TTL before restarting.
    tokio::time::sleep(Duration::from_millis(350)).await;

    let server = PersistenceServer::start(&path, true, Some("always"), None, 2);
    let mut c = server.connect().await;
    assert_eq!(
        c.get_bulk(&["GET", "persisted_k"]).await,
        Some("keep_forever".into())
    );
    assert_eq!(
        c.get_bulk(&["GET", "extended_k"]).await,
        Some("keep_longer".into())
    );
    assert_eq!(c.get_bulk(&["GET", "ephemeral_k"]).await, None);
    assert_eq!(c.get_bulk(&["GET", "reuse_ctr"]).await, Some("1".into()));
    assert_eq!(
        c.cmd(&["LRANGE", "reuse_list", "0", "-1"]).await,
        Frame::Array(vec![Frame::Bulk(bytes::Bytes::from_static(b"fresh"))])
    );

    drop(data_dir);
}
