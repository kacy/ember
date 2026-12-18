//! Test helpers for spawning an ember-server and sending commands.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::{TcpListener, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use ember_protocol::{parse_frame, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// An ember-server subprocess managed by the test harness.
pub struct TestServer {
    child: Child,
    pub port: u16,
    /// TLS port, populated when the server was started with TLS options.
    pub tls_port: Option<u16>,
    /// gRPC port, populated when the server was started with `grpc: true`.
    pub grpc_port: Option<u16>,
    _data_dir: Option<tempfile::TempDir>,
    /// Temp config file passed via `--config`, removed on drop.
    _temp_config: Option<tempfile::TempPath>,
    /// Temp file holding server stderr for diagnostics on failure.
    stderr_path: Option<PathBuf>,
}

/// Options for starting a test server.
#[derive(Default)]
pub struct ServerOptions {
    pub requirepass: Option<String>,
    pub appendonly: bool,
    /// The AOF fsync policy when `appendonly` is set. Defaults to "always".
    pub appendfsync: Option<&'static str>,
    /// Owned temp directory (cleaned up when the server drops).
    pub data_dir: Option<tempfile::TempDir>,
    /// Use an existing path without taking ownership.
    /// If both `data_dir` and `data_dir_path` are set, `data_dir_path` wins.
    pub data_dir_path: Option<PathBuf>,
    /// Start with cluster support enabled.
    pub cluster_enabled: bool,
    /// Bootstrap as a single-node cluster owning all 16384 slots.
    pub cluster_bootstrap: bool,
    /// Enable protobuf value storage.
    pub protobuf: bool,
    /// Number of shards (defaults to 2 for test coverage).
    pub shards: Option<usize>,
    /// PEM certificate file for the TLS listener (requires tls_key_file).
    pub tls_cert_file: Option<PathBuf>,
    /// PEM private key file for the TLS listener (requires tls_cert_file).
    pub tls_key_file: Option<PathBuf>,
    /// Shared cluster secret (--cluster-auth-pass).
    pub cluster_auth_pass: Option<String>,
    /// Failure-detection timeout in ms (--cluster-node-timeout).
    /// Lower values make failover tests converge faster.
    pub cluster_node_timeout_ms: Option<u64>,
    /// Seconds before an idle connection is closed (--idle-timeout-secs).
    pub idle_timeout_secs: Option<u64>,
    /// Start the gRPC listener on a free port. When false, gRPC is disabled
    /// so test servers don't compete for the default port.
    pub grpc: bool,
    /// Most concurrent client connections (--maxclients).
    pub maxclients: Option<usize>,
    /// Events the replication broadcast channel holds
    /// (`replication-broadcast-capacity`, set through a config file).
    pub replication_broadcast_capacity: Option<usize>,
}

impl TestServer {
    /// Starts a new ember-server on a random port.
    ///
    /// Blocks until the server is accepting connections (up to 5 seconds).
    pub fn start() -> Self {
        Self::start_with(ServerOptions::default())
    }

    /// Starts a new ember-server with custom options.
    pub fn start_with(opts: ServerOptions) -> Self {
        let binary = server_binary();

        // cluster servers bind data (port), gossip (port + 1), and
        // replication (port + 1 + 2 = port + 3). reserve 4 consecutive
        // ports so adjacent cluster nodes never collide.
        let port = if opts.cluster_enabled {
            allocate_ports(4)
        } else {
            find_free_port()
        };

        let mut cmd = Command::new(&binary);
        cmd.arg("--port").arg(port.to_string());
        cmd.arg("--host").arg("127.0.0.1");
        cmd.arg("--shards")
            .arg(opts.shards.unwrap_or(2).to_string());
        cmd.env("RUST_LOG", "error");

        if let Some(ref pass) = opts.requirepass {
            cmd.arg("--requirepass").arg(pass);
        }

        if opts.protobuf {
            cmd.arg("--protobuf");
        }

        let stderr_path = if opts.cluster_enabled {
            cmd.arg("--cluster-enabled");
            // use a small offset so the gossip port stays in valid u16 range.
            // random test ports are often >55000, and the default offset (+10000)
            // would overflow past 65535.
            cmd.arg("--cluster-port-offset").arg("1");
            // capture stderr so we can diagnose crashes on CI
            cmd.env("RUST_LOG", "info");
            let path = std::env::temp_dir().join(format!("ember-test-{port}.log"));
            let file = std::fs::File::create(&path).ok();
            if let Some(f) = file {
                cmd.stderr(std::process::Stdio::from(f));
                Some(path)
            } else {
                None
            }
        } else {
            None
        };
        if opts.cluster_bootstrap {
            cmd.arg("--cluster-bootstrap");
        }
        if let Some(ref pass) = opts.cluster_auth_pass {
            cmd.arg("--cluster-auth-pass").arg(pass);
        }
        if let Some(timeout_ms) = opts.cluster_node_timeout_ms {
            cmd.arg("--cluster-node-timeout")
                .arg(timeout_ms.to_string());
        }
        if let Some(secs) = opts.idle_timeout_secs {
            cmd.arg("--idle-timeout-secs").arg(secs.to_string());
        }
        if let Some(max) = opts.maxclients {
            cmd.arg("--maxclients").arg(max.to_string());
        }
        let temp_config = if let Some(capacity) = opts.replication_broadcast_capacity {
            let mut file = tempfile::Builder::new()
                .prefix(&format!("ember-test-{port}-"))
                .suffix(".toml")
                .tempfile()
                .expect("failed to create the test config");
            write!(
                file,
                "[engine]\nreplication-broadcast-capacity = {capacity}\n"
            )
            .expect("failed to write the test config");
            let path = file.into_temp_path();
            cmd.arg("--config").arg(&*path);
            Some(path)
        } else {
            None
        };

        let data_dir = if opts.appendonly || opts.cluster_enabled {
            if opts.appendonly {
                cmd.arg("--appendonly");
                cmd.arg("--appendfsync")
                    .arg(opts.appendfsync.unwrap_or("always"));
            }

            if let Some(ref path) = opts.data_dir_path {
                cmd.arg("--data-dir").arg(path);
                None // caller manages the directory lifetime
            } else {
                let dir = opts
                    .data_dir
                    .unwrap_or_else(|| tempfile::tempdir().unwrap());
                cmd.arg("--data-dir").arg(dir.path());
                Some(dir)
            }
        } else {
            None
        };

        // TLS: allocate a separate port and pass cert/key files
        let tls_port = if let (Some(cert), Some(key)) = (&opts.tls_cert_file, &opts.tls_key_file) {
            let tp = find_free_port();
            cmd.arg("--tls-port").arg(tp.to_string());
            cmd.arg("--tls-cert-file").arg(cert);
            cmd.arg("--tls-key-file").arg(key);
            Some(tp)
        } else {
            None
        };

        let grpc_port = if opts.grpc {
            assert!(
                server_has_grpc(),
                "ember-server was built without gRPC. run `cargo build --features grpc` first."
            );
            let gp = find_free_port();
            cmd.arg("--grpc-port").arg(gp.to_string());
            Some(gp)
        } else {
            // the flag only exists when the server was built with gRPC
            if server_has_grpc() {
                cmd.arg("--no-grpc");
            }
            None
        };

        // stderr is already redirected to a file for cluster servers
        if stderr_path.is_none() {
            cmd.stderr(std::process::Stdio::null());
        }
        let child = cmd
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap_or_else(|e| {
                panic!("failed to spawn ember-server at {}: {e}", binary.display())
            });

        // wait until the server is ready to handle commands (not just TCP open)
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if std::time::Instant::now() > deadline {
                panic!("ember-server failed to start within 5 seconds on port {port}");
            }
            if Self::ping_ready_sync(port) {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }

        // the gRPC listener starts separately, so wait for it too
        if let Some(gp) = grpc_port {
            loop {
                if std::time::Instant::now() > deadline {
                    panic!("ember-server gRPC listener failed to start on port {gp}");
                }
                if std::net::TcpStream::connect(("127.0.0.1", gp)).is_ok() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }

        let server = Self {
            child,
            port,
            tls_port,
            grpc_port,
            _data_dir: data_dir,
            _temp_config: temp_config,
            stderr_path,
        };

        // for bootstrapped cluster nodes, wait until the cluster reports all
        // 16384 slots assigned
        if opts.cluster_bootstrap {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                if std::time::Instant::now() > deadline {
                    panic!("bootstrapped cluster failed to become ready on port {port}");
                }
                if Self::check_cluster_ready_sync(port) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }

        server
    }

    /// Checks if a bootstrapped cluster node is ready by sending CLUSTER INFO
    /// over a blocking TCP connection and looking for `cluster_state:ok`.
    fn check_cluster_ready_sync(port: u16) -> bool {
        let Ok(mut stream) = std::net::TcpStream::connect(format!("127.0.0.1:{port}")) else {
            return false;
        };
        stream
            .set_read_timeout(Some(Duration::from_millis(500)))
            .ok();

        let cmd = b"*2\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n";
        if stream.write_all(cmd).is_err() {
            return false;
        }

        let mut buf = vec![0u8; 4096];
        match stream.read(&mut buf) {
            Ok(n) if n > 0 => {
                let response = String::from_utf8_lossy(&buf[..n]);
                response.contains("cluster_state:ok")
            }
            _ => false,
        }
    }

    /// Sends PING and returns true if the server responds with PONG.
    /// Used as a readiness probe — stronger than a bare TCP connect check
    /// because it confirms the command dispatcher is running.
    fn ping_ready_sync(port: u16) -> bool {
        let Ok(mut stream) = std::net::TcpStream::connect(format!("127.0.0.1:{port}")) else {
            return false;
        };
        stream
            .set_read_timeout(Some(Duration::from_millis(500)))
            .ok();
        if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
            return false;
        }
        let mut buf = vec![0u8; 128];
        match stream.read(&mut buf) {
            Ok(n) if n > 0 => {
                let r = &buf[..n];
                r.starts_with(b"+PONG") || r.starts_with(b"$4\r\nPONG")
            }
            _ => false,
        }
    }

    /// Connects a test client to this server.
    pub async fn connect(&self) -> TestClient {
        TestClient::connect(self.port).await
    }

    /// Kills the server process immediately (SIGKILL), simulating a crash.
    /// Used by failover tests; Drop remains a no-op afterwards.
    pub fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        // check if the server exited before we kill it
        let premature_exit = self.child.try_wait().ok().flatten();
        let _ = self.child.kill();
        let _ = self.child.wait();

        // dump stderr on premature exit to help diagnose CI failures
        if let Some(status) = premature_exit {
            if let Some(ref path) = self.stderr_path {
                let log = std::fs::read_to_string(path).unwrap_or_default();
                if !log.is_empty() {
                    eprintln!(
                        "--- ember-server port {} exited with {status} ---\n{log}\n---",
                        self.port
                    );
                }
            }
        }

        // clean up log file
        if let Some(ref path) = self.stderr_path {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// A minimal RESP3 client for integration testing.
pub struct TestClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl TestClient {
    async fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .unwrap_or_else(|e| panic!("failed to connect to 127.0.0.1:{port}: {e}"));
        Self {
            stream,
            buf: BytesMut::with_capacity(4096),
        }
    }

    /// Writes raw bytes to the server without reading a reply.
    pub async fn write_raw(&mut self, data: &[u8]) {
        self.stream.write_all(data).await.unwrap();
    }

    /// Sends a command with raw byte arguments and returns the parsed response.
    /// Useful for binary data like protobuf descriptors.
    pub async fn cmd_raw(&mut self, args: &[&[u8]]) -> Frame {
        let parts: Vec<Frame> = args
            .iter()
            .map(|a| Frame::Bulk(Bytes::copy_from_slice(a)))
            .collect();
        let frame = Frame::Array(parts);

        let mut out = BytesMut::new();
        frame.serialize(&mut out);
        self.write_raw(&out).await;

        self.read_frame().await
    }

    /// Sends a command and returns the parsed response frame.
    pub async fn cmd(&mut self, args: &[&str]) -> Frame {
        let raw_args: Vec<&[u8]> = args.iter().map(|a| a.as_bytes()).collect();
        self.cmd_raw(&raw_args).await
    }

    /// Sends a command and extracts the bulk string value.
    pub async fn get_bulk(&mut self, args: &[&str]) -> Option<String> {
        match self.cmd(args).await {
            Frame::Bulk(data) => Some(String::from_utf8_lossy(&data).to_string()),
            Frame::Null => None,
            other => panic!("expected Bulk or Null, got {other:?}"),
        }
    }

    /// Sends a command and extracts the integer value.
    pub async fn get_int(&mut self, args: &[&str]) -> i64 {
        match self.cmd(args).await {
            Frame::Integer(n) => n,
            other => panic!("expected Integer, got {other:?}"),
        }
    }

    /// Sends a command and expects a Simple "OK" response.
    pub async fn ok(&mut self, args: &[&str]) {
        match self.cmd(args).await {
            Frame::Simple(s) if s == "OK" => {}
            other => panic!("expected OK, got {other:?}"),
        }
    }

    /// Sends a command and expects an error response. Returns the error message.
    pub async fn err(&mut self, args: &[&str]) -> String {
        match self.cmd(args).await {
            Frame::Error(msg) => msg,
            other => panic!("expected Error, got {other:?}"),
        }
    }

    /// Waits up to two seconds for the server to close the connection,
    /// skipping any frames it sends first. Returns whether it closed.
    pub async fn closed(&mut self) -> bool {
        let wait = async {
            loop {
                match self.stream.read_buf(&mut self.buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => self.buf.clear(),
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .is_ok()
    }

    /// Reads the next frame from the connection without sending a command.
    /// Useful for pub/sub where the server pushes messages asynchronously.
    pub async fn read_frame(&mut self) -> Frame {
        loop {
            match parse_frame(&self.buf) {
                Ok(Some((frame, consumed))) => {
                    let _ = self.buf.split_to(consumed);
                    return frame;
                }
                Ok(None) => {
                    let n = self.stream.read_buf(&mut self.buf).await.unwrap();
                    if n == 0 {
                        panic!("server closed connection while waiting for frame");
                    }
                }
                Err(e) => panic!("protocol error: {e}"),
            }
        }
    }
}

/// Shared port allocator state for all test servers in this process.
///
/// Tracks both the monotonic cursor used for contiguous cluster port blocks
/// and the set of every port already handed out, so `allocate_ports` and
/// `find_free_port` never return overlapping ports.
struct PortPool {
    next: u16,
    handed_out: BTreeSet<u16>,
}

impl PortPool {
    fn new() -> Self {
        // Seed from the process ID so back-to-back test runs start in a
        // different range and don't collide with recently-exited servers.
        Self {
            next: 10_000 + (std::process::id() as u16 % 20_000),
            handed_out: BTreeSet::new(),
        }
    }
}

fn port_pool() -> MutexGuard<'static, PortPool> {
    static PORTS: OnceLock<Mutex<PortPool>> = OnceLock::new();
    PORTS
        .get_or_init(|| Mutex::new(PortPool::new()))
        .lock()
        .unwrap()
}

/// Allocates a block of `count` consecutive, verified-free ports.
///
/// Uses a monotonic cursor to avoid overlap between tests, skips any port
/// already handed out in this process, and binds each port (TCP and UDP) to
/// confirm availability before returning. Falls back to scanning forward if
/// a port is occupied (e.g. by a CI runner service).
fn allocate_ports(count: u16) -> u16 {
    assert!(count > 0, "must allocate at least one port");

    let mut pool = port_pool();
    for _ in 0..=(u16::MAX / count) {
        let base = pool.next;
        pool.next = base.checked_add(count).unwrap_or(10_000);

        let Some(end) = base.checked_add(count - 1) else {
            continue;
        };
        let range = base..=end;

        if range.clone().any(|p| pool.handed_out.contains(&p)) {
            continue;
        }

        let all_free = range.clone().all(|p| {
            TcpListener::bind(("127.0.0.1", p)).is_ok() && UdpSocket::bind(("127.0.0.1", p)).is_ok()
        });
        if all_free {
            pool.handed_out.extend(range);
            return base;
        }
        // port occupied — cursor already advanced, try the next block
    }

    panic!("failed to allocate {count} consecutive free ports");
}

/// Finds a free TCP port by binding to port 0.
///
/// The OS can return the same port from two separate binds, so ports already
/// handed out in this process are skipped. Otherwise a server could get the
/// same port for two listeners.
fn find_free_port() -> u16 {
    loop {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        if port_pool().handed_out.insert(port) {
            return port;
        }
    }
}

/// Locates a binary in the cargo target directory.
fn find_binary(name: &str) -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    let bin_name = format!("{name}{}", std::env::consts::EXE_SUFFIX);

    // Walk up from the test binary to find the profile output directory
    // (e.g. target/debug/). Works for both legacy target/<profile>/deps/<test>
    // and Cargo 1.100+'s target/<profile>/build/<pkg>/<hash>/out/<test> layout.
    if let Some(found) = exe
        .ancestors()
        .skip(1)
        .map(|dir| dir.join(&bin_name))
        .find(|candidate| candidate.is_file())
    {
        return found;
    }

    panic!(
        "{name} binary not found. run `cargo build` first.\nsearched ancestors of: {}",
        exe.display()
    );
}

/// Locates the ember-server binary in the cargo target directory.
pub fn server_binary() -> PathBuf {
    find_binary("ember-server")
}

/// Reports whether the ember-server binary was built with the grpc feature,
/// by checking its `--help` output once per test run.
fn server_has_grpc() -> bool {
    static HAS_GRPC: OnceLock<bool> = OnceLock::new();
    *HAS_GRPC.get_or_init(|| {
        let out = Command::new(server_binary())
            .arg("--help")
            .output()
            .expect("failed to run ember-server --help");
        String::from_utf8_lossy(&out.stdout).contains("--grpc-port")
    })
}

/// Locates the ember-cli binary in the cargo target directory.
pub fn cli_binary() -> PathBuf {
    find_binary("ember-cli")
}

/// A 3-node local cluster for multi-node integration tests.
///
/// Slot distribution after `init()`:
/// - node 0: slots 0–5460
/// - node 1: slots 5461–10922
/// - node 2: slots 10923–16383
pub struct TestCluster {
    pub nodes: [TestServer; 3],
}

impl TestCluster {
    /// Starts 3 cluster-enabled nodes. Call `init().await` next to form
    /// the cluster and assign slots.
    pub fn start() -> Self {
        let make = || {
            TestServer::start_with(ServerOptions {
                cluster_enabled: true,
                ..Default::default()
            })
        };
        Self {
            nodes: [make(), make(), make()],
        }
    }

    /// Issues CLUSTER MEET and CLUSTER ADDSLOTSRANGE to form a working
    /// 3-node cluster, then sleeps long enough for gossip to propagate
    /// slot assignments to all nodes.
    pub async fn init(&self) {
        let mut c0 = self.connect(0).await;
        let mut c1 = self.connect(1).await;
        let mut c2 = self.connect(2).await;

        // introduce node 1 and 2 to node 0
        c0.ok(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &self.nodes[1].port.to_string(),
        ])
        .await;
        c0.ok(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &self.nodes[2].port.to_string(),
        ])
        .await;

        // assign slots via ADDSLOTSRANGE
        c0.ok(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await;
        c1.ok(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await;
        c2.ok(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await;

        // wait for gossip to deliver slot assignments across all nodes;
        // the protocol period is 1 second so we allow two full periods
        tokio::time::sleep(std::time::Duration::from_millis(2500)).await;
    }

    /// Connects a test client to the node at `idx` (0–2).
    pub async fn connect(&self, idx: usize) -> TestClient {
        self.nodes[idx].connect().await
    }

    /// Returns the data port for node `idx`.
    pub fn port(&self, idx: usize) -> u16 {
        self.nodes[idx].port
    }
}

/// Runs the CLI binary with the given args and captures output.
pub fn run_cli(port: u16, args: &[&str]) -> std::process::Output {
    Command::new(cli_binary())
        .arg("--port")
        .arg(port.to_string())
        .arg("--host")
        .arg("127.0.0.1")
        .args(args)
        .output()
        .expect("failed to run ember-cli")
}
