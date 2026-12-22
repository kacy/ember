//! TCP/TLS server that accepts client connections and spawns handler tasks.
//!
//! Handles graceful shutdown on SIGINT/SIGTERM: stops accepting new
//! connections and waits for in-flight requests to drain before exiting.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ember_core::{Engine, EngineConfig, PreparedShard};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsAcceptor;
use tracing::{error, info, warn};

use crate::acl::SharedAclState;
use crate::cluster::ClusterCoordinator;
use crate::config::{ConfigRegistry, ConnectionLimits};
use crate::connection;
use crate::monitor::MonitorEvent;
use crate::pubsub::PubSubManager;
use crate::replication::ReplicaTracker;
use crate::slowlog::{SlowLog, SlowLogConfig};
use crate::tls::TlsConfig;

/// Default maximum number of concurrent client connections.
const DEFAULT_MAX_CONNECTIONS: usize = 10_000;

/// Timeout for sending a plaintext protected-mode `-DENIED` rejection.
const PROTECTED_MODE_REJECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum number of concurrent protected-mode rejection tasks across all
/// workers. Beyond this cap, offending remote sockets are dropped immediately
/// without spawning a task.
const MAX_PROTECTED_MODE_REJECTS: usize = 64;

/// Kind of server-level background persistence operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BgOpKind {
    BgSave,
    BgRewriteAof,
}

/// Shared state tracking background snapshot (`BGSAVE`) and AOF rewrite
/// (`BGREWRITEAOF`) progress and outcomes across the server.
#[derive(Debug)]
pub(crate) struct BgPersistenceState {
    pub(crate) bgsave_in_progress: AtomicBool,
    pub(crate) aof_rewrite_in_progress: AtomicBool,
    pub(crate) last_bgsave_ok: AtomicBool,
    pub(crate) last_bgrewriteaof_ok: AtomicBool,
    /// Unix timestamp (seconds) of the last successful background save or rewrite.
    pub(crate) last_save_timestamp: AtomicU64,
    /// Serializes shard-level background snapshot runs so `BGSAVE`,
    /// `BGREWRITEAOF`, and periodic snapshots never collide on `.snap.tmp`.
    pub(crate) op_lock: Arc<tokio::sync::Mutex<()>>,
}

impl BgPersistenceState {
    pub(crate) fn new() -> Self {
        Self {
            bgsave_in_progress: AtomicBool::new(false),
            aof_rewrite_in_progress: AtomicBool::new(false),
            last_bgsave_ok: AtomicBool::new(true),
            last_bgrewriteaof_ok: AtomicBool::new(true),
            last_save_timestamp: AtomicU64::new(0),
            op_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub(crate) fn try_claim(&self, kind: BgOpKind) -> bool {
        let flag = match kind {
            BgOpKind::BgSave => &self.bgsave_in_progress,
            BgOpKind::BgRewriteAof => &self.aof_rewrite_in_progress,
        };
        flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn in_progress(&self, kind: BgOpKind) -> bool {
        match kind {
            BgOpKind::BgSave => self.bgsave_in_progress.load(Ordering::Acquire),
            BgOpKind::BgRewriteAof => self.aof_rewrite_in_progress.load(Ordering::Acquire),
        }
    }

    pub(crate) fn last_ok(&self, kind: BgOpKind) -> bool {
        match kind {
            BgOpKind::BgSave => self.last_bgsave_ok.load(Ordering::Acquire),
            BgOpKind::BgRewriteAof => self.last_bgrewriteaof_ok.load(Ordering::Acquire),
        }
    }

    pub(crate) fn last_save_timestamp(&self) -> u64 {
        self.last_save_timestamp.load(Ordering::Relaxed)
    }

    pub(crate) fn record_completion(&self, kind: BgOpKind, ok: bool) {
        if ok {
            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            self.last_save_timestamp.store(ts, Ordering::Relaxed);
        }
        match kind {
            BgOpKind::BgSave => self.last_bgsave_ok.store(ok, Ordering::Release),
            BgOpKind::BgRewriteAof => self.last_bgrewriteaof_ok.store(ok, Ordering::Release),
        }
    }

    pub(crate) fn clear_in_progress(&self, kind: BgOpKind) {
        match kind {
            BgOpKind::BgSave => self.bgsave_in_progress.store(false, Ordering::Release),
            BgOpKind::BgRewriteAof => self.aof_rewrite_in_progress.store(false, Ordering::Release),
        }
    }
}

/// RAII guard ensuring an operation's `in_progress` flag is cleared even if its
/// task exits early or is cancelled on shutdown.
pub(crate) struct BgOpGuard {
    pub(crate) bg: Arc<BgPersistenceState>,
    kind: BgOpKind,
}

impl BgOpGuard {
    pub(crate) fn new(bg: Arc<BgPersistenceState>, kind: BgOpKind) -> Self {
        Self { bg, kind }
    }
}

impl Drop for BgOpGuard {
    fn drop(&mut self) {
        self.bg.clear_in_progress(self.kind);
    }
}

/// Triggers a background snapshot across all shards and waits for every
/// started shard snapshot to finish, even when some shards fail to start.
pub(crate) async fn run_bg_snapshot(engine: &Engine) -> Result<(), String> {
    match engine.start_background_snapshot().await {
        Ok(done_rxs) => Engine::wait_background_snapshots(done_rxs).await,
        Err((err, started_rxs)) => {
            if !started_rxs.is_empty() {
                let _ = Engine::wait_background_snapshots(started_rxs).await;
            }
            Err(err.to_string())
        }
    }
}

/// Records the outcome of a background persistence operation, then releases
/// `permit` strictly before `guard` clears the `in_progress` flag so queued
/// operations never collide on `.snap.tmp` and a new claim cannot observe a
/// stale lock.
pub(crate) fn complete_bg_op(
    guard: BgOpGuard,
    permit: tokio::sync::OwnedMutexGuard<()>,
    kind: BgOpKind,
    ok: bool,
) {
    guard.bg.record_completion(kind, ok);
    drop(permit);
    drop(guard);
}

/// Lightweight 16-sample ring buffer tracking `instantaneous_ops_per_sec`
/// without any hot-path locking or extra atomics on command execution.
///
/// A background task samples `commands_processed` once per second. Before the
/// first background sample arrives, `ops_per_sec` falls back to
/// `(total_commands / elapsed_secs)` so freshly started servers report a
/// meaningful rate immediately.
#[derive(Debug)]
pub(crate) struct OpsRateTracker {
    inner: Mutex<OpsRateState>,
}

#[derive(Debug)]
struct OpsRateState {
    samples: [u64; 16],
    idx: usize,
    count: usize,
    last_commands: u64,
    last_sampled_at: Instant,
}

impl OpsRateTracker {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(OpsRateState {
                samples: [0; 16],
                idx: 0,
                count: 0,
                last_commands: 0,
                last_sampled_at: Instant::now(),
            }),
        }
    }

    /// Records one 1-second rate sample from the cumulative command counter.
    pub(crate) fn sample(&self, total_commands: u64) {
        let now = Instant::now();
        if let Ok(mut state) = self.inner.lock() {
            let elapsed_ms = now.duration_since(state.last_sampled_at).as_millis() as u64;
            if elapsed_ms == 0 {
                return;
            }
            let delta = total_commands.saturating_sub(state.last_commands);
            let rate = delta.saturating_mul(1000) / elapsed_ms;
            let slot = state.idx;
            state.samples[slot] = rate;
            state.idx = (slot + 1) % state.samples.len();
            if state.count < state.samples.len() {
                state.count += 1;
            }
            state.last_commands = total_commands;
            state.last_sampled_at = now;
        }
    }

    /// Returns the averaged ops/sec across the active samples, or
    /// `(delta_cmds / delta_secs)` before the first tick fires.
    pub(crate) fn ops_per_sec(&self, total_commands: u64) -> u64 {
        let Ok(state) = self.inner.lock() else {
            return 0;
        };
        if state.count > 0 {
            let sum: u128 = state.samples[..state.count]
                .iter()
                .map(|&v| u128::from(v))
                .sum();
            return (sum / state.count as u128) as u64;
        }
        let elapsed = state.last_sampled_at.elapsed().as_secs_f64();
        if elapsed <= 0.0 {
            return 0;
        }
        let delta = total_commands.saturating_sub(state.last_commands);
        (delta as f64 / elapsed).round() as u64
    }
}

/// Metadata for a connected client. Stored in the client registry.
#[derive(Debug)]
pub(crate) struct ClientInfo {
    pub(crate) addr: SocketAddr,
    pub(crate) name: Option<String>,
    pub(crate) connected_at: Instant,
    /// True while this connection is actively in pub/sub subscriber mode.
    pub(crate) is_pubsub: bool,
    /// Signal sent by `CLIENT KILL` to close this connection promptly.
    pub(crate) kill_tx: watch::Sender<bool>,
}

/// Shared server state for INFO and observability.
///
/// Created once at startup and shared (via `Arc`) across all connection
/// handlers. Atomic counters avoid any locking on the hot path.
#[derive(Debug)]
pub(crate) struct ServerContext {
    pub(crate) start_time: Instant,
    pub(crate) version: &'static str,
    pub(crate) shard_count: usize,
    pub(crate) max_connections: usize,
    pub(crate) persistence_enabled: bool,
    pub(crate) aof_enabled: bool,
    pub(crate) metrics_enabled: bool,
    pub(crate) connections_accepted: AtomicU64,
    pub(crate) connections_active: AtomicU64,
    pub(crate) connections_rejected: AtomicU64,
    pub(crate) commands_processed: AtomicU64,
    /// Monotonic high-water mark of `used_memory` in bytes.
    pub(crate) used_memory_peak: AtomicU64,
    /// 16-sample background ring tracker for `instantaneous_ops_per_sec`.
    pub(crate) ops_rate: OpsRateTracker,
    /// The address the server is bound to (for protected mode checks).
    pub(crate) bind_addr: SocketAddr,
    /// Whether protected mode applies. See [`is_protected_mode_violation`].
    pub(crate) protected_mode: bool,
    /// Runtime configuration registry for CONFIG GET/SET.
    pub(crate) config: ConfigRegistry,
    /// Path to the config file loaded at startup (for CONFIG REWRITE).
    pub(crate) config_path: Option<PathBuf>,
    /// Path to the ACL file configured at startup (for ACL SAVE / ACL LOAD).
    pub(crate) acl_path: Option<PathBuf>,
    /// Cluster coordinator, present when --cluster-enabled is set.
    pub(crate) cluster: Option<Arc<ClusterCoordinator>>,
    /// Runtime limits derived from EmberConfig.
    pub(crate) limits: ConnectionLimits,
    /// Memory used bytes, updated by the stats poller.
    ///
    /// Read by the /health endpoint to avoid querying shards per HTTP request.
    pub(crate) memory_used_bytes: AtomicU64,
    /// Broadcast channel for MONITOR subscribers.
    ///
    /// When `sender.receiver_count() == 0`, the per-command check is a
    /// single atomic load, so there is zero overhead when nobody is monitoring.
    pub(crate) monitor_tx: tokio::sync::broadcast::Sender<MonitorEvent>,
    /// Shared ACL state (always active; `default` starts unrestricted unless
    /// `requirepass` or `--aclfile` restricts it).
    pub(crate) acl: SharedAclState,
    /// Live memory limit in bytes. Updated atomically by CONFIG SET maxmemory.
    /// 0 means unlimited. Used by INFO to display the current effective limit.
    pub(crate) max_memory_limit: AtomicU64,
    /// Tracks WAIT-command state: how many records this primary has forwarded
    /// to replicas, and each replica's current acknowledged offset.
    ///
    /// Always present (even without cluster mode) but only meaningful when
    /// there are active replica connections. `write_offset` advances inside
    /// the replication background task with zero overhead on the GET/SET path.
    pub(crate) replica_tracker: Arc<ReplicaTracker>,
    /// Shared background snapshot / AOF rewrite status, timestamps, and serialization lock.
    pub(crate) bg_persistence: Arc<BgPersistenceState>,
    /// Monotonically increasing client ID generator.
    pub(crate) next_client_id: AtomicU64,
    /// Connected client metadata. Only locked on accept, disconnect, and
    /// CLIENT commands; never on the command hot path.
    pub(crate) clients: Mutex<HashMap<u64, ClientInfo>>,
    /// Keyspace notification event flags. 0 = disabled (zero overhead on the hot path).
    /// Updated atomically when CONFIG SET notify-keyspace-events is called.
    pub(crate) keyspace_event_flags: AtomicU32,
    /// Level-triggered phase-1 shutdown signal shared across connections and blocking commands.
    pub(crate) shutdown: watch::Receiver<bool>,
    /// Level-triggered phase-2 shutdown signal sent to shard tasks after listeners
    /// and in-flight connections have drained.
    pub(crate) shard_shutdown: watch::Receiver<bool>,
    /// Notified whenever `connections_active` drops to 0 so graceful shutdown
    /// can drain connections promptly before stopping shard tasks.
    pub(crate) connections_drained: Arc<tokio::sync::Notify>,
    /// Notified whenever a shard task exits (cleanly or via panic) so connections
    /// waiting on reusable shard channels or blocking pops wake immediately
    /// instead of deadlocking.
    pub(crate) shard_exit: Arc<tokio::sync::Notify>,
    /// Number of shard tasks that have exited (incremented alongside
    /// [`shard_exit`](Self::shard_exit) so cold-path liveness checks need only
    /// a single atomic load when all shards are healthy).
    pub(crate) shards_exited: AtomicUsize,
    /// Caps concurrent plaintext protected-mode rejection tasks.
    pub(crate) reject_semaphore: Arc<Semaphore>,
}

impl ServerContext {
    /// Resolves once server shutdown is signaled (or the shutdown sender drops).
    pub(crate) async fn wait_shutdown(&self) {
        let mut rx = self.shutdown.clone();
        wait_shutdown(&mut rx).await;
    }

    /// Resolves once phase-2 shard shutdown is signaled (after listeners and
    /// active connections have drained, or when the sender drops).
    pub(crate) async fn wait_shard_shutdown(&self) {
        let mut rx = self.shard_shutdown.clone();
        wait_shutdown(&mut rx).await;
    }

    /// Records that a shard task exited (cleanly or via panic) and wakes any
    /// waiters monitoring shard liveness.
    pub(crate) fn record_shard_exited(&self) {
        self.shards_exited.fetch_add(1, Ordering::AcqRel);
        self.shard_exit.notify_waiters();
    }

    /// Acquires a `maxclients` semaphore permit, logging and counting a
    /// rejection when the limit is reached.
    pub(crate) fn try_acquire_connection(
        &self,
        semaphore: &Arc<Semaphore>,
        peer: SocketAddr,
        label: &str,
    ) -> Option<OwnedSemaphorePermit> {
        match Arc::clone(semaphore).try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                warn!("connection limit reached, dropping {label} from {peer}");
                self.connections_rejected.fetch_add(1, Ordering::Relaxed);
                if self.metrics_enabled {
                    crate::metrics::on_connection_rejected();
                }
                None
            }
        }
    }

    /// Records a newly accepted connection in atomic counters and metrics.
    pub(crate) fn record_connection_accepted(&self) {
        self.connections_accepted.fetch_add(1, Ordering::Relaxed);
        self.connections_active.fetch_add(1, Ordering::Relaxed);
        if self.metrics_enabled {
            crate::metrics::on_connection_accepted();
        }
    }

    /// Records a closed connection and wakes graceful shutdown waiters when
    /// the last active connection exits.
    pub(crate) fn record_connection_closed(&self) {
        if self.connections_active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.connections_drained.notify_waiters();
        }
        if self.metrics_enabled {
            crate::metrics::on_connection_closed();
        }
    }

    /// Updates `used_memory_peak` monotonically and returns the peak value.
    pub(crate) fn update_memory_peak(&self, used_bytes: u64) -> u64 {
        self.used_memory_peak
            .fetch_max(used_bytes, Ordering::Relaxed)
            .max(used_bytes)
    }

    /// Formats a `client-info` string for `ACL LOG` entries. Only called on
    /// the cold denial path.
    pub(crate) fn format_client_info(
        &self,
        client_id: u64,
        peer_addr: &str,
        username: &str,
    ) -> String {
        let name = if client_id != 0 {
            self.clients
                .lock()
                .ok()
                .and_then(|map| map.get(&client_id).and_then(|c| c.name.clone()))
        } else {
            None
        };
        let name = name.as_deref().unwrap_or("");
        let user = if username.is_empty() {
            "default"
        } else {
            username
        };
        if client_id != 0 {
            format!("id={client_id} addr={peer_addr} name={name} user={user}")
        } else if !peer_addr.is_empty() {
            format!("addr={peer_addr} user={user}")
        } else {
            format!("user={user}")
        }
    }

    /// Marks `client_id` as in/out of pub/sub subscriber mode for `CLIENT KILL TYPE`.
    pub(crate) fn set_client_pubsub(&self, client_id: u64, is_pubsub: bool) {
        if let Ok(mut clients) = self.clients.lock() {
            if let Some(info) = clients.get_mut(&client_id) {
                info.is_pubsub = is_pubsub;
            }
        }
    }

    /// Signals the connection matching `addr` to close (legacy `CLIENT KILL ip:port`).
    /// Returns `true` if a live matching connection was found and signaled.
    pub(crate) fn kill_client_by_addr(&self, addr: &str) -> bool {
        let Ok(clients) = self.clients.lock() else {
            return false;
        };
        for info in clients.values() {
            if info.addr.to_string() == addr && !*info.kill_tx.borrow() {
                let _ = info.kill_tx.send(true);
                return true;
            }
        }
        false
    }

    /// Signals all connections matching the `CLIENT KILL` filter predicates.
    /// Returns the number of connections signaled to close.
    pub(crate) fn kill_clients_filtered(
        &self,
        caller_id: u64,
        id: Option<u64>,
        addr: Option<&str>,
        client_type: Option<ember_protocol::command::ClientType>,
        skip_me: bool,
    ) -> usize {
        use ember_protocol::command::ClientType;
        let Ok(clients) = self.clients.lock() else {
            return 0;
        };
        let mut killed = 0usize;
        for (&cid, info) in clients.iter() {
            if skip_me && cid == caller_id {
                continue;
            }
            if *info.kill_tx.borrow() {
                continue;
            }
            if let Some(target_id) = id {
                if cid != target_id {
                    continue;
                }
            }
            if let Some(target_addr) = addr {
                if info.addr.to_string() != target_addr {
                    continue;
                }
            }
            if let Some(ty) = client_type {
                let matches_type = match ty {
                    ClientType::Normal => !info.is_pubsub,
                    ClientType::PubSub => info.is_pubsub,
                    ClientType::Master | ClientType::Replica => false,
                };
                if !matches_type {
                    continue;
                }
            }
            let _ = info.kill_tx.send(true);
            killed += 1;
        }
        killed
    }

    /// Builds a minimal [`ServerContext`] for unit tests.
    #[cfg(test)]
    pub(crate) fn test_default(acl: SharedAclState) -> Arc<Self> {
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (_shard_shutdown_tx, shard_shutdown) = watch::channel(false);
        Self::test_with_shutdown(acl, shutdown, shard_shutdown)
    }

    /// Builds a minimal [`ServerContext`] for unit tests with explicit phase-1
    /// and phase-2 shutdown receivers.
    #[cfg(test)]
    pub(crate) fn test_with_shutdown(
        acl: SharedAclState,
        shutdown: watch::Receiver<bool>,
        shard_shutdown: watch::Receiver<bool>,
    ) -> Arc<Self> {
        let cfg = crate::config::EmberConfig::default();
        let limits = cfg.connection_limits().unwrap();
        Arc::new(Self {
            start_time: Instant::now(),
            version: env!("CARGO_PKG_VERSION"),
            shard_count: 1,
            max_connections: 16,
            persistence_enabled: false,
            aof_enabled: false,
            metrics_enabled: false,
            connections_accepted: AtomicU64::new(0),
            connections_active: AtomicU64::new(0),
            connections_rejected: AtomicU64::new(0),
            commands_processed: AtomicU64::new(0),
            used_memory_peak: AtomicU64::new(0),
            ops_rate: OpsRateTracker::new(),
            bind_addr: "127.0.0.1:6379".parse().unwrap(),
            protected_mode: false,
            config: cfg.to_registry(),
            config_path: None,
            acl_path: None,
            cluster: None,
            limits,
            memory_used_bytes: AtomicU64::new(0),
            acl,
            monitor_tx: tokio::sync::broadcast::channel(16).0,
            max_memory_limit: AtomicU64::new(0),
            replica_tracker: Arc::new(ReplicaTracker::new()),
            bg_persistence: Arc::new(BgPersistenceState::new()),
            next_client_id: AtomicU64::new(1),
            clients: Mutex::new(HashMap::new()),
            keyspace_event_flags: AtomicU32::new(0),
            shutdown,
            shard_shutdown,
            connections_drained: Arc::new(tokio::sync::Notify::new()),
            shard_exit: Arc::new(tokio::sync::Notify::new()),
            shards_exited: AtomicUsize::new(0),
            reject_semaphore: Arc::new(Semaphore::new(MAX_PROTECTED_MODE_REJECTS)),
        })
    }
}

/// Arguments for [`run`].
pub(crate) struct ServerArgs {
    pub addr: SocketAddr,
    pub shard_count: usize,
    pub config: EngineConfig,
    pub max_connections: Option<usize>,
    pub metrics: Option<(SocketAddr, metrics_exporter_prometheus::PrometheusHandle)>,
    pub slowlog_config: SlowLogConfig,
    pub acl: SharedAclState,
    pub protected_mode: bool,
    pub tls: Option<(SocketAddr, TlsConfig)>,
    pub cluster: Option<Arc<ClusterCoordinator>>,
    pub config_registry: ConfigRegistry,
    pub limits: ConnectionLimits,
    pub config_path: Option<PathBuf>,
    pub acl_path: Option<PathBuf>,
    pub save_interval_secs: u64,
    #[cfg(feature = "grpc")]
    pub grpc_addr: Option<SocketAddr>,
}

/// Tracks how many worker accept loops have stopped during shutdown.
struct AcceptorShutdownTracker {
    stopped: AtomicUsize,
    notify: tokio::sync::Notify,
}

impl AcceptorShutdownTracker {
    fn new() -> Self {
        Self {
            stopped: AtomicUsize::new(0),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn mark_stopped(&self) {
        self.stopped.fetch_add(1, Ordering::AcqRel);
        self.notify.notify_waiters();
    }

    async fn wait_all(&self, expected: usize) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.stopped.load(Ordering::Acquire) >= expected {
                return;
            }
            notified.await;
        }
    }
}

/// Arguments passed to each worker thread's [`worker_main`].
struct WorkerArgs {
    id: usize,
    prepared: PreparedShard,
    addr: Option<SocketAddr>,
    engine: Engine,
    ctx: Arc<ServerContext>,
    slow_log: Arc<SlowLog>,
    pubsub: Arc<PubSubManager>,
    semaphore: Arc<Semaphore>,
    tls: Option<(SocketAddr, TlsAcceptor)>,
    shutdown: watch::Receiver<bool>,
    shard_shutdown: watch::Receiver<bool>,
    acceptors_stopped: Arc<AcceptorShutdownTracker>,
    bound: std::sync::mpsc::Sender<Result<(), String>>,
}

/// An incoming client connection accepted on either the plain TCP or TLS port.
enum AcceptedConn {
    Plain {
        stream: TcpStream,
        peer: SocketAddr,
    },
    Tls {
        stream: TcpStream,
        peer: SocketAddr,
        acceptor: TlsAcceptor,
    },
}

/// Sets nodelay, acquires a semaphore permit, registers the client, and
/// updates connection metrics. Returns `None` if the connection limit was
/// reached (the caller should `continue`).
fn accept_connection(
    stream: &TcpStream,
    peer: SocketAddr,
    ctx: &ServerContext,
    semaphore: &Arc<Semaphore>,
) -> Option<(OwnedSemaphorePermit, u64, watch::Receiver<bool>)> {
    if let Err(e) = stream.set_nodelay(true) {
        warn!("failed to set TCP_NODELAY: {e}");
    }

    let permit = ctx.try_acquire_connection(semaphore, peer, "connection")?;

    let client_id = ctx.next_client_id.fetch_add(1, Ordering::Relaxed);
    let (kill_tx, kill_rx) = watch::channel(false);
    if let Ok(mut clients) = ctx.clients.lock() {
        clients.insert(
            client_id,
            ClientInfo {
                addr: peer,
                name: None,
                connected_at: Instant::now(),
                is_pubsub: false,
                kill_tx,
            },
        );
    }

    ctx.record_connection_accepted();

    Some((permit, client_id, kill_rx))
}

/// Performs TLS handshake with a 10-second timeout to prevent slowloris attacks.
/// Returns `None` on handshake failure or timeout.
pub(crate) async fn tls_handshake(
    acceptor: TlsAcceptor,
    stream: TcpStream,
    peer: SocketAddr,
) -> Option<tokio_rustls::server::TlsStream<TcpStream>> {
    let handshake = tokio::time::timeout(Duration::from_secs(10), acceptor.accept(stream));
    match handshake.await {
        Ok(Ok(tls_stream)) => Some(tls_stream),
        Ok(Err(e)) => {
            warn!("TLS handshake failed from {peer}: {e}");
            None
        }
        Err(_) => {
            warn!("TLS handshake timed out from {peer}");
            None
        }
    }
}

/// Formats the CLIENT LIST output from the client registry.
///
/// Each connected client gets one line with `id`, `addr`, `name`, and `age`
/// (seconds since connection). The output matches redis's key=value format.
pub(crate) fn format_client_list(ctx: &ServerContext) -> String {
    let mut output = String::new();
    if let Ok(clients) = ctx.clients.lock() {
        let now = Instant::now();
        for (id, info) in clients.iter() {
            let age = now.duration_since(info.connected_at).as_secs();
            let name = info.name.as_deref().unwrap_or("");
            use std::fmt::Write;
            let _ = writeln!(output, "id={id} addr={} name={name} age={age}", info.addr);
        }
    }
    output
}

/// Decrements active connection count, removes the client from the
/// registry, and records the close metric.
fn on_connection_done(ctx: &ServerContext, client_id: u64) {
    if let Ok(mut clients) = ctx.clients.lock() {
        clients.remove(&client_id);
    }
    ctx.record_connection_closed();
}

/// RAII guard ensuring connection accounting and semaphore permits are always
/// released when a connection task exits, even on panic or task cancellation.
struct ConnectionGuard {
    ctx: Arc<ServerContext>,
    client_id: u64,
    _permit: OwnedSemaphorePermit,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        on_connection_done(&self.ctx, self.client_id);
    }
}

/// RAII guard recording shard exit and notifying waiting connections if a
/// shard task exits unexpectedly.
struct ShardExitGuard {
    ctx: Arc<ServerContext>,
}

impl Drop for ShardExitGuard {
    fn drop(&mut self) {
        self.ctx.record_shard_exited();
    }
}

/// Bundles the Arc handles cloned into every connection handler task.
///
/// Avoids repeating the same four clone lines on every accepted connection.
struct ConnectionHandles {
    engine: Engine,
    ctx: Arc<ServerContext>,
    slow_log: Arc<SlowLog>,
    pubsub: Arc<PubSubManager>,
}

impl ConnectionHandles {
    fn new(
        engine: &Engine,
        ctx: &Arc<ServerContext>,
        slow_log: &Arc<SlowLog>,
        pubsub: &Arc<PubSubManager>,
    ) -> Self {
        Self {
            engine: engine.clone(),
            ctx: Arc::clone(ctx),
            slow_log: Arc::clone(slow_log),
            pubsub: Arc::clone(pubsub),
        }
    }
}

/// Waits for every shard to load its data. Fails when a shard couldn't
/// read its files, so the server exits instead of running without them.
async fn wait_for_shards(engine: &Engine) -> Result<(), std::io::Error> {
    engine.wait_ready().await.map_err(|_| {
        std::io::Error::other("a shard failed to load its data files; the log has the reason")
    })
}

/// Sends the plaintext RESP protected-mode rejection message and closes the
/// connection. Should only be called for plaintext TCP connections, in a
/// spawned task with a short timeout so slow readers cannot stall the accept loop.
async fn reject_protected_mode(mut stream: TcpStream) {
    let msg = "-DENIED Ember is running in protected mode \
               because no password is set. In this mode \
               connections are only accepted from the loopback \
               interface. Set a password with --requirepass or \
               bind to 127.0.0.1 to resolve this.\r\n";
    let _ = stream.write_all(msg.as_bytes()).await;
    let _ = stream.shutdown().await;
}

/// Joins all spawned worker threads on a blocking thread so the management
/// runtime stays responsive while workers drain.
async fn join_workers(workers: Vec<std::thread::JoinHandle<()>>) {
    let _ = tokio::task::spawn_blocking(move || {
        for (id, handle) in workers.into_iter().enumerate() {
            if let Err(e) = handle.join() {
                error!("worker {id} panicked: {e:?}");
            }
        }
    })
    .await;
}

/// Pins the calling thread to the CPU core matching `worker_id`.
///
/// On Linux, uses `sched_setaffinity` to bind the thread to a single core,
/// reducing L1/L2 cache misses from OS thread migration. On other platforms
/// (macOS, Windows) this is a no-op because macOS lacks thread affinity APIs
/// and the impact is negligible on smaller core counts.
///
/// If `worker_id` exceeds the number of configurable CPUs (typically 1024),
/// pinning is skipped with a warning.
fn pin_to_core(worker_id: usize) {
    #[cfg(target_os = "linux")]
    {
        // CPU_SET indexes into a fixed-size bitset (CPU_SETSIZE, typically
        // 1024). Guard against buffer overflow if worker_id is too large.
        const CPU_SETSIZE: usize = 1024;
        if worker_id >= CPU_SETSIZE {
            tracing::warn!(
                worker_id,
                "worker_id exceeds CPU_SETSIZE ({CPU_SETSIZE}), skipping affinity"
            );
            return;
        }

        // SAFETY: cpu_set_t is a plain C struct with no invariants beyond
        // zeroing. CPU_SET and sched_setaffinity are standard POSIX APIs.
        // We pass tid=0 (current thread) and a properly sized set.
        // worker_id is bounds-checked above against CPU_SETSIZE.
        unsafe {
            let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_SET(worker_id, &mut cpuset);
            let result = libc::sched_setaffinity(0, std::mem::size_of_val(&cpuset), &cpuset);
            if result != 0 {
                let err = std::io::Error::last_os_error();
                tracing::warn!(worker_id, %err, "failed to pin worker to core");
            } else {
                tracing::debug!(worker_id, "pinned to core");
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = worker_id;
    }
}

/// Runs the thread-per-core server: each OS thread owns a single-threaded
/// tokio runtime, an `SO_REUSEPORT` listener, and one pinned shard.
///
/// Management tasks (metrics, gRPC, stats poller, keyspace expiry notifier,
/// automatic snapshots) run on the caller's runtime and exit cleanly on
/// shutdown. Worker threads are joined after shutdown is signaled or on
/// startup failure.
pub(crate) async fn run(args: ServerArgs) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ServerArgs {
        addr,
        shard_count,
        mut config,
        max_connections,
        metrics,
        slowlog_config,
        acl,
        protected_mode,
        tls,
        cluster,
        config_registry,
        limits,
        config_path,
        acl_path,
        save_interval_secs,
        #[cfg(feature = "grpc")]
        grpc_addr,
    } = args;

    // ensure data directory exists if persistence is configured
    if let Some(ref pcfg) = config.persistence {
        std::fs::create_dir_all(&pcfg.data_dir)?;
    }
    // port 0 turns the plaintext listener off. `addr` still gives the bind
    // address for protected mode
    let plain_addr = (addr.port() != 0).then_some(addr);

    let persistence_enabled = config.persistence.is_some();
    let aof_enabled = config.persistence.as_ref().is_some_and(|p| p.append_only);
    let max_memory = config
        .shard
        .max_memory
        .map(|per_shard| per_shard * shard_count);

    // set up the expired-key channel for keyspace notifications
    let (expired_kn_tx, _expired_kn_rx) = tokio::sync::broadcast::channel::<String>(1024);
    config.expired_tx = Some(expired_kn_tx.clone());

    let (engine, prepared_shards) = Engine::prepare(shard_count, config);

    // level-triggered shutdown channel shared by workers, connections, and management tasks
    let (shutdown_tx, shutdown) = watch::channel(false);
    // second-phase shutdown signal sent to shard tasks only after listeners and
    // in-flight connections have drained, allowing shards to finish in-flight
    // background snapshots cleanly before exiting
    let (shard_shutdown_tx, shard_shutdown) = watch::channel(false);
    let acceptors_stopped = Arc::new(AcceptorShutdownTracker::new());

    let replica_tracker = Arc::new(ReplicaTracker::new());

    // wire replication: give the cluster coordinator access to the engine
    // and start the replication server so replicas can connect
    if let Some(ref coordinator) = cluster {
        coordinator.set_engine(Arc::new(engine.clone()));
        coordinator
            .start_replication_server(Arc::clone(&replica_tracker), shutdown_tx.subscribe())
            .await;
        coordinator.resume_replication();
    }

    let max_conn = max_connections.unwrap_or(DEFAULT_MAX_CONNECTIONS);
    let semaphore = Arc::new(Semaphore::new(max_conn));
    let stats_poll_interval = limits.stats_poll_interval;

    let initial_kn_flags = config_registry
        .get_matching("notify-keyspace-events")
        .first()
        .map(|(_, v)| crate::keyspace_notifications::parse_keyspace_event_flags(v))
        .unwrap_or(0);

    let ctx = Arc::new(ServerContext {
        start_time: Instant::now(),
        version: env!("CARGO_PKG_VERSION"),
        shard_count,
        max_connections: max_conn,
        persistence_enabled,
        aof_enabled,
        metrics_enabled: metrics.is_some(),
        connections_accepted: AtomicU64::new(0),
        connections_active: AtomicU64::new(0),
        connections_rejected: AtomicU64::new(0),
        commands_processed: AtomicU64::new(0),
        used_memory_peak: AtomicU64::new(0),
        ops_rate: OpsRateTracker::new(),
        bind_addr: addr,
        protected_mode,
        config: config_registry,
        config_path,
        acl_path,
        cluster,
        limits,
        memory_used_bytes: AtomicU64::new(0),
        acl,
        monitor_tx: tokio::sync::broadcast::channel(256).0,
        max_memory_limit: AtomicU64::new(max_memory.unwrap_or(0) as u64),
        replica_tracker,
        bg_persistence: Arc::new(BgPersistenceState::new()),
        next_client_id: AtomicU64::new(1),
        clients: Mutex::new(HashMap::new()),
        keyspace_event_flags: AtomicU32::new(initial_kn_flags),
        shutdown: shutdown.clone(),
        shard_shutdown: shard_shutdown.clone(),
        connections_drained: Arc::new(tokio::sync::Notify::new()),
        shard_exit: Arc::new(tokio::sync::Notify::new()),
        shards_exited: AtomicUsize::new(0),
        reject_semaphore: Arc::new(Semaphore::new(MAX_PROTECTED_MODE_REJECTS)),
    });

    // management tasks run on the caller's runtime (not the hot path)
    if let Some((metrics_addr, handle)) = metrics {
        crate::metrics::spawn_http_server(
            metrics_addr,
            handle,
            Arc::clone(&ctx),
            shutdown_tx.subscribe(),
        );
        crate::metrics::spawn_stats_poller(
            engine.clone(),
            Arc::clone(&ctx),
            stats_poll_interval,
            shutdown_tx.subscribe(),
        );
    }

    let handles = ConnectionHandles {
        engine: engine.clone(),
        ctx: Arc::clone(&ctx),
        slow_log: Arc::new(SlowLog::new(slowlog_config)),
        pubsub: Arc::new(PubSubManager::new()),
    };

    spawn_expired_key_notifier(
        expired_kn_tx.subscribe(),
        Arc::clone(&handles.pubsub),
        Arc::clone(&ctx),
        shutdown_tx.subscribe(),
    );

    spawn_ops_rate_sampler(Arc::clone(&ctx), shutdown_tx.subscribe());

    if save_interval_secs > 0 {
        spawn_auto_snapshot_task(
            save_interval_secs,
            engine.clone(),
            Arc::clone(&ctx),
            shutdown_tx.subscribe(),
        );
    }

    // Build the shared TLS acceptor (if configured); each worker clones it.
    let tls_acceptor: Option<(SocketAddr, TlsAcceptor)> = match tls.as_ref() {
        Some((tls_addr, tls_config)) => {
            let acceptor = crate::tls::load_tls_acceptor(tls_config)?;
            info!("TLS on {tls_addr} (thread-per-core)");
            Some((*tls_addr, acceptor))
        }
        None => None,
    };

    let workers = start_workers(
        prepared_shards,
        WorkerPoolConfig {
            plain_addr,
            handles: &handles,
            semaphore: &semaphore,
            tls_acceptor,
            shutdown_tx: &shutdown_tx,
            shard_shutdown_tx: &shard_shutdown_tx,
            acceptors_stopped: &acceptors_stopped,
        },
    )
    .await?;

    // Bind gRPC only after workers and shard persistence recovery succeed so
    // gRPC never serves traffic against unrecovered state and bind failures
    // fail server startup cleanly.
    #[cfg(feature = "grpc")]
    let grpc_handle = match grpc_addr {
        Some(grpc_addr) => {
            match start_grpc_server(grpc_addr, &handles, tls.as_ref(), &semaphore, &shutdown_tx)
                .await
            {
                Ok(handle) => Some(handle),
                Err(e) => {
                    abort_workers(workers, &shutdown_tx, &shard_shutdown_tx).await;
                    return Err(e);
                }
            }
        }
        None => None,
    };

    match plain_addr {
        Some(addr) => info!(
            "listening on {addr} with {shard_count} shards, thread-per-core (max {max_conn} connections)"
        ),
        None => info!(
            "plaintext port disabled, serving TLS only with {shard_count} shards, thread-per-core (max {max_conn} connections)"
        ),
    }

    // await shutdown signal on the management runtime
    shutdown_signal().await;
    info!("shutdown signal received, stopping workers...");
    let _ = shutdown_tx.send(true);

    // Wait for listeners and active client connections to drain before stopping
    // shard tasks so in-flight requests and background snapshots finish cleanly.
    const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
    #[cfg(feature = "grpc")]
    if let Some(mut grpc_handle) = grpc_handle {
        if tokio::time::timeout(DRAIN_TIMEOUT, &mut grpc_handle)
            .await
            .is_err()
        {
            warn!("gRPC server did not drain within {DRAIN_TIMEOUT:?}, aborting");
            grpc_handle.abort();
            let _ = grpc_handle.await;
        }
    }
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, acceptors_stopped.wait_all(shard_count)).await;
    wait_connections_drained(&ctx, DRAIN_TIMEOUT).await;

    // Now signal every shard task to drain queued requests, complete any
    // in-flight background snapshot (client BGSAVE/BGREWRITEAOF or auto-rekey),
    // and flush/fsync its AOF before worker runtimes exit.
    let _ = shard_shutdown_tx.send(true);

    join_workers(workers).await;

    info!("all workers stopped");
    Ok(())
}

/// Waits until all active client connections have exited or `timeout` elapses.
async fn wait_connections_drained(ctx: &ServerContext, timeout: Duration) {
    let drain = async {
        loop {
            let notified = ctx.connections_drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if ctx.connections_active.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    };
    let _ = tokio::time::timeout(timeout, drain).await;
}

/// Spawns a lightweight 1-second background sampler for
/// `INFO stats` `instantaneous_ops_per_sec` (16-sample ring, zero hot-path overhead).
fn spawn_ops_rate_sampler(ctx: Arc<ServerContext>, mut shutdown: watch::Receiver<bool>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Consume the immediate first tick so the first sample covers a full second.
        interval.tick().await;
        let stop = wait_shutdown(&mut shutdown);
        tokio::pin!(stop);

        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                _ = interval.tick() => {
                    let total = ctx.commands_processed.load(Ordering::Relaxed);
                    ctx.ops_rate.sample(total);
                }
            }
        }
    });
}

/// Spawns the background task that forwards expired-key broadcasts to pub/sub
/// keyspace notification subscribers.
fn spawn_expired_key_notifier(
    mut expired_rx: tokio::sync::broadcast::Receiver<String>,
    pubsub: Arc<PubSubManager>,
    ctx: Arc<ServerContext>,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let stop = wait_shutdown(&mut shutdown);
        tokio::pin!(stop);

        loop {
            let recv = tokio::select! {
                biased;
                _ = &mut stop => break,
                res = expired_rx.recv() => res,
            };
            match recv {
                Ok(key) => {
                    let flags = ctx.keyspace_event_flags.load(Ordering::Relaxed);
                    if flags != 0 {
                        crate::keyspace_notifications::notify_keyspace_event(
                            flags,
                            crate::keyspace_notifications::FLAG_X,
                            "expired",
                            &key,
                            &pubsub,
                        );
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    warn!("keyspace notification subscriber lagged by {n} messages");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
}

/// Spawns the periodic automatic snapshot task using the non-blocking
/// background snapshot path, skipping cleanly whenever a save or AOF rewrite is
/// already in progress.
fn spawn_auto_snapshot_task(
    save_interval_secs: u64,
    engine: Engine,
    ctx: Arc<ServerContext>,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let interval = Duration::from_secs(save_interval_secs);
        let stop = wait_shutdown(&mut shutdown);
        tokio::pin!(stop);

        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                _ = tokio::time::sleep(interval) => {}
            }
            if !ctx.persistence_enabled {
                continue;
            }
            let bg = &ctx.bg_persistence;
            if bg.in_progress(BgOpKind::BgSave) || bg.in_progress(BgOpKind::BgRewriteAof) {
                continue;
            }
            let Ok(permit) = Arc::clone(&bg.op_lock).try_lock_owned() else {
                continue;
            };
            if !bg.try_claim(BgOpKind::BgSave) {
                drop(permit);
                continue;
            }
            let guard = BgOpGuard::new(Arc::clone(bg), BgOpKind::BgSave);

            let ok = match run_bg_snapshot(&engine).await {
                Ok(()) => {
                    info!(
                        interval = save_interval_secs,
                        "automatic background snapshot completed"
                    );
                    true
                }
                Err(e) => {
                    warn!("automatic background snapshot failed: {e}");
                    false
                }
            };

            complete_bg_op(guard, permit, BgOpKind::BgSave, ok);
        }
    });
}

/// Binds the gRPC listener and spawns the gRPC server task on the management runtime.
#[cfg(feature = "grpc")]
async fn start_grpc_server(
    grpc_addr: SocketAddr,
    handles: &ConnectionHandles,
    tls: Option<&(SocketAddr, TlsConfig)>,
    semaphore: &Arc<Semaphore>,
    shutdown_tx: &watch::Sender<bool>,
) -> Result<tokio::task::JoinHandle<()>, Box<dyn std::error::Error + Send + Sync>> {
    let svc = crate::grpc::EmberService::new(
        handles.engine.clone(),
        Arc::clone(&handles.ctx),
        Arc::clone(&handles.slow_log),
        Arc::clone(&handles.pubsub),
    );
    // gRPC takes the TLS settings of the RESP TLS port, so a server
    // that encrypts RESP doesn't serve gRPC in plaintext
    let tls = match tls {
        Some((_, tls_config)) => Some(crate::tls::load_grpc_acceptor(tls_config)?),
        None => None,
    };
    let with_tls = if tls.is_some() { " with TLS" } else { "" };
    let incoming = crate::grpc::listener::incoming(
        grpc_addr,
        tls,
        Arc::clone(semaphore),
        Arc::clone(&handles.ctx),
        shutdown_tx.subscribe(),
    )
    .await
    .map_err(|e| {
        std::io::Error::new(e.kind(), format!("failed to bind gRPC on {grpc_addr}: {e}"))
    })?;
    info!("gRPC listening on {grpc_addr}{with_tls}");

    let router = tonic::transport::Server::builder()
        .concurrency_limit_per_connection(256)
        .http2_keepalive_interval(Some(Duration::from_secs(30)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .add_service(svc.into_service());
    let mut serve_shutdown = shutdown_tx.subscribe();

    Ok(tokio::spawn(async move {
        let signal = async move {
            let _ = serve_shutdown.wait_for(|&s| s).await;
        };
        if let Err(e) = router.serve_with_incoming_shutdown(incoming, signal).await {
            error!("gRPC server error: {e}");
        }
    }))
}

/// Spawns a single pinned worker OS thread running a single-threaded tokio
/// runtime for one shard and its `SO_REUSEPORT` listener.
fn spawn_worker_thread(worker_args: WorkerArgs) -> std::io::Result<std::thread::JoinHandle<()>> {
    let id = worker_args.id;
    std::thread::Builder::new()
        .name(format!("ember-worker-{id}"))
        .spawn(move || {
            pin_to_core(worker_args.id);

            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = worker_args.bound.send(Err(format!(
                        "worker {}: failed to build tokio runtime: {e}",
                        worker_args.id
                    )));
                    return;
                }
            };

            rt.block_on(worker_main(worker_args));

            // give in-flight connection handlers time to finish
            rt.shutdown_timeout(Duration::from_secs(30));
        })
}

/// Shared configuration for [`start_workers`].
struct WorkerPoolConfig<'a> {
    plain_addr: Option<SocketAddr>,
    handles: &'a ConnectionHandles,
    semaphore: &'a Arc<Semaphore>,
    tls_acceptor: Option<(SocketAddr, TlsAcceptor)>,
    shutdown_tx: &'a watch::Sender<bool>,
    shard_shutdown_tx: &'a watch::Sender<bool>,
    acceptors_stopped: &'a Arc<AcceptorShutdownTracker>,
}

/// Signals both shutdown phases and waits for already-spawned workers to exit.
async fn abort_workers(
    workers: Vec<std::thread::JoinHandle<()>>,
    shutdown_tx: &watch::Sender<bool>,
    shard_shutdown_tx: &watch::Sender<bool>,
) {
    let _ = shutdown_tx.send(true);
    let _ = shard_shutdown_tx.send(true);
    join_workers(workers).await;
}

/// Spawns all worker threads, waits for every listener to bind, and waits for
/// every shard to finish persistence recovery. Stops and joins already-spawned
/// workers on any startup failure.
async fn start_workers(
    prepared_shards: Vec<PreparedShard>,
    cfg: WorkerPoolConfig<'_>,
) -> Result<Vec<std::thread::JoinHandle<()>>, Box<dyn std::error::Error + Send + Sync>> {
    let shard_count = prepared_shards.len();
    // Each worker reports whether its listeners bound.
    let (bound_tx, bound_rx) = std::sync::mpsc::channel::<Result<(), String>>();
    let mut workers = Vec::with_capacity(shard_count);

    for (id, prepared) in prepared_shards.into_iter().enumerate() {
        let worker_args = WorkerArgs {
            id,
            prepared,
            addr: cfg.plain_addr,
            engine: cfg.handles.engine.clone(),
            ctx: Arc::clone(&cfg.handles.ctx),
            slow_log: Arc::clone(&cfg.handles.slow_log),
            pubsub: Arc::clone(&cfg.handles.pubsub),
            semaphore: Arc::clone(cfg.semaphore),
            tls: cfg.tls_acceptor.as_ref().map(|(a, b)| (*a, b.clone())),
            shutdown: cfg.shutdown_tx.subscribe(),
            shard_shutdown: cfg.shard_shutdown_tx.subscribe(),
            acceptors_stopped: Arc::clone(cfg.acceptors_stopped),
            bound: bound_tx.clone(),
        };

        match spawn_worker_thread(worker_args) {
            Ok(handle) => workers.push(handle),
            Err(e) => {
                drop(bound_tx);
                abort_workers(workers, cfg.shutdown_tx, cfg.shard_shutdown_tx).await;
                return Err(std::io::Error::other(format!(
                    "failed to spawn worker thread {id}: {e}"
                ))
                .into());
            }
        }
    }
    drop(bound_tx);

    // Every worker must bind its listeners; otherwise its shard would be
    // unserved while the server reported it was listening.
    let bind_results =
        tokio::task::spawn_blocking(move || bound_rx.iter().collect::<Vec<_>>()).await?;
    let reported = bind_results.len();
    let bind_error = bind_results
        .into_iter()
        .find_map(Result::err)
        .or_else(|| (reported != shard_count).then(|| "a worker stopped before binding".into()));
    if let Some(e) = bind_error {
        abort_workers(workers, cfg.shutdown_tx, cfg.shard_shutdown_tx).await;
        return Err(e.into());
    }

    // The shards recover on the worker threads started above.
    if let Err(e) = wait_for_shards(&cfg.handles.engine).await {
        abort_workers(workers, cfg.shutdown_tx, cfg.shard_shutdown_tx).await;
        return Err(e.into());
    }

    Ok(workers)
}

/// Per-worker accept loop: runs one shard and accepts connections on a
/// SO_REUSEPORT listener pinned to this thread's single-threaded runtime.
async fn worker_main(args: WorkerArgs) {
    let WorkerArgs {
        id,
        prepared,
        addr,
        engine,
        ctx,
        slow_log,
        pubsub,
        semaphore,
        tls,
        mut shutdown,
        shard_shutdown,
        acceptors_stopped,
        bound,
    } = args;

    // Bind SO_REUSEPORT listener so the kernel distributes connections
    // across all workers listening on the same port. `port = 0` turns the
    // plaintext listener off, leaving TLS only.
    let listener = match addr.map(|addr| (addr, bind_reuse_port(addr))) {
        None => None,
        Some((_, Ok(l))) => Some(l),
        Some((addr, Err(e))) => {
            acceptors_stopped.mark_stopped();
            let _ = bound.send(Err(format!("worker {id}: failed to bind {addr}: {e}")));
            return;
        }
    };

    let tls_listener: Option<(TcpListener, TlsAcceptor)> = match tls {
        Some((tls_addr, acceptor)) => match bind_reuse_port(tls_addr) {
            Ok(l) => Some((l, acceptor)),
            Err(e) => {
                acceptors_stopped.mark_stopped();
                let _ = bound.send(Err(format!(
                    "worker {id}: failed to bind TLS {tls_addr}: {e}"
                )));
                return;
            }
        },
        None => None,
    };
    let _ = bound.send(Ok(()));
    drop(bound);

    // run the shard task on this worker's runtime, now that its
    // connections have somewhere to arrive
    let exit_ctx = Arc::clone(&ctx);
    let shard_handle = tokio::spawn(async move {
        let _exit_guard = ShardExitGuard { ctx: exit_ctx };
        ember_core::shard::run_prepared_until(prepared, shard_shutdown).await;
    });

    let shutdown_fut = wait_shutdown(&mut shutdown);
    tokio::pin!(shutdown_fut);

    let plain_accept = || async {
        match &listener {
            Some(listener) => listener.accept().await,
            None => std::future::pending().await,
        }
    };
    let tls_accept = || async {
        match &tls_listener {
            Some((listener, acceptor)) => {
                let (stream, peer) = listener.accept().await?;
                Ok::<_, std::io::Error>((stream, peer, acceptor.clone()))
            }
            None => std::future::pending().await,
        }
    };

    loop {
        let accepted = tokio::select! {
            biased;

            _ = &mut shutdown_fut => break,

            result = plain_accept() => match result {
                Ok((stream, peer)) => AcceptedConn::Plain { stream, peer },
                Err(e) => {
                    warn!("worker {id}: accept error: {e}");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                }
            },

            result = tls_accept() => match result {
                Ok((stream, peer, acceptor)) => AcceptedConn::Tls { stream, peer, acceptor },
                Err(e) => {
                    warn!("worker {id}: TLS accept error: {e}");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                }
            },
        };

        dispatch_accepted(accepted, &engine, &ctx, &slow_log, &pubsub, &semaphore);
    }

    // Stop accepting immediately and notify the coordinator before awaiting
    // the shard task's graceful shutdown (which finishes any in-flight
    // background snapshot and performs a final AOF flush/fsync).
    drop(listener);
    drop(tls_listener);
    acceptors_stopped.mark_stopped();

    if let Err(e) = shard_handle.await {
        error!("worker {id}: shard task panicked during shutdown: {e}");
    }
}

/// Applies protected mode, enforces `maxclients`, and spawns the connection
/// handler task for an accepted plain TCP or TLS socket.
fn dispatch_accepted(
    accepted: AcceptedConn,
    engine: &Engine,
    ctx: &Arc<ServerContext>,
    slow_log: &Arc<SlowLog>,
    pubsub: &Arc<PubSubManager>,
    semaphore: &Arc<Semaphore>,
) {
    let (stream, peer, tls_acceptor) = match accepted {
        AcceptedConn::Plain { stream, peer } => (stream, peer, None),
        AcceptedConn::Tls {
            stream,
            peer,
            acceptor,
        } => (stream, peer, Some(acceptor)),
    };

    if is_protected_mode_violation(ctx, Some(peer.ip())) {
        if tls_acceptor.is_none() {
            if let Ok(reject_permit) = Arc::clone(&ctx.reject_semaphore).try_acquire_owned() {
                // Spawn with a short timeout so a slow client cannot stall the accept loop.
                tokio::spawn(async move {
                    let _permit = reject_permit;
                    let _ = tokio::time::timeout(
                        PROTECTED_MODE_REJECT_TIMEOUT,
                        reject_protected_mode(stream),
                    )
                    .await;
                });
            }
            // If too many rejections are already in flight, drop the socket immediately.
        }
        // On TLS, simply drop the socket; never write plaintext RESP on the TLS port.
        return;
    }

    let Some((permit, client_id, kill_rx)) = accept_connection(&stream, peer, ctx, semaphore)
    else {
        return;
    };

    let h = ConnectionHandles::new(engine, ctx, slow_log, pubsub);

    tokio::spawn(async move {
        let _guard = ConnectionGuard {
            ctx: Arc::clone(&h.ctx),
            client_id,
            _permit: permit,
        };
        let conn_args = connection::ConnectionArgs {
            peer_addr: peer,
            engine: &h.engine,
            ctx: &h.ctx,
            slow_log: &h.slow_log,
            pubsub: &h.pubsub,
            client_id,
            kill_rx,
        };
        let mut conn_shutdown = h.ctx.shutdown.clone();
        let mut conn_shard_shutdown = h.ctx.shard_shutdown.clone();
        let serve = async {
            match tls_acceptor {
                None => {
                    if let Err(e) = connection::handle(stream, conn_args).await {
                        error!("connection error from {peer}: {e}");
                    }
                }
                Some(acceptor) => {
                    let tls_stream = tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut conn_shutdown) => None,
                        res = tls_handshake(acceptor, stream, peer) => res,
                    };
                    if let Some(tls_stream) = tls_stream {
                        if let Err(e) = connection::handle(tls_stream, conn_args).await {
                            error!("TLS connection error from {peer}: {e}");
                        }
                    }
                }
            }
        };
        // Idle, monitor, pub/sub, and TLS-handshake connections exit promptly on
        // phase-1 shutdown while in-flight commands finish and flush their
        // replies within `DRAIN_TIMEOUT`. Phase-2 shard shutdown bounds any
        // socket still wedged on a stalled client write.
        tokio::select! {
            biased;
            _ = serve => {}
            _ = wait_shutdown(&mut conn_shard_shutdown) => {}
        }
    });
}

/// Creates a TCP listener with SO_REUSEPORT so multiple workers can
/// accept on the same address. The kernel distributes incoming connections
/// across all listeners, giving us parallel accepts without contention.
fn bind_reuse_port(addr: SocketAddr) -> std::io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};

    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_port(true)?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;

    let std_listener: std::net::TcpListener = socket.into();
    TcpListener::from_std(std_listener)
}

/// How long a listener waits after a failed accept before trying again.
/// Errors such as running out of file descriptors repeat at once, so
/// retrying without a pause would spin a core.
pub(crate) const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// Waits until `shutdown` transitions to `true` (or the sender is dropped).
///
/// Wrapping `watch::Receiver::wait_for` returns `()` instead of a `!Send`
/// `watch::Ref`, keeping `tokio::select!` futures `Send`.
pub(crate) async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|&stop| stop).await;
}

/// Waits until `kill_rx` transitions to `true` (signaled by `CLIENT KILL`).
pub(crate) async fn wait_killed(kill_rx: &mut watch::Receiver<bool>) {
    let _ = kill_rx.wait_for(|&killed| killed).await;
}

/// Returns whether the `default` user can connect without a password.
/// Fails closed (`true`) if the ACL lock is poisoned.
fn default_user_is_open(acl: &SharedAclState) -> bool {
    match acl.read() {
        Ok(state) => state
            .get_user("default")
            .is_some_and(|user| user.enabled && user.nopass),
        // Fail closed when the ACL lock is poisoned so remote clients are refused.
        Err(_) => true,
    }
}

/// Returns true if the connection should be rejected by protected mode.
///
/// Protected mode is on unless `protected-mode no` is set, and activates
/// when all three conditions hold:
/// 1. The `default` user needs no password: it is on and `nopass`, from
///    `requirepass` being unset or from an ACL file or ACL SETUSER
/// 2. The server is bound to a non-loopback address (e.g. 0.0.0.0)
/// 3. The connecting client is from a non-loopback address
///
/// Both the RESP listeners and the gRPC service call this. A `None` peer
/// (address unknown) is treated as remote. Addresses are canonicalized
/// first, so an IPv4-mapped `::ffff:127.0.0.1` counts as loopback.
pub(crate) fn is_protected_mode_violation(ctx: &ServerContext, peer: Option<IpAddr>) -> bool {
    if !ctx.protected_mode || !is_remote_on_public_bind(ctx.bind_addr.ip(), peer) {
        return false;
    }
    default_user_is_open(&ctx.acl)
}

/// Returns `true` when `bind` is a non-loopback address and `peer` is remote
/// (or unknown). Canonicalizes IPv4-mapped IPv6 addresses first.
fn is_remote_on_public_bind(bind: IpAddr, peer: Option<IpAddr>) -> bool {
    !bind.to_canonical().is_loopback() && !peer.is_some_and(|ip| ip.to_canonical().is_loopback())
}

#[cfg(test)]
fn protected_mode_rejects(has_password: bool, bind: IpAddr, peer: Option<IpAddr>) -> bool {
    !has_password && is_remote_on_public_bind(bind, peer)
}

/// Resolves on Ctrl-C, or on SIGTERM on Unix. `docker stop` and Kubernetes
/// send SIGTERM, so without it the server skipped its graceful shutdown and
/// the final AOF flush.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = ctrl_c => {}
                    _ = term.recv() => {}
                }
            }
            Err(e) => {
                warn!("cannot listen for SIGTERM, only Ctrl-C will stop the server: {e}");
                ctrl_c.await;
            }
        }
    }

    #[cfg(not(unix))]
    ctrl_c.await;
}

#[cfg(test)]
mod tests {
    use super::protected_mode_rejects;
    use std::net::IpAddr;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn protected_mode_rejects_only_remote_clients_without_a_password() {
        let any = ip("0.0.0.0");
        assert!(protected_mode_rejects(false, any, Some(ip("10.0.0.5"))));
        assert!(!protected_mode_rejects(false, any, Some(ip("127.0.0.1"))));
        assert!(!protected_mode_rejects(true, any, Some(ip("10.0.0.5"))));
        assert!(!protected_mode_rejects(
            false,
            ip("127.0.0.1"),
            Some(ip("10.0.0.5"))
        ));
    }

    #[test]
    fn protected_mode_treats_ipv4_mapped_loopback_as_loopback() {
        let dual_stack = ip("::");
        assert!(!protected_mode_rejects(
            false,
            dual_stack,
            Some(ip("::ffff:127.0.0.1"))
        ));
        assert!(!protected_mode_rejects(
            false,
            ip("::ffff:127.0.0.1"),
            Some(ip("10.0.0.5"))
        ));
    }

    #[test]
    fn protected_mode_treats_an_unknown_peer_as_remote() {
        assert!(protected_mode_rejects(false, ip("0.0.0.0"), None));
    }

    #[test]
    fn protected_mode_fails_closed_when_acl_lock_poisoned() {
        let acl: super::SharedAclState =
            std::sync::Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(Some("pw"))));
        assert!(!super::default_user_is_open(&acl));

        acl.poison_for_test();
        assert!(
            super::default_user_is_open(&acl),
            "poisoned ACL lock must fail closed"
        );
    }

    #[tokio::test]
    async fn record_connection_closed_wakes_drain_on_last_connection() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let acl: super::SharedAclState =
            std::sync::Arc::new(crate::acl::Acl::new(crate::acl::AclState::new(None)));
        let ctx = super::ServerContext::test_default(acl);

        ctx.record_connection_accepted();
        ctx.record_connection_accepted();
        assert_eq!(ctx.connections_active.load(Ordering::Acquire), 2);

        let notified = ctx.connections_drained.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        ctx.record_connection_closed();
        assert_eq!(ctx.connections_active.load(Ordering::Acquire), 1);

        ctx.record_connection_closed();
        assert_eq!(ctx.connections_active.load(Ordering::Acquire), 0);
        tokio::time::timeout(Duration::from_millis(100), notified)
            .await
            .expect("closing last connection must wake connections_drained");
    }
}
