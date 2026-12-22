// use jemalloc as the global allocator for better multi-threaded performance.
// reduces allocation contention compared to the default system allocator.
#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// keep jemalloc off transparent huge pages on Linux. on hosts where THP is
// "always", each arena otherwise holds a 2 MB huge page, which adds about
// 4 MB per thread at idle. `_RJEM_MALLOC_CONF` still overrides this.
// gated to Linux because macOS jemalloc prints `<jemalloc>: No THP support: thp:never`
// to stderr on every invocation.
#[cfg(all(feature = "jemalloc", target_os = "linux"))]
#[export_name = "_rjem_malloc_conf"]
static MALLOC_CONF: &[u8; 10] = b"thp:never\0";

mod acl;
mod atomic_file;
mod cluster;
mod config;
mod connection;
#[cfg(feature = "grpc")]
mod grpc;
mod keyspace_notifications;
mod metrics;
mod monitor;
mod process_stats;
mod pubsub;
mod replication;
mod server;
mod session;
mod slowlog;
mod tls;
mod validation;
mod write_timeout;

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use ember_cluster::{gossip_port, ClusterSecret, GossipConfig, NodeId};
use ember_core::{EngineConfig, ReplicationEvent, ShardPersistenceConfig};
use tracing::info;

use crate::cluster::ClusterCoordinator;
use crate::config::{build_engine_config, parse_eviction_policy, parse_fsync_policy, EmberConfig};

/// Timeout applied to connect, read, and write in `--healthcheck`.
const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Parser)]
#[command(name = "ember-server", version, about = "ember cache server")]
struct Args {
    /// path to TOML configuration file
    #[arg(short = 'c', long, env = "EMBER_CONFIG")]
    config: Option<PathBuf>,

    /// print default configuration as TOML and exit
    #[arg(long)]
    config_template: bool,

    /// address to bind to
    #[arg(long, env = "EMBER_HOST")]
    host: Option<String>,

    /// port to listen on
    #[arg(short, long, env = "EMBER_PORT")]
    port: Option<u16>,

    /// maximum memory limit (e.g. "100M", "1G", "512K"). default: unlimited
    #[arg(long, env = "EMBER_MAX_MEMORY")]
    max_memory: Option<String>,

    /// eviction policy when memory limit is reached: noeviction or allkeys-lru
    #[arg(long, env = "EMBER_EVICTION_POLICY")]
    eviction_policy: Option<String>,

    /// directory for AOF and snapshot files. required if --appendonly is set
    #[arg(long, env = "EMBER_DATA_DIR")]
    data_dir: Option<PathBuf>,

    /// enable append-only file logging for durability
    #[arg(long, env = "EMBER_APPENDONLY")]
    appendonly: bool,

    /// fsync policy for the AOF: always, everysec, or no
    #[arg(long, env = "EMBER_APPENDFSYNC")]
    appendfsync: Option<String>,

    /// automatically trigger a background snapshot every N seconds. 0 = disabled
    #[arg(long, env = "EMBER_SAVE_INTERVAL")]
    save_interval: Option<u64>,

    /// port for prometheus metrics HTTP endpoint (0 = disabled)
    #[arg(long, env = "EMBER_METRICS_PORT")]
    metrics_port: Option<u16>,

    /// log commands slower than this many microseconds. default: 10000 (10ms).
    /// set to -1 to disable, 0 to log every command
    #[arg(long, env = "EMBER_SLOWLOG_LOG_SLOWER_THAN")]
    slowlog_log_slower_than: Option<i64>,

    /// maximum number of entries in the slow log ring buffer
    #[arg(long, env = "EMBER_SLOWLOG_MAX_LEN")]
    slowlog_max_len: Option<usize>,

    /// number of shards (worker threads). defaults to available CPU cores
    #[arg(long, env = "EMBER_SHARDS")]
    shards: Option<usize>,

    /// require clients to AUTH with this password before running commands.
    /// when set, connections must authenticate before executing any data commands.
    #[arg(long, env = "EMBER_REQUIREPASS")]
    requirepass: Option<String>,

    /// path to a file containing the password (alternative to --requirepass).
    /// avoids exposing the password in /proc/cmdline. the file contents are
    /// trimmed of trailing whitespace.
    #[arg(long, env = "EMBER_REQUIREPASS_FILE")]
    requirepass_file: Option<PathBuf>,

    /// ACL file with one `user <name> <rules...>` line per user, loaded at
    /// startup on top of the default user
    #[arg(long, env = "EMBER_ACLFILE")]
    aclfile: Option<PathBuf>,

    // -- TLS options (matching redis) --
    /// port for TLS connections. when set, enables TLS alongside plain TCP
    #[arg(long, env = "EMBER_TLS_PORT")]
    tls_port: Option<u16>,

    /// path to server certificate file (PEM format)
    #[arg(long, env = "EMBER_TLS_CERT_FILE")]
    tls_cert_file: Option<String>,

    /// path to server private key file (PEM format)
    #[arg(long, env = "EMBER_TLS_KEY_FILE")]
    tls_key_file: Option<String>,

    /// path to CA certificate for client verification (enables mTLS)
    #[arg(long, env = "EMBER_TLS_CA_CERT_FILE")]
    tls_ca_cert_file: Option<String>,

    /// require client certificates when CA cert is configured.
    /// accepts: yes, no, auto (default: auto; yes when tls-ca-cert-file is set)
    #[arg(long, env = "EMBER_TLS_AUTH_CLIENTS")]
    tls_auth_clients: Option<String>,

    /// refuse remote clients while no password is set and the server is
    /// bound to a public address. accepts: yes, no. turn it off only where
    /// the network itself is private, such as inside a container
    #[arg(long, env = "EMBER_PROTECTED_MODE")]
    protected_mode: Option<String>,

    // -- encryption at rest --
    /// path to a 32-byte key file for encrypting AOF and snapshot files.
    /// accepts 32 raw bytes or 64 hex characters. when set, persistence files
    /// use AES-256-GCM encryption and existing plaintext files are refused at
    /// startup.
    #[arg(long, env = "EMBER_ENCRYPTION_KEY_FILE")]
    encryption_key_file: Option<PathBuf>,

    /// rotate at-rest encryption keys for an offline data directory and exit.
    /// requires --data-dir, --encryption-key-file (current key), and
    /// --new-encryption-key-file (new key). stop ember-server first.
    #[cfg(feature = "encryption")]
    #[arg(long)]
    rotate_key: bool,

    /// path to the new 32-byte key file used with --rotate-key
    #[cfg(feature = "encryption")]
    #[arg(long, env = "EMBER_NEW_ENCRYPTION_KEY_FILE")]
    new_encryption_key_file: Option<PathBuf>,

    // -- protobuf support --
    /// enable protobuf value storage. when set, PROTO.* commands become
    /// available for schema-validated structured data.
    #[arg(long, env = "EMBER_PROTOBUF")]
    protobuf: bool,

    // -- gRPC options --
    /// port for gRPC connections (default 6380). set to 0 to disable it.
    /// when tls-port is set, gRPC uses the same TLS settings.
    #[cfg(feature = "grpc")]
    #[arg(long, env = "EMBER_GRPC_PORT")]
    grpc_port: Option<u16>,

    /// disable gRPC listener even when compiled with the grpc feature
    #[cfg(feature = "grpc")]
    #[arg(long, env = "EMBER_NO_GRPC")]
    no_grpc: bool,

    // -- connection limits --
    /// maximum number of concurrent client connections
    #[arg(long, env = "EMBER_MAXCLIENTS")]
    maxclients: Option<usize>,

    /// idle connection timeout in seconds
    #[arg(long, env = "EMBER_IDLE_TIMEOUT_SECS")]
    idle_timeout_secs: Option<u64>,

    /// maximum commands per pipeline batch
    #[arg(long, env = "EMBER_MAX_PIPELINE_DEPTH")]
    max_pipeline_depth: Option<usize>,

    // -- cluster options --
    /// enable cluster mode with gossip-based discovery and slot routing
    #[arg(long, env = "EMBER_CLUSTER_ENABLED")]
    cluster_enabled: bool,

    /// bootstrap a new cluster as a single node owning all 16384 slots
    #[arg(long, env = "EMBER_CLUSTER_BOOTSTRAP")]
    cluster_bootstrap: bool,

    /// port offset for the cluster gossip bus (data_port + offset)
    #[arg(long, env = "EMBER_CLUSTER_PORT_OFFSET")]
    cluster_port_offset: Option<u16>,

    /// ignored. raft was removed; the flag is still accepted so existing
    /// scripts keep working.
    #[arg(long, env = "EMBER_CLUSTER_RAFT_PORT_OFFSET", hide = true)]
    cluster_raft_port_offset: Option<u16>,

    /// node timeout in milliseconds for failure detection
    #[arg(long, env = "EMBER_CLUSTER_NODE_TIMEOUT")]
    cluster_node_timeout: Option<u64>,

    /// shared secret for authenticating cluster transport (gossip and replication).
    /// when set, unauthenticated messages are silently dropped.
    #[arg(long, env = "EMBER_CLUSTER_AUTH_PASS")]
    cluster_auth_pass: Option<String>,

    /// path to a file containing the cluster auth password (alternative to
    /// --cluster-auth-pass). the file contents are trimmed of trailing whitespace.
    #[arg(long, env = "EMBER_CLUSTER_AUTH_PASS_FILE")]
    cluster_auth_pass_file: Option<PathBuf>,

    /// perform a health check against the running server and exit.
    /// connects to the configured port (or tls-port when port is 0), sends PING,
    /// expects PONG. exits with code 0 on success, 1 on failure.
    #[arg(long)]
    healthcheck: bool,
}

/// Applies CLI overrides to an `EmberConfig`. Only `Some` values from the
/// CLI args take effect, preserving the resolution order:
/// defaults -> TOML file -> env vars -> CLI flags.
fn apply_args(cfg: &mut EmberConfig, args: &Args) {
    if let Some(ref host) = args.host {
        cfg.bind = host.clone();
    }
    if let Some(port) = args.port {
        cfg.port = port;
    }
    if let Some(ref mem) = args.max_memory {
        cfg.maxmemory = mem.clone();
    }
    if let Some(ref policy) = args.eviction_policy {
        cfg.maxmemory_policy = policy.clone();
    }
    if let Some(ref dir) = args.data_dir {
        cfg.data_dir = dir.to_string_lossy().into_owned();
    }
    if let Some(ref path) = args.aclfile {
        cfg.aclfile = path.to_string_lossy().into_owned();
    }
    if args.appendonly {
        cfg.appendonly = true;
    }
    if let Some(ref fsync) = args.appendfsync {
        cfg.appendfsync = fsync.clone();
    }
    if let Some(secs) = args.save_interval {
        cfg.save_interval_secs = secs;
    }
    if let Some(port) = args.metrics_port {
        cfg.metrics_port = port;
    }
    if let Some(v) = args.slowlog_log_slower_than {
        cfg.slowlog_log_slower_than = v;
    }
    if let Some(v) = args.slowlog_max_len {
        cfg.slowlog_max_len = v;
    }
    if let Some(n) = args.shards {
        cfg.shards = n;
    }
    if let Some(ref pass) = args.requirepass {
        cfg.requirepass = pass.clone();
    }
    if let Some(port) = args.tls_port {
        cfg.tls_port = port;
    }
    if let Some(ref v) = args.tls_cert_file {
        cfg.tls_cert_file = v.clone();
    }
    if let Some(ref v) = args.tls_key_file {
        cfg.tls_key_file = v.clone();
    }
    if let Some(ref v) = args.tls_ca_cert_file {
        cfg.tls_ca_cert_file = v.clone();
    }
    if let Some(ref v) = args.protected_mode {
        cfg.protected_mode = v.clone();
    }
    if let Some(ref v) = args.tls_auth_clients {
        cfg.tls_auth_clients = v.clone();
    }
    if let Some(v) = args.maxclients {
        cfg.maxclients = v;
    }
    if let Some(v) = args.idle_timeout_secs {
        cfg.idle_timeout_secs = v;
    }
    if let Some(v) = args.max_pipeline_depth {
        cfg.max_pipeline_depth = v;
    }
    if args.cluster_enabled {
        cfg.cluster.enabled = true;
    }
    if args.cluster_bootstrap {
        cfg.cluster.bootstrap = true;
    }
    if let Some(v) = args.cluster_port_offset {
        cfg.cluster.port_offset = v;
    }
    if let Some(v) = args.cluster_raft_port_offset {
        cfg.cluster.raft_port_offset = v;
    }
    if let Some(v) = args.cluster_node_timeout {
        cfg.cluster.node_timeout_ms = v;
    }
    if let Some(ref pass) = args.cluster_auth_pass {
        cfg.cluster.auth_pass = pass.clone();
    }
    if let Some(ref path) = args.encryption_key_file {
        cfg.encryption_key_file = path.to_string_lossy().into_owned();
    }
    if args.protobuf {
        cfg.protobuf = true;
    }
    #[cfg(feature = "grpc")]
    if let Some(port) = args.grpc_port {
        cfg.grpc_port = port;
    }
    #[cfg(feature = "grpc")]
    if args.no_grpc {
        cfg.grpc_port = 0;
    }
}

/// Prints `msg` to stderr and exits with code 1.
fn exit_err(msg: impl std::fmt::Display) -> ! {
    eprintln!("{msg}");
    std::process::exit(1);
}

/// Parses a yes/no boolean config option (accepting yes/true/1 and no/false/0).
fn parse_yes_no(value: &str, option: &str) -> bool {
    match value.to_ascii_lowercase().as_str() {
        "yes" | "true" | "1" => true,
        "no" | "false" | "0" => false,
        _ => exit_err(format!("{option} must be 'yes' or 'no'")),
    }
}

/// Loads `EmberConfig` from defaults, optional TOML file, and CLI/env overrides.
/// When `allow_fallback` is true, unreadable or invalid config files fall back
/// to defaults (used by `--healthcheck`).
fn load_config(args: &Args, allow_fallback: bool) -> EmberConfig {
    let mut cfg = match &args.config {
        Some(path) if allow_fallback => EmberConfig::from_file(path).unwrap_or_default(),
        Some(path) => EmberConfig::from_file(path).unwrap_or_else(|e| exit_err(e)),
        None => EmberConfig::default(),
    };
    apply_args(&mut cfg, args);
    cfg
}

/// Loads `EmberConfig` from defaults, optional TOML file, and CLI/env overrides,
/// validates compile-time feature requirements, and resolves `--requirepass-file`.
fn resolve_config(args: &Args) -> EmberConfig {
    let mut cfg = load_config(args, false);
    check_features(&cfg);
    resolve_password(&mut cfg, args);
    cfg
}

/// Exits if the config asks for a feature this build doesn't have, so a
/// server that was meant to encrypt its files never writes them in plain
/// text.
fn check_features(cfg: &EmberConfig) {
    if !cfg!(feature = "encryption") && !cfg.encryption_key_file.is_empty() {
        exit_err("encryption-key-file is set, but this build has no encryption support");
    }
    if !cfg!(feature = "protobuf") && cfg.protobuf {
        exit_err("protobuf is enabled, but this build has no protobuf support");
    }
}

/// Builds the ACL state: the `default` user from `requirepass`, plus any
/// users in the ACL file. Exits on an unreadable or invalid file.
fn build_acl_state(cfg: &EmberConfig) -> acl::SharedAclState {
    let mut state = acl::AclState::new(cfg.requirepass());
    if !cfg.aclfile.is_empty() {
        let contents = std::fs::read_to_string(&cfg.aclfile).unwrap_or_else(|e| {
            exit_err(format!(
                "error: failed to read aclfile '{}': {e}",
                cfg.aclfile
            ))
        });
        if let Err(e) = state.load_file(&contents) {
            exit_err(format!("error: invalid aclfile '{}': {e}", cfg.aclfile));
        }
        info!(path = %cfg.aclfile, "loaded ACL users");
    }
    Arc::new(acl::Acl::new(state))
}

/// Resolves the password from either `--requirepass` or `--requirepass-file`.
/// The two options are mutually exclusive. Exits on error.
fn resolve_password(cfg: &mut EmberConfig, args: &Args) {
    if !cfg.requirepass.is_empty() && args.requirepass_file.is_some() {
        exit_err("error: --requirepass and --requirepass-file are mutually exclusive");
    }
    if let Some(ref path) = args.requirepass_file {
        match std::fs::read_to_string(path) {
            Ok(contents) => {
                let password = contents.trim_end().to_string();
                if password.is_empty() {
                    exit_err(format!(
                        "error: --requirepass-file is empty: {}",
                        path.display()
                    ));
                }
                cfg.requirepass = password;
            }
            Err(e) => {
                exit_err(format!(
                    "error: failed to read --requirepass-file '{}': {e}",
                    path.display()
                ));
            }
        }
    }
}

/// Resolves the cluster auth secret from config + optional file flag.
/// The config value and --cluster-auth-pass-file are mutually exclusive.
fn resolve_cluster_secret(cfg: &EmberConfig, args: &Args) -> Option<Arc<ClusterSecret>> {
    if !cfg.cluster.auth_pass.is_empty() && args.cluster_auth_pass_file.is_some() {
        exit_err("error: --cluster-auth-pass and --cluster-auth-pass-file are mutually exclusive");
    }
    if !cfg.cluster.auth_pass.is_empty() {
        return Some(Arc::new(ClusterSecret::from_password(
            &cfg.cluster.auth_pass,
        )));
    }
    if let Some(ref path) = args.cluster_auth_pass_file {
        match ClusterSecret::from_file(path) {
            Ok(secret) => return Some(Arc::new(secret)),
            Err(e) => exit_err(format!(
                "error: failed to read --cluster-auth-pass-file '{}': {e}",
                path.display()
            )),
        }
    }
    None
}

/// Parses a bind host string (stripping optional IPv6 brackets) into an `IpAddr`.
fn parse_bind_ip(host: &str) -> Result<IpAddr, std::net::AddrParseError> {
    // an IPv6 host such as `::` or `[::1]` can't go into a "host:port"
    // string, so parse the address alone
    host.trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
}

/// Parses a `host:port` pair into a `SocketAddr`. Exits with a message on failure.
fn parse_bind_addr(host: &str, port: u16, label: &str) -> SocketAddr {
    match parse_bind_ip(host) {
        Ok(ip) => SocketAddr::new(ip, port),
        Err(e) => {
            if label.is_empty() {
                exit_err(format!("invalid bind address '{host}:{port}': {e}"));
            } else {
                exit_err(format!("invalid {label} bind address '{host}:{port}': {e}"));
            }
        }
    }
}

/// Rejects any duplicate ports across the enabled TCP listeners (plain RESP,
/// TLS RESP, metrics HTTP, and gRPC).
fn check_port_collisions(cfg: &EmberConfig) {
    let mut ports: Vec<(&str, u16)> = Vec::new();
    if cfg.port != 0 {
        ports.push(("port", cfg.port));
    }
    if let Some(p) = cfg.tls_port() {
        ports.push(("tls-port", p));
    }
    if let Some(p) = cfg.metrics_port() {
        ports.push(("metrics-port", p));
    }
    #[cfg(feature = "grpc")]
    if cfg.grpc_port != 0 {
        ports.push(("the gRPC port", cfg.grpc_port));
    }

    for i in 0..ports.len() {
        for j in (i + 1)..ports.len() {
            let (name_a, port_a) = ports[i];
            let (name_b, port_b) = ports[j];
            if port_a == port_b {
                exit_err(format!("{name_a} and {name_b} are both {port_a}; move one"));
            }
        }
    }
}

/// Builds the persistence config from `EmberConfig`. Returns `None` if
/// persistence is not enabled. Exits on validation errors.
fn build_persistence_config(
    cfg: &EmberConfig,
    #[cfg(feature = "encryption")] encryption_key: Option<
        ember_persistence::encryption::EncryptionKey,
    >,
) -> Option<ShardPersistenceConfig> {
    let data_dir = match cfg.data_dir_path() {
        Some(dir) => dir,
        None if cfg.appendonly => exit_err("--data-dir is required when --appendonly is set"),
        None => return None,
    };

    let fsync_policy = parse_fsync_policy(&cfg.appendfsync)
        .unwrap_or_else(|e| exit_err(format!("invalid appendfsync value: {e}")));

    Some(ShardPersistenceConfig {
        data_dir,
        append_only: cfg.appendonly,
        fsync_policy,
        #[cfg(feature = "encryption")]
        encryption_key,
    })
}

/// Validates and constructs TLS listener settings when `tls-port` is configured.
fn init_tls(cfg: &EmberConfig) -> Option<(SocketAddr, tls::TlsConfig)> {
    let tls_port = cfg.tls_port()?;

    if cfg.tls_cert_file.is_empty() || cfg.tls_key_file.is_empty() {
        exit_err("tls-port requires tls-cert-file and tls-key-file");
    }

    let has_ca = !cfg.tls_ca_cert_file.is_empty();
    let auth_clients = config::resolve_tls_auth_clients(&cfg.tls_auth_clients, has_ca)
        .unwrap_or_else(|e| exit_err(e));

    let tls_addr = parse_bind_addr(&cfg.bind, tls_port, "TLS");
    info!(
        tls_port = tls_port,
        cert = %cfg.tls_cert_file,
        mtls = auth_clients,
        "TLS enabled"
    );

    Some((
        tls_addr,
        tls::TlsConfig {
            cert_file: cfg.tls_cert_file.clone(),
            key_file: cfg.tls_key_file.clone(),
            ca_cert_file: (!cfg.tls_ca_cert_file.is_empty()).then(|| cfg.tls_ca_cert_file.clone()),
            auth_clients,
        },
    ))
}

/// Initializes the cluster coordinator and starts its gossip tasks when cluster
/// mode is enabled.
async fn init_cluster(
    cfg: &EmberConfig,
    addr: SocketAddr,
    engine_config: &EngineConfig,
    cluster_secret: Option<Arc<ClusterSecret>>,
) -> Option<Arc<ClusterCoordinator>> {
    if !cfg.cluster.enabled {
        return None;
    }

    if gossip_port(cfg.port, cfg.cluster.port_offset).is_none() {
        exit_err(format!(
            "error: port {} + cluster-port-offset {} exceeds u16 range",
            cfg.port, cfg.cluster.port_offset
        ));
    }

    // cluster requires a data directory for nodes.conf persistence.
    let cluster_data_dir = engine_config
        .persistence
        .as_ref()
        .map(|p| p.data_dir.clone())
        .unwrap_or_else(|| exit_err("error: data-dir is required when cluster is enabled"));

    let gossip_config = GossipConfig {
        gossip_port_offset: cfg.cluster.port_offset,
        probe_timeout: Duration::from_millis(match cfg.cluster.gossip.probe_timeout_ms {
            0 => cfg.cluster.node_timeout_ms / 2,
            ms => ms,
        }),
        protocol_period: Duration::from_millis(cfg.cluster.gossip.protocol_period_ms),
        suspicion_mult: cfg.cluster.gossip.suspicion_multiplier,
        indirect_probes: cfg.cluster.gossip.indirect_probes,
        max_piggyback: cfg.cluster.gossip.max_piggyback,
    };

    let conf_path = cluster_data_dir.join("nodes.conf");
    let restored = conf_path.exists();

    let coordinator = if restored {
        let data = std::fs::read_to_string(&conf_path)
            .unwrap_or_else(|e| exit_err(format!("failed to read nodes.conf: {e}")));
        let coord = ClusterCoordinator::from_config(
            &data,
            addr,
            gossip_config,
            cluster_data_dir.clone(),
            cluster_secret,
        )
        .unwrap_or_else(|e| exit_err(format!("failed to parse nodes.conf: {e}")));
        info!("cluster mode: restored from nodes.conf");
        coord
    } else {
        let local_id = NodeId::new();
        let coord = ClusterCoordinator::new(
            local_id,
            addr,
            gossip_config,
            cfg.cluster.bootstrap,
            Some(cluster_data_dir.clone()),
            cluster_secret,
        )
        .unwrap_or_else(|e| exit_err(format!("error: {e}")));
        if cfg.cluster.bootstrap {
            info!("cluster mode: bootstrapped with all 16384 slots");
        } else {
            info!("cluster mode: waiting for CLUSTER MEET");
        }
        coord
    };

    let coordinator = Arc::new(coordinator);

    if let Err(e) = coordinator.spawn_gossip(addr).await {
        exit_err(format!("failed to start cluster gossip: {e}"));
    }

    if !restored {
        if let Err(e) = coordinator.save_config().await {
            exit_err(format!("failed to save initial nodes.conf: {e}"));
        }
    }

    Some(coordinator)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HealthcheckTarget {
    Plain(SocketAddr),
    Tls(SocketAddr),
}

/// Resolves the target loopback/bound address and transport for `--healthcheck`.
///
/// Connects to the plaintext port when enabled, or falls back to `tls-port`
/// when plaintext is disabled (`port == 0`). Unspecified bind addresses
/// (`0.0.0.0`, `::`) are mapped to the corresponding loopback address.
fn resolve_healthcheck_target(cfg: &EmberConfig) -> Result<HealthcheckTarget, String> {
    let (port, use_tls) = if cfg.port != 0 {
        (cfg.port, false)
    } else if let Some(tls_port) = cfg.tls_port() {
        (tls_port, true)
    } else {
        return Err("--healthcheck requires either port or tls-port to be non-zero".into());
    };

    let bound_ip = parse_bind_ip(&cfg.bind)
        .map_err(|e| format!("invalid bind address '{}:{port}': {e}", cfg.bind))?;
    let target_ip = match bound_ip {
        IpAddr::V4(v4) if v4.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(v6) if v6.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    let addr = SocketAddr::new(target_ip, port);

    if use_tls {
        Ok(HealthcheckTarget::Tls(addr))
    } else {
        Ok(HealthcheckTarget::Plain(addr))
    }
}

/// Resolves the target loopback/bound address for `--healthcheck`, connects
/// with timeouts (over plaintext or TLS in TLS-only mode), sends PING, and
/// exits with 0 on `+PONG\r\n` or 1 on failure.
async fn run_healthcheck(args: &Args) -> ! {
    // Build config to find the port; ignore file errors and fall back to default.
    let cfg = load_config(args, true);
    let target = resolve_healthcheck_target(&cfg).unwrap_or_else(|e| exit_err(e));
    let code = match target {
        HealthcheckTarget::Plain(addr) => healthcheck(addr),
        HealthcheckTarget::Tls(addr) => healthcheck_tls(addr, &cfg).await,
    };
    std::process::exit(code);
}

/// Sends PING to `addr` with bounded connect/read/write timeouts and returns 0
/// on `+PONG\r\n`, 1 on any failure.
fn healthcheck(addr: SocketAddr) -> i32 {
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let mut stream = match TcpStream::connect_timeout(&addr, HEALTHCHECK_TIMEOUT) {
        Ok(s) => s,
        Err(_) => return 1,
    };
    if stream.set_read_timeout(Some(HEALTHCHECK_TIMEOUT)).is_err()
        || stream.set_write_timeout(Some(HEALTHCHECK_TIMEOUT)).is_err()
    {
        return 1;
    }
    if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
        return 1;
    }
    let mut buf = [0u8; 7];
    if stream.read_exact(&mut buf).is_err() {
        return 1;
    }
    if &buf == b"+PONG\r\n" {
        0
    } else {
        1
    }
}

/// Local-only certificate verifier for `--healthcheck`.
///
/// Accepts self-signed and non-localhost-SAN certificates when probing the
/// local server over loopback while still validating TLS handshake signatures.
#[derive(Debug)]
struct HealthcheckCertVerifier {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl rustls::client::danger::ServerCertVerifier for HealthcheckCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls_pki_types::CertificateDer<'_>,
        _intermediates: &[rustls_pki_types::CertificateDer<'_>],
        _server_name: &rustls_pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls_pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls_pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Loads the configured cert/key pair as a client identity when mTLS is active,
/// so local `--healthcheck` can complete mutual TLS handshakes.
fn load_healthcheck_client_identity(
    cfg: &EmberConfig,
) -> Option<(
    Vec<rustls_pki_types::CertificateDer<'static>>,
    rustls_pki_types::PrivateKeyDer<'static>,
)> {
    use rustls_pki_types::pem::PemObject;

    let has_ca = !cfg.tls_ca_cert_file.is_empty();
    let needs_client_auth =
        config::resolve_tls_auth_clients(&cfg.tls_auth_clients, has_ca).unwrap_or(false);
    if !needs_client_auth || cfg.tls_cert_file.is_empty() || cfg.tls_key_file.is_empty() {
        return None;
    }

    let cert_file = std::fs::File::open(&cfg.tls_cert_file).ok()?;
    let certs =
        rustls_pki_types::CertificateDer::pem_reader_iter(std::io::BufReader::new(cert_file))
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
    if certs.is_empty() {
        return None;
    }

    let key_file = std::fs::File::open(&cfg.tls_key_file).ok()?;
    let key =
        rustls_pki_types::PrivateKeyDer::from_pem_reader(std::io::BufReader::new(key_file)).ok()?;
    Some((certs, key))
}

/// Builds a `rustls::ClientConfig` for local TLS healthchecks.
fn build_healthcheck_tls_config(cfg: &EmberConfig) -> std::io::Result<rustls::ClientConfig> {
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));

    let builder = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(std::io::Error::other)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(HealthcheckCertVerifier { provider }));

    match load_healthcheck_client_identity(cfg) {
        Some((certs, key)) => builder
            .with_client_auth_cert(certs, key)
            .map_err(std::io::Error::other),
        None => Ok(builder.with_no_client_auth()),
    }
}

/// Connects over TLS to `addr`, sends PING, and returns 0 on `+PONG\r\n` or 1
/// on timeout, handshake error, or unexpected response.
async fn healthcheck_tls(addr: SocketAddr, cfg: &EmberConfig) -> i32 {
    match tokio::time::timeout(HEALTHCHECK_TIMEOUT, healthcheck_tls_inner(addr, cfg)).await {
        Ok(Ok(true)) => 0,
        _ => 1,
    }
}

async fn healthcheck_tls_inner(addr: SocketAddr, cfg: &EmberConfig) -> std::io::Result<bool> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let client_config = build_healthcheck_tls_config(cfg)?;
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let tcp = tokio::net::TcpStream::connect(addr).await?;
    let server_name = rustls_pki_types::ServerName::from(addr.ip());
    let mut stream = connector.connect(server_name, tcp).await?;

    stream.write_all(b"*1\r\n$4\r\nPING\r\n").await?;
    stream.flush().await?;

    let mut buf = [0u8; 7];
    stream.read_exact(&mut buf).await?;
    Ok(&buf == b"+PONG\r\n")
}

/// Rotates at-rest encryption keys for an offline data directory and exits.
#[cfg(feature = "encryption")]
fn run_rotate_key(args: &Args) -> ! {
    let cfg = load_config(args, false);

    let data_dir = cfg
        .data_dir_path()
        .unwrap_or_else(|| exit_err("error: --rotate-key requires --data-dir"));

    if cfg.encryption_key_file.is_empty() {
        exit_err("error: --rotate-key requires --encryption-key-file");
    }

    let new_key_path = args
        .new_encryption_key_file
        .as_deref()
        .unwrap_or_else(|| exit_err("error: --rotate-key requires --new-encryption-key-file"));

    // Verify the data directory already exists before acquiring the lock so a
    // typoed path does not create an empty directory and report 0 files rotated.
    match std::fs::metadata(&data_dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => exit_err(format!(
            "error: data directory '{}' is not a directory",
            data_dir.display()
        )),
        Err(e) => exit_err(format!(
            "error: data directory '{}' is not accessible: {e}",
            data_dir.display()
        )),
    }

    let old_key = ember_persistence::encryption::EncryptionKey::from_file(std::path::Path::new(
        &cfg.encryption_key_file,
    ))
    .unwrap_or_else(|e| exit_err(format!("error: failed to load current encryption key: {e}")));

    let new_key = ember_persistence::encryption::EncryptionKey::from_file(new_key_path)
        .unwrap_or_else(|e| exit_err(format!("error: failed to load new encryption key: {e}")));

    let _lock = acquire_data_dir_lock(&data_dir).unwrap_or_else(|e| exit_err(e));

    let report = ember_persistence::rotate::rotate_data_dir(&data_dir, &old_key, &new_key)
        .unwrap_or_else(|e| exit_err(format!("error: key rotation failed: {e}")));

    info!(
        data_dir = %data_dir.display(),
        snapshots = report.snapshots_rotated,
        entries = report.entries_rotated,
        aofs = report.aofs_rotated,
        records = report.records_rotated,
        "encryption key rotation completed"
    );
    println!(
        "rotated {} snapshot(s) ({} entries) and {} aof(s) ({} records) in {}",
        report.snapshots_rotated,
        report.entries_rotated,
        report.aofs_rotated,
        report.records_rotated,
        data_dir.display()
    );
    drop(_lock);
    std::process::exit(0);
}

/// Acquires an exclusive non-blocking lock on `data_dir/.lock` so two
/// `ember-server` processes cannot corrupt the same data directory.
/// The returned `File` must stay open for the lifetime of the server.
fn acquire_data_dir_lock(data_dir: &std::path::Path) -> Result<std::fs::File, String> {
    std::fs::create_dir_all(data_dir).map_err(|e| {
        format!(
            "error: failed to create data directory '{}': {e}",
            data_dir.display()
        )
    })?;
    let lock_path = data_dir.join(".lock");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|e| {
            format!(
                "error: failed to open data directory lock '{}': {e}",
                lock_path.display()
            )
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(format!(
            "error: data directory '{}' is already locked by another ember-server process",
            data_dir.display()
        )),
        Err(std::fs::TryLockError::Error(e)) => Err(format!(
            "error: failed to lock data directory '{}': {e}",
            data_dir.display()
        )),
    }
}

/// Validates memory, shard count, persistence, and encryption settings,
/// acquires the exclusive data-dir lock, and builds the [`EngineConfig`].
///
/// The returned lock file must stay open for the entire lifetime of the server.
fn init_engine_config(
    cfg: &EmberConfig,
    shard_count: usize,
) -> (EngineConfig, Option<std::fs::File>) {
    let max_memory = cfg
        .max_memory_bytes()
        .unwrap_or_else(|e| exit_err(format!("invalid maxmemory value: {e}")));

    let eviction_policy = parse_eviction_policy(&cfg.maxmemory_policy)
        .unwrap_or_else(|e| exit_err(format!("invalid maxmemory-policy value: {e}")));

    if shard_count == 0 {
        exit_err("shards must be at least 1");
    }
    if shard_count > usize::from(u16::MAX) {
        exit_err(format!("shards ({shard_count}) cannot exceed {}", u16::MAX));
    }

    #[cfg(feature = "encryption")]
    let encryption_key = if !cfg.encryption_key_file.is_empty() {
        match ember_persistence::encryption::EncryptionKey::from_file(std::path::Path::new(
            &cfg.encryption_key_file,
        )) {
            Ok(key) => Some(key),
            Err(e) => exit_err(format!("failed to load encryption key: {e}")),
        }
    } else {
        None
    };

    #[cfg(feature = "encryption")]
    if encryption_key.is_some() && cfg.data_dir.is_empty() {
        exit_err("--encryption-key-file requires --data-dir");
    }

    let persistence = build_persistence_config(
        cfg,
        #[cfg(feature = "encryption")]
        encryption_key,
    );

    let data_dir_lock = persistence
        .as_ref()
        .map(|pcfg| acquire_data_dir_lock(&pcfg.data_dir).unwrap_or_else(|e| exit_err(e)));

    if let Some(ref pcfg) = persistence {
        if let Err(e) = ember_persistence::manifest::check_shard_count(&pcfg.data_dir, shard_count)
        {
            exit_err(format!("error: {e}"));
        }
    }

    if let Some(total) = max_memory {
        if config::per_shard_memory(total, shard_count) == 0 {
            exit_err(format!(
                "maxmemory ({total} bytes) is too small to split across {shard_count} shards"
            ));
        }
    }

    let mut engine_config = build_engine_config(
        max_memory,
        eviction_policy,
        shard_count,
        persistence,
        cfg.engine.shard_channel_buffer,
    );
    engine_config.shard.expiry_interval = Duration::from_millis(cfg.active_expiry_interval_ms);
    engine_config.shard.fsync_interval = Duration::from_secs(cfg.aof_fsync_interval_secs);

    #[cfg(feature = "protobuf")]
    if cfg.protobuf {
        engine_config.schema_registry = Some(ember_core::schema::SchemaRegistry::shared());
        info!("protobuf value storage enabled");
    }

    if let Some(limit) = max_memory {
        info!(
            "memory limit: {} bytes ({} per shard)",
            limit,
            limit / shard_count
        );
    }

    if let Some(ref p) = engine_config.persistence {
        info!(
            data_dir = %p.data_dir.display(),
            appendonly = p.append_only,
            fsync = ?p.fsync_policy,
            "persistence enabled"
        );

        #[cfg(feature = "encryption")]
        if p.encryption_key.is_some() {
            info!("encryption at rest enabled (AES-256-GCM)");
        }
    }

    (engine_config, data_dir_lock)
}

/// Validates listener, TLS, and cluster security invariants before starting the server.
fn validate_startup_options(
    cfg: &EmberConfig,
    addr: SocketAddr,
    has_cluster_secret: bool,
    has_tls: bool,
) {
    if !cfg.requirepass.is_empty() {
        info!("authentication enabled (requirepass set)");
    }
    if has_cluster_secret {
        info!("cluster transport authentication enabled");
    } else if cfg.cluster.enabled && !addr.ip().to_canonical().is_loopback() {
        // Without a shared secret, gossip and replication would accept anyone
        // who can reach them: slot takeovers, forced failovers, full data copies.
        exit_err(
            "error: cluster mode on a non-loopback address requires cluster-auth-pass \
             (or --cluster-auth-pass-file). set the same secret on every node.",
        );
    }

    // Port 0 turns the plaintext listener off, leaving nothing to serve without
    // TLS. Cluster nodes reach each other on the plaintext port and gossip bus.
    if cfg.port == 0 {
        if !has_tls {
            exit_err("port 0 turns off the plaintext listener, so tls-port must be set");
        }
        if cfg.cluster.enabled {
            exit_err("cluster mode needs a plaintext port; port 0 is only for standalone servers");
        }
    }

    if cfg.cluster.bootstrap && !cfg.cluster.enabled {
        exit_err("error: cluster bootstrap requires cluster enabled");
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "ember=info".into()),
        )
        .init();

    let args = Args::parse();

    if args.healthcheck {
        run_healthcheck(&args).await;
    }

    if args.config_template {
        match EmberConfig::default().to_toml() {
            Ok(toml) => {
                println!("{toml}");
                std::process::exit(0);
            }
            Err(e) => exit_err(format!("failed to generate config template: {e}")),
        }
    }

    #[cfg(feature = "encryption")]
    {
        if args.new_encryption_key_file.is_some() && !args.rotate_key {
            exit_err("error: --new-encryption-key-file requires --rotate-key");
        }
        if args.rotate_key {
            run_rotate_key(&args);
        }
    }

    let cfg = resolve_config(&args);
    let cluster_secret = resolve_cluster_secret(&cfg, &args);
    let addr = parse_bind_addr(&cfg.bind, cfg.port, "");
    check_port_collisions(&cfg);

    let shard_count = cfg.resolved_shard_count();
    let (mut engine_config, _data_dir_lock) = init_engine_config(&cfg, shard_count);

    let limits = cfg
        .connection_limits()
        .unwrap_or_else(|e| exit_err(format!("invalid connection limit: {e}")));

    let metrics_handle = cfg.metrics_port().map(|metrics_port| {
        let metrics_addr = parse_bind_addr(&cfg.bind, metrics_port, "metrics");
        let handle = metrics::install_recorder()
            .unwrap_or_else(|e| exit_err(format!("failed to install metrics recorder: {e}")));
        (metrics_addr, handle)
    });

    let slowlog_config = slowlog::SlowLogConfig {
        slower_than: u64::try_from(cfg.slowlog_log_slower_than)
            .ok()
            .map(Duration::from_micros),
        max_len: cfg.slowlog_max_len,
    };

    info!(shards = shard_count, "ember server starting...");

    #[cfg(not(feature = "jemalloc"))]
    if thp_always() {
        tracing::warn!(
            "transparent huge pages are set to \"always\", which raises memory use \
             and latency. set /sys/kernel/mm/transparent_hugepage/enabled to \
             \"madvise\" or \"never\""
        );
    }

    let tls_config = init_tls(&cfg);
    validate_startup_options(&cfg, addr, cluster_secret.is_some(), tls_config.is_some());

    // Set up the replication broadcast channel when cluster mode is enabled.
    // The sender goes into engine_config so shards publish mutations; replicas
    // subscribe to it when they connect for full sync and streaming.
    if cfg.cluster.enabled {
        let (repl_tx, _) = tokio::sync::broadcast::channel::<ReplicationEvent>(
            cfg.engine.replication_broadcast_capacity,
        );
        engine_config.replication_tx = Some(repl_tx);
    }

    let cluster = init_cluster(&cfg, addr, &engine_config, cluster_secret).await;

    #[cfg(feature = "grpc")]
    let grpc_addr = if cfg.grpc_port != 0 {
        let addr = parse_bind_addr(&cfg.bind, cfg.grpc_port, "gRPC");
        info!(grpc_port = cfg.grpc_port, "gRPC enabled");
        Some(addr)
    } else {
        None
    };

    let config_registry = cfg.to_registry();
    let acl = build_acl_state(&cfg);
    let acl_path = (!cfg.aclfile.is_empty()).then(|| PathBuf::from(&cfg.aclfile));
    let protected_mode = parse_yes_no(&cfg.protected_mode, "protected-mode");

    let result = server::run(server::ServerArgs {
        addr,
        shard_count,
        config: engine_config,
        max_connections: Some(cfg.maxclients),
        metrics: metrics_handle,
        slowlog_config,
        acl,
        protected_mode,
        tls: tls_config,
        cluster,
        config_registry,
        limits,
        config_path: args.config,
        acl_path,
        save_interval_secs: cfg.save_interval_secs,
        #[cfg(feature = "grpc")]
        grpc_addr,
    })
    .await;

    if let Err(e) = result {
        exit_err(format!("server error: {e}"));
    }
}

/// Whether the kernel backs all anonymous memory with transparent huge
/// pages. Always false off Linux.
#[cfg(not(feature = "jemalloc"))]
fn thp_always() -> bool {
    std::fs::read_to_string("/sys/kernel/mm/transparent_hugepage/enabled")
        .is_ok_and(|mode| mode.contains("[always]"))
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    use clap::Parser;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{
        acquire_data_dir_lock, healthcheck_tls, resolve_healthcheck_target, tls, Args, EmberConfig,
        HealthcheckTarget,
    };

    /// Test-only CA certificate (P-256, valid 2020–2120) for TLS healthcheck tests.
    const TEST_CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBVjCB/aADAgECAhQ8qdmo5Omup1lsnihuLKnTKtFthTAKBggqhkjOPQQDAjAY
MRYwFAYDVQQDDA1lbWJlci10ZXN0LWNhMCAXDTIwMDEwMTAwMDAwMFoYDzIxMjAw
MTAxMDAwMDAwWjAYMRYwFAYDVQQDDA1lbWJlci10ZXN0LWNhMFkwEwYHKoZIzj0C
AQYIKoZIzj0DAQcDQgAEvh4TX5TcCX7GgePA612aM2+vwkzj32/nxaq7oUVWemMH
vQQr4gCCm0OTjGO8TeDroLfDv8einVe+TwPvEc0ZqKMjMCEwDwYDVR0TAQH/BAUw
AwEB/zAOBgNVHQ8BAf8EBAMCAQYwCgYIKoZIzj0EAwIDSAAwRQIgAfJp1Gjtoaj4
E+hheL3214qWhPOCOrQPPB+B3Z3L7CwCIQC1myB6KZMhdYkghejL41F2ubdGhlu/
Ou79xeACdiGOgA==
-----END CERTIFICATE-----
";

    /// Test-only leaf certificate signed by `TEST_CA_CERT_PEM` with a non-localhost
    /// SAN (`ember-node.internal`) and both serverAuth and clientAuth EKUs.
    const TEST_NODE_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBkzCCATmgAwIBAgIUXM4Ud8ZWiiOTNwoXjVetXq5si8wwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNZW1iZXItdGVzdC1jYTAgFw0yMDAxMDEwMDAwMDBaGA8yMTIw
MDEwMTAwMDAwMFowHjEcMBoGA1UEAwwTZW1iZXItbm9kZS5pbnRlcm5hbDBZMBMG
ByqGSM49AgEGCCqGSM49AwEHA0IABPM4PbWWmwejUGRyiD/wMCj4RQtU4Hdu59yC
Qq/qELQTO2E6wcy6/JKfojM0T9TTq+GSV/4yYujVV24eY7Q48/CjWTBXMAkGA1Ud
EwQCMAAwCwYDVR0PBAQDAgeAMB0GA1UdJQQWMBQGCCsGAQUFBwMBBggrBgEFBQcD
AjAeBgNVHREEFzAVghNlbWJlci1ub2RlLmludGVybmFsMAoGCCqGSM49BAMCA0gA
MEUCIQDkhykcrqhe0pU63f9dxSVY+qCDSyQ12p5J9rN8Im4VqwIgJHyRtVGUHw2W
lX5IqzrejCb8yc5Wfr9Bn+2hC7XQxr8=
-----END CERTIFICATE-----
";

    /// Matching PKCS#8 P-256 private key for `TEST_NODE_CERT_PEM`.
    const TEST_NODE_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQge2OKJyz5kKStG5Yc
8Sy/T7J1UNVYKJ+yI2jDdMOAeZWhRANCAATzOD21lpsHo1Bkcog/8DAo+EULVOB3
bufcgkKv6hC0EzthOsHMuvySn6IzNE/U06vhklf+MmLo1VduHmO0OPPw
-----END PRIVATE KEY-----
";

    #[test]
    fn healthcheck_target_resolution_covers_plain_tls_and_wildcards() {
        let default_cfg = EmberConfig::default();
        assert_eq!(
            resolve_healthcheck_target(&default_cfg).unwrap(),
            HealthcheckTarget::Plain(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6379))
        );

        let wildcard_v4 = EmberConfig {
            bind: "0.0.0.0".into(),
            port: 6381,
            ..EmberConfig::default()
        };
        assert_eq!(
            resolve_healthcheck_target(&wildcard_v4).unwrap(),
            HealthcheckTarget::Plain(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6381))
        );

        let wildcard_v6 = EmberConfig {
            bind: "[::]".into(),
            port: 0,
            tls_port: 6382,
            ..EmberConfig::default()
        };
        assert_eq!(
            resolve_healthcheck_target(&wildcard_v6).unwrap(),
            HealthcheckTarget::Tls(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 6382))
        );

        let tls_only = EmberConfig {
            bind: "0.0.0.0".into(),
            port: 0,
            tls_port: 6380,
            ..EmberConfig::default()
        };
        assert_eq!(
            resolve_healthcheck_target(&tls_only).unwrap(),
            HealthcheckTarget::Tls(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6380))
        );

        let dual = EmberConfig {
            port: 6379,
            tls_port: 6380,
            ..EmberConfig::default()
        };
        assert_eq!(
            resolve_healthcheck_target(&dual).unwrap(),
            HealthcheckTarget::Plain(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6379))
        );

        let neither = EmberConfig {
            port: 0,
            tls_port: 0,
            ..EmberConfig::default()
        };
        assert!(resolve_healthcheck_target(&neither).is_err());
    }

    async fn spawn_tls_ping_listener(
        tls_cfg: &tls::TlsConfig,
        response: &'static [u8],
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let acceptor = tls::load_tls_acceptor(tls_cfg).expect("valid test TLS config");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(tcp).await.unwrap();
            let mut req = [0u8; 14];
            stream.read_exact(&mut req).await.unwrap();
            assert_eq!(&req, b"*1\r\n$4\r\nPING\r\n");
            stream.write_all(response).await.unwrap();
            stream.shutdown().await.unwrap();
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn healthcheck_tls_succeeds_against_local_tls_and_mtls_listeners() {
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.crt");
        let cert_path = dir.path().join("node.crt");
        let key_path = dir.path().join("node.key");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();
        std::fs::write(&cert_path, TEST_NODE_CERT_PEM).unwrap();
        std::fs::write(&key_path, TEST_NODE_KEY_PEM).unwrap();

        // Plain TLS listener (non-localhost SAN, no client auth)
        let server_tls = tls::TlsConfig {
            cert_file: cert_path.to_string_lossy().into_owned(),
            key_file: key_path.to_string_lossy().into_owned(),
            ca_cert_file: None,
            auth_clients: false,
        };
        let (addr, handle) = spawn_tls_ping_listener(&server_tls, b"+PONG\r\n").await;
        let probe_cfg = EmberConfig {
            port: 0,
            tls_port: addr.port(),
            ..EmberConfig::default()
        };
        assert_eq!(healthcheck_tls(addr, &probe_cfg).await, 0);
        handle.await.unwrap();

        // Mutual TLS listener (requires client certificate signed by CA)
        let server_mtls = tls::TlsConfig {
            cert_file: cert_path.to_string_lossy().into_owned(),
            key_file: key_path.to_string_lossy().into_owned(),
            ca_cert_file: Some(ca_path.to_string_lossy().into_owned()),
            auth_clients: true,
        };
        let (mtls_addr, mtls_handle) = spawn_tls_ping_listener(&server_mtls, b"+PONG\r\n").await;
        let mtls_probe_cfg = EmberConfig {
            port: 0,
            tls_port: mtls_addr.port(),
            tls_cert_file: cert_path.to_string_lossy().into_owned(),
            tls_key_file: key_path.to_string_lossy().into_owned(),
            tls_ca_cert_file: ca_path.to_string_lossy().into_owned(),
            tls_auth_clients: "auto".into(),
            ..EmberConfig::default()
        };
        assert_eq!(healthcheck_tls(mtls_addr, &mtls_probe_cfg).await, 0);
        mtls_handle.await.unwrap();

        // Non-PONG response fails the healthcheck
        let (bad_addr, bad_handle) = spawn_tls_ping_listener(&server_tls, b"-ERR no\r\n").await;
        assert_eq!(healthcheck_tls(bad_addr, &probe_cfg).await, 1);
        bad_handle.await.unwrap();
    }

    #[test]
    fn data_dir_lock_is_exclusive_and_released_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let lock = acquire_data_dir_lock(dir.path()).unwrap();

        let err = acquire_data_dir_lock(dir.path()).unwrap_err();
        assert!(err.contains("already locked"), "{err}");

        drop(lock);
        assert!(acquire_data_dir_lock(dir.path()).is_ok());
    }

    #[test]
    fn version_flag_exits_zero_and_prints_crate_version() {
        let expected = format!("ember-server {}", env!("CARGO_PKG_VERSION"));
        for flag in ["--version", "-V"] {
            let err = Args::try_parse_from(["ember-server", flag])
                .err()
                .expect("version flag should short-circuit parsing");
            assert_eq!(err.kind(), clap::error::ErrorKind::DisplayVersion);
            assert_eq!(err.exit_code(), 0);
            assert_eq!(err.to_string().trim(), expected);
        }
    }

    #[test]
    fn vendored_proto_matches_workspace_canonical_proto() {
        let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let vendored = manifest_dir.join("proto/ember/v1/ember.proto");
        let canonical = manifest_dir.join("../../proto/ember/v1/ember.proto");
        assert!(
            vendored.exists(),
            "vendored proto missing at {}",
            vendored.display()
        );
        if canonical.exists() {
            assert_eq!(
                std::fs::read(&vendored).unwrap(),
                std::fs::read(&canonical).unwrap(),
                "crates/ember-server/proto/ember/v1/ember.proto drifted from proto/ember/v1/ember.proto"
            );
        }
    }
}
