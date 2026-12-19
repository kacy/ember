//! Server configuration parsing and runtime config registry.
//!
//! Handles conversion from CLI-friendly strings (like "100M", "1G")
//! to the internal config types used by the engine. Also provides a
//! `ConfigRegistry` for CONFIG GET/SET support at runtime.
//!
//! Configuration resolution order (highest priority wins):
//!   defaults → TOML file → env vars → CLI flags

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use ember_core::{
    glob_match_nocase, EngineConfig, EvictionPolicy, ShardConfig, ShardPersistenceConfig,
};
use ember_persistence::aof::FsyncPolicy;
use serde::{Deserialize, Serialize};

/// Parses a human-readable byte size string into a number of bytes.
///
/// Supports suffixes: K/KB (kibibytes), M/MB (mebibytes), G/GB (gibibytes).
/// Plain numbers are treated as bytes. Case insensitive.
///
/// # Examples
///
/// - "1024" → 1024
/// - "100K" → 102400
/// - "50M" → 52428800
/// - "2G" → 2147483648
pub fn parse_byte_size(input: &str) -> Result<usize, String> {
    let input = input.trim();
    if input.is_empty() {
        return Err("empty byte size string".into());
    }

    let upper = input.to_ascii_uppercase();

    let (num_str, multiplier) = if let Some(n) = upper.strip_suffix("GB") {
        (n, 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("MB") {
        (n, 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix("KB") {
        (n, 1024)
    } else if let Some(n) = upper.strip_suffix('G') {
        (n, 1024 * 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix('M') {
        (n, 1024 * 1024)
    } else if let Some(n) = upper.strip_suffix('K') {
        (n, 1024)
    } else {
        (upper.as_str(), 1)
    };

    let num: usize = num_str
        .parse()
        .map_err(|_| format!("invalid byte size: '{input}'"))?;

    num.checked_mul(multiplier)
        .ok_or_else(|| format!("byte size overflow: '{input}'"))
}

/// Parses an eviction policy name from a CLI string.
pub fn parse_eviction_policy(input: &str) -> Result<EvictionPolicy, String> {
    match input.to_ascii_lowercase().as_str() {
        "noeviction" => Ok(EvictionPolicy::NoEviction),
        "allkeys-lru" => Ok(EvictionPolicy::AllKeysLru),
        _ => Err(format!(
            "unknown eviction policy '{input}'. valid options: noeviction, allkeys-lru"
        )),
    }
}

/// Parses an fsync policy name from a CLI string.
pub fn parse_fsync_policy(input: &str) -> Result<FsyncPolicy, String> {
    match input.to_ascii_lowercase().as_str() {
        "always" => Ok(FsyncPolicy::Always),
        "everysec" => Ok(FsyncPolicy::EverySec),
        "no" => Ok(FsyncPolicy::No),
        _ => Err(format!(
            "unknown fsync policy '{input}'. valid options: always, everysec, no"
        )),
    }
}

/// Splits a server-wide memory limit evenly across shards, rounding down so
/// the shards together never exceed the total.
pub fn per_shard_memory(total: usize, shard_count: usize) -> usize {
    total / shard_count.max(1)
}

/// Builds an `EngineConfig` from parsed server options.
///
/// `max_memory` is the total server limit — it gets divided evenly
/// across shards so each shard enforces its own share.
pub fn build_engine_config(
    max_memory: Option<usize>,
    eviction_policy: EvictionPolicy,
    shard_count: usize,
    persistence: Option<ShardPersistenceConfig>,
    shard_channel_buffer: usize,
) -> EngineConfig {
    let per_shard_memory = max_memory.map(|total| per_shard_memory(total, shard_count));

    EngineConfig {
        shard: ShardConfig {
            max_memory: per_shard_memory,
            eviction_policy,
            ..ShardConfig::default()
        },
        persistence,
        replication_tx: None,
        expired_tx: None,
        #[cfg(feature = "protobuf")]
        schema_registry: None,
        shard_channel_buffer,
    }
}

// ---------------------------------------------------------------------------
// EmberConfig: unified TOML configuration
// ---------------------------------------------------------------------------

/// Resolves `tls-auth-clients` (`"auto"`, `""`, `"yes"`/`"true"`/`"1"`,
/// `"no"`/`"false"`/`"0"`) given whether `tls-ca-cert-file` is configured.
///
/// When unset or `"auto"`, client certificates are required whenever a CA file
/// is configured (`has_ca == true`), enabling mTLS as documented. Explicit
/// `"yes"` without a CA file is rejected; explicit `"no"` opts out.
pub fn resolve_tls_auth_clients(value: &str, has_ca: bool) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "" | "auto" => Ok(has_ca),
        "yes" | "true" | "1" => {
            if !has_ca {
                Err("tls-auth-clients requires tls-ca-cert-file".into())
            } else {
                Ok(true)
            }
        }
        "no" | "false" | "0" => Ok(false),
        _ => Err("tls-auth-clients must be 'yes', 'no', or 'auto'".into()),
    }
}

/// Top-level configuration loaded from a TOML file.
///
/// Every field has a default matching the current hard-coded values so a
/// completely empty file is valid. Fields are grouped into sections that
/// mirror the TOML layout.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct EmberConfig {
    // -- server --
    pub bind: String,
    pub port: u16,
    /// Number of shards. 0 means auto-detect CPU cores.
    pub shards: usize,
    pub requirepass: String,
    /// Path to an ACL file with `user <name> <rules...>` lines, loaded at
    /// startup. Empty means only the `default` user exists.
    pub aclfile: String,
    pub data_dir: String,

    // -- connections --
    pub maxclients: usize,
    pub idle_timeout_secs: u64,
    pub max_pipeline_depth: usize,
    pub max_auth_failures: u32,

    // -- memory --
    pub maxmemory: String,
    pub maxmemory_policy: String,

    // -- persistence --
    pub appendonly: bool,
    pub appendfsync: String,
    pub active_expiry_interval_ms: u64,
    pub aof_fsync_interval_secs: u64,
    /// automatically trigger a background save every N seconds. 0 = disabled.
    pub save_interval_secs: u64,
    /// Path to a 32-byte key that encrypts the AOF and snapshots. Needs a
    /// build with the `encryption` feature.
    pub encryption_key_file: String,

    // -- protobuf and grpc --
    /// Enables the PROTO.* commands. Needs a build with the `protobuf` feature.
    pub protobuf: bool,
    /// Port for the gRPC listener, which builds with the `grpc` feature
    /// have. 0 disables it.
    pub grpc_port: u16,

    // -- monitoring --
    pub metrics_port: u16,
    pub slowlog_log_slower_than: i64,
    pub slowlog_max_len: usize,

    // -- tls --
    pub tls_port: u16,
    pub tls_cert_file: String,
    pub tls_key_file: String,
    pub tls_ca_cert_file: String,
    pub tls_auth_clients: String,

    // -- protected mode --
    /// `yes` refuses remote clients while the default user needs no
    /// password and the server is bound to a public address. `no` turns
    /// that off, for a network that is already private, such as a
    /// container's.
    pub protected_mode: String,

    // -- notifications --
    pub notify_keyspace_events: String,

    // -- protocol limits --
    pub max_key_len: String,
    pub max_value_len: String,
    pub max_subscriptions_per_connection: usize,
    pub max_pattern_len: usize,
    pub read_buffer_capacity: usize,
    pub max_buffer_size: String,

    // -- cluster (nested table) --
    pub cluster: ClusterConfig,

    // -- engine internals (nested table) --
    pub engine: EngineInternalsConfig,
}

impl Default for EmberConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1".into(),
            port: 6379,
            shards: 0,
            requirepass: String::new(),
            aclfile: String::new(),
            data_dir: String::new(),

            maxclients: 10_000,
            idle_timeout_secs: 300,
            max_pipeline_depth: 10_000,
            max_auth_failures: 10,

            maxmemory: String::new(),
            maxmemory_policy: "noeviction".into(),

            appendonly: false,
            appendfsync: "everysec".into(),
            active_expiry_interval_ms: 100,
            aof_fsync_interval_secs: 1,
            save_interval_secs: 0,
            encryption_key_file: String::new(),

            protobuf: false,
            grpc_port: 6380,

            metrics_port: 0,
            slowlog_log_slower_than: 10_000,
            slowlog_max_len: 128,

            tls_port: 0,
            tls_cert_file: String::new(),
            tls_key_file: String::new(),
            tls_ca_cert_file: String::new(),
            tls_auth_clients: "auto".into(),
            protected_mode: "yes".into(),

            notify_keyspace_events: String::new(),

            max_key_len: "512kb".into(),
            max_value_len: "512mb".into(),
            max_subscriptions_per_connection: 10_000,
            max_pattern_len: crate::pubsub::MAX_PATTERN_LEN,
            read_buffer_capacity: 4096,
            max_buffer_size: "64mb".into(),

            cluster: ClusterConfig::default(),
            engine: EngineInternalsConfig::default(),
        }
    }
}

impl std::fmt::Debug for EmberConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let requirepass = if self.requirepass.is_empty() {
            ""
        } else {
            "[REDACTED]"
        };
        f.debug_struct("EmberConfig")
            .field("bind", &self.bind)
            .field("port", &self.port)
            .field("shards", &self.shards)
            .field("requirepass", &requirepass)
            .field("aclfile", &self.aclfile)
            .field("data_dir", &self.data_dir)
            .field("maxclients", &self.maxclients)
            .field("idle_timeout_secs", &self.idle_timeout_secs)
            .field("max_pipeline_depth", &self.max_pipeline_depth)
            .field("max_auth_failures", &self.max_auth_failures)
            .field("maxmemory", &self.maxmemory)
            .field("maxmemory_policy", &self.maxmemory_policy)
            .field("appendonly", &self.appendonly)
            .field("appendfsync", &self.appendfsync)
            .field("active_expiry_interval_ms", &self.active_expiry_interval_ms)
            .field("aof_fsync_interval_secs", &self.aof_fsync_interval_secs)
            .field("save_interval_secs", &self.save_interval_secs)
            .field("encryption_key_file", &self.encryption_key_file)
            .field("protobuf", &self.protobuf)
            .field("grpc_port", &self.grpc_port)
            .field("metrics_port", &self.metrics_port)
            .field("slowlog_log_slower_than", &self.slowlog_log_slower_than)
            .field("slowlog_max_len", &self.slowlog_max_len)
            .field("tls_port", &self.tls_port)
            .field("tls_cert_file", &self.tls_cert_file)
            .field("tls_key_file", &self.tls_key_file)
            .field("tls_ca_cert_file", &self.tls_ca_cert_file)
            .field("tls_auth_clients", &self.tls_auth_clients)
            .field("protected_mode", &self.protected_mode)
            .field("notify_keyspace_events", &self.notify_keyspace_events)
            .field("max_key_len", &self.max_key_len)
            .field("max_value_len", &self.max_value_len)
            .field(
                "max_subscriptions_per_connection",
                &self.max_subscriptions_per_connection,
            )
            .field("max_pattern_len", &self.max_pattern_len)
            .field("read_buffer_capacity", &self.read_buffer_capacity)
            .field("max_buffer_size", &self.max_buffer_size)
            .field("cluster", &self.cluster)
            .field("engine", &self.engine)
            .finish()
    }
}

/// Cluster-specific configuration (`[cluster]` section).
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct ClusterConfig {
    pub enabled: bool,
    pub bootstrap: bool,
    pub port_offset: u16,
    /// Ignored. Raft was removed; the key is still accepted so older
    /// config files load.
    pub raft_port_offset: u16,
    pub node_timeout_ms: u64,
    pub auth_pass: String,
    pub gossip: GossipSection,
}

impl std::fmt::Debug for ClusterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let auth_pass = if self.auth_pass.is_empty() {
            ""
        } else {
            "[REDACTED]"
        };
        f.debug_struct("ClusterConfig")
            .field("enabled", &self.enabled)
            .field("bootstrap", &self.bootstrap)
            .field("port_offset", &self.port_offset)
            .field("raft_port_offset", &self.raft_port_offset)
            .field("node_timeout_ms", &self.node_timeout_ms)
            .field("auth_pass", &auth_pass)
            .field("gossip", &self.gossip)
            .finish()
    }
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bootstrap: false,
            port_offset: 10_000,
            raft_port_offset: 10_001,
            node_timeout_ms: 5_000,
            auth_pass: String::new(),
            gossip: GossipSection::default(),
        }
    }
}

/// Gossip tuning parameters (`[cluster.gossip]` section).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct GossipSection {
    pub protocol_period_ms: u64,
    /// Direct probe timeout. 0 means half of `node-timeout-ms`.
    pub probe_timeout_ms: u64,
    pub suspicion_multiplier: u32,
    pub indirect_probes: usize,
    pub max_piggyback: usize,
}

impl Default for GossipSection {
    fn default() -> Self {
        Self {
            protocol_period_ms: 1_000,
            probe_timeout_ms: 0,
            suspicion_multiplier: 5,
            indirect_probes: 3,
            max_piggyback: 10,
        }
    }
}

/// Engine internal tuning (`[engine]` section).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct EngineInternalsConfig {
    pub shard_channel_buffer: usize,
    pub replication_broadcast_capacity: usize,
    pub stats_poll_interval_secs: u64,
}

impl Default for EngineInternalsConfig {
    fn default() -> Self {
        Self {
            shard_channel_buffer: 256,
            replication_broadcast_capacity: 65_536,
            stats_poll_interval_secs: 5,
        }
    }
}

impl EmberConfig {
    /// Loads config from a TOML file, falling back to defaults for any
    /// missing fields. Returns an error if the file can't be read or
    /// contains unknown fields.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let contents = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read config file '{}': {e}", path.display()))?;
        toml::from_str(&contents)
            .map_err(|e| format!("failed to parse config file '{}': {e}", path.display()))
    }

    /// Serializes the current config to a TOML string.
    pub fn to_toml(&self) -> Result<String, String> {
        toml::to_string_pretty(self).map_err(|e| format!("failed to serialize config: {e}"))
    }

    /// Derives `ConnectionLimits` from this config, resolving byte-size
    /// strings to concrete numbers.
    pub fn connection_limits(&self) -> Result<ConnectionLimits, String> {
        let max_key_len = if self.max_key_len.is_empty() {
            512 * 1024
        } else {
            parse_byte_size(&self.max_key_len)?
        };
        let max_value_len = if self.max_value_len.is_empty() {
            512 * 1024 * 1024
        } else {
            parse_byte_size(&self.max_value_len)?
        };
        let max_buf_size = if self.max_buffer_size.is_empty() {
            64 * 1024 * 1024
        } else {
            parse_byte_size(&self.max_buffer_size)?
        };

        // sanity checks — catch misconfiguration early rather than at runtime
        if max_buf_size < self.read_buffer_capacity {
            return Err(format!(
                "max-buffer-size ({max_buf_size}) must be >= read-buffer-capacity ({})",
                self.read_buffer_capacity
            ));
        }
        if max_key_len == 0 {
            return Err("max-key-len must be > 0".into());
        }
        if max_value_len == 0 {
            return Err("max-value-len must be > 0".into());
        }
        if self.maxclients == 0 {
            // a zero-permit semaphore would drop every client
            return Err("maxclients must be > 0".into());
        }
        if self.engine.stats_poll_interval_secs == 0 {
            // a zero interval panics in the stats poller's timer
            return Err("stats-poll-interval-secs must be > 0".into());
        }
        if self.engine.replication_broadcast_capacity == 0 {
            // a broadcast channel can't have zero capacity
            return Err("replication-broadcast-capacity must be > 0".into());
        }

        Ok(ConnectionLimits {
            buf_capacity: self.read_buffer_capacity,
            max_buf_size,
            // 0 means no timeout, as with Redis's `timeout 0`
            idle_timeout: match self.idle_timeout_secs {
                0 => None,
                secs => Some(Duration::from_secs(secs)),
            },
            max_auth_failures: self.max_auth_failures,
            max_subscriptions_per_conn: self.max_subscriptions_per_connection,
            max_pattern_len: self.max_pattern_len,
            max_pipeline_depth: self.max_pipeline_depth,
            max_key_len,
            max_value_len,
            max_command_memory: 128 * 1024 * 1024, // 128MB
            stats_poll_interval: Duration::from_secs(self.engine.stats_poll_interval_secs),
        })
    }

    /// Builds the runtime `ConfigRegistry` from this config's values.
    pub fn to_registry(&self) -> ConfigRegistry {
        let mut params = HashMap::new();
        params.insert("port".into(), self.port.to_string());
        params.insert("bind-address".into(), self.bind.clone());
        params.insert(
            "maxmemory".into(),
            if self.maxmemory.is_empty() {
                "0".into()
            } else {
                parse_byte_size(&self.maxmemory)
                    .map(|v| v.to_string())
                    .unwrap_or_else(|_| "0".into())
            },
        );
        params.insert("maxmemory-policy".into(), self.maxmemory_policy.clone());
        params.insert(
            "appendonly".into(),
            if self.appendonly { "yes" } else { "no" }.into(),
        );
        params.insert("appendfsync".into(), self.appendfsync.clone());
        params.insert(
            "slowlog-log-slower-than".into(),
            self.slowlog_log_slower_than.to_string(),
        );
        params.insert("slowlog-max-len".into(), self.slowlog_max_len.to_string());
        params.insert("maxclients".into(), self.maxclients.to_string());
        params.insert(
            "idle-timeout-secs".into(),
            self.idle_timeout_secs.to_string(),
        );
        params.insert(
            "max-pipeline-depth".into(),
            self.max_pipeline_depth.to_string(),
        );
        params.insert(
            "max-auth-failures".into(),
            self.max_auth_failures.to_string(),
        );
        params.insert(
            "active-expiry-interval-ms".into(),
            self.active_expiry_interval_ms.to_string(),
        );
        params.insert(
            "aof-fsync-interval-secs".into(),
            self.aof_fsync_interval_secs.to_string(),
        );
        params.insert(
            "save-interval-secs".into(),
            self.save_interval_secs.to_string(),
        );
        params.insert(
            "notify-keyspace-events".into(),
            self.notify_keyspace_events.clone(),
        );
        params.insert("max-key-len".into(), self.max_key_len.clone());
        params.insert("max-value-len".into(), self.max_value_len.clone());
        params.insert(
            "max-subscriptions-per-connection".into(),
            self.max_subscriptions_per_connection.to_string(),
        );
        params.insert("max-pattern-len".into(), self.max_pattern_len.to_string());
        params.insert(
            "read-buffer-capacity".into(),
            self.read_buffer_capacity.to_string(),
        );
        params.insert("max-buffer-size".into(), self.max_buffer_size.clone());
        params.insert(
            "shard-channel-buffer".into(),
            self.engine.shard_channel_buffer.to_string(),
        );
        params.insert(
            "replication-broadcast-capacity".into(),
            self.engine.replication_broadcast_capacity.to_string(),
        );
        params.insert(
            "stats-poll-interval-secs".into(),
            self.engine.stats_poll_interval_secs.to_string(),
        );
        let effective_tls_auth = match resolve_tls_auth_clients(
            &self.tls_auth_clients,
            !self.tls_ca_cert_file.is_empty(),
        ) {
            Ok(true) => "yes".into(),
            Ok(false) => "no".into(),
            Err(_) => self.tls_auth_clients.clone(),
        };
        params.insert("tls-auth-clients".into(), effective_tls_auth);
        ConfigRegistry::new(params)
    }

    /// Resolves the shard count: uses the configured value, or CPU count
    /// if set to 0.
    pub fn resolved_shard_count(&self) -> usize {
        if self.shards == 0 {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        } else {
            self.shards
        }
    }

    /// Resolves the data directory as an optional `PathBuf`.
    pub fn data_dir_path(&self) -> Option<PathBuf> {
        if self.data_dir.is_empty() {
            None
        } else {
            Some(PathBuf::from(&self.data_dir))
        }
    }

    /// Parses `maxmemory` into an optional byte count.
    pub fn max_memory_bytes(&self) -> Result<Option<usize>, String> {
        if self.maxmemory.is_empty() || self.maxmemory == "0" {
            Ok(None)
        } else {
            parse_byte_size(&self.maxmemory).map(Some)
        }
    }

    /// Parses `metrics-port`, returning `None` when 0 (disabled).
    pub fn metrics_port(&self) -> Option<u16> {
        if self.metrics_port == 0 {
            None
        } else {
            Some(self.metrics_port)
        }
    }

    /// Parses `tls-port`, returning `None` when 0 (disabled).
    pub fn tls_port(&self) -> Option<u16> {
        if self.tls_port == 0 {
            None
        } else {
            Some(self.tls_port)
        }
    }

    /// Returns the requirepass value, or `None` if empty.
    pub fn requirepass(&self) -> Option<&str> {
        (!self.requirepass.is_empty()).then_some(self.requirepass.as_str())
    }
}

/// Runtime limits derived from `EmberConfig` at startup.
///
/// Stored on `ServerContext` and read by connection handlers on the
/// hot path. All values are plain types — no allocations per-access.
#[derive(Debug, Clone)]
pub struct ConnectionLimits {
    pub buf_capacity: usize,
    pub max_buf_size: usize,
    /// Idle read timeout, or `None` when disabled (`idle-timeout-secs = 0`).
    pub idle_timeout: Option<Duration>,
    pub max_auth_failures: u32,
    pub max_subscriptions_per_conn: usize,
    pub max_pattern_len: usize,
    pub max_pipeline_depth: usize,
    pub max_key_len: usize,
    pub max_value_len: usize,
    /// Total bytes allowed across all keys and values in a single command.
    ///
    /// Guards against DoS via commands like MSET or LPUSH with millions of
    /// small elements that individually pass the per-item checks. Defaults
    /// to 128MB.
    pub max_command_memory: usize,
    pub stats_poll_interval: Duration,
}

/// Runtime configuration registry for CONFIG GET/SET.
///
/// Stores all server parameters as strings (matching Redis convention).
/// Only a small whitelist of parameters are mutable at runtime — the
/// rest return an error on CONFIG SET.
///
/// Clones share the underlying parameter map so background tasks like
/// `CONFIG REWRITE` read live values inside the rewrite mutex.
#[derive(Clone)]
pub struct ConfigRegistry {
    params: Arc<RwLock<HashMap<String, String>>>,
}

impl std::fmt::Debug for ConfigRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigRegistry").finish_non_exhaustive()
    }
}

/// Parameters that can be changed at runtime via CONFIG SET.
///
/// Each takes effect immediately: slowlog settings update the slow log,
/// memory settings are broadcast to the shards, and keyspace events update
/// the notification flags. Connection limits such as maxclients are read
/// once at startup, so they are not listed here.
const MUTABLE_PARAMS: &[&str] = &[
    "slowlog-log-slower-than",
    "slowlog-max-len",
    "maxmemory",
    "maxmemory-policy",
    "notify-keyspace-events",
];

impl ConfigRegistry {
    /// Creates a new registry from the initial parameter map.
    pub fn new(params: HashMap<String, String>) -> Self {
        Self {
            params: Arc::new(RwLock::new(params)),
        }
    }

    /// Returns all parameters matching the glob pattern.
    ///
    /// Supports `*` as a wildcard prefix/suffix/standalone. Simple glob
    /// matching is sufficient — monitoring tools typically use `*` or
    /// exact names.
    pub fn get_matching(&self, pattern: &str) -> Vec<(String, String)> {
        let params = self.params.read().unwrap_or_else(|e| e.into_inner());
        let mut results: Vec<_> = params
            .iter()
            .filter(|(k, _)| glob_match_nocase(pattern, k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        results.sort_by(|a, b| a.0.cmp(&b.0));
        results
    }

    /// Sets a configuration parameter at runtime.
    ///
    /// Only parameters in the mutable whitelist can be changed. Numeric and
    /// enum parameters are validated before storing.
    pub fn set(&self, param: &str, value: &str) -> Result<(), String> {
        let key = param.to_ascii_lowercase();
        if !MUTABLE_PARAMS.contains(&key.as_str()) {
            return Err(format!("ERR Unsupported CONFIG parameter: {param}"));
        }

        // validate numeric and enum params before storing
        match key.as_str() {
            "slowlog-log-slower-than" => {
                let v = value.parse::<i64>().map_err(|_| {
                    format!("ERR Invalid argument '{value}' for CONFIG SET '{key}'")
                })?;
                if v < -1 {
                    return Err(format!(
                        "ERR Invalid argument '{value}' for CONFIG SET '{key}' (must be >= -1)"
                    ));
                }
            }
            "slowlog-max-len" => {
                value.parse::<usize>().map_err(|_| {
                    format!("ERR Invalid argument '{value}' for CONFIG SET '{key}'")
                })?;
            }
            "maxmemory" => {
                // Allow "0" (unlimited) or a memory string like "100M", "1G".
                parse_byte_size(value).map_err(|_| {
                    format!("ERR Invalid argument '{value}' for CONFIG SET '{key}'")
                })?;
            }
            "maxmemory-policy" => {
                parse_eviction_policy(value).map_err(|_| {
                    format!(
                        "ERR Invalid argument '{value}' for CONFIG SET '{key}': \
                         supported policies are noeviction and allkeys-lru"
                    )
                })?;
            }
            "notify-keyspace-events" => {} // any string is valid; parsed at runtime
            _ => {}
        }

        let mut params = self.params.write().unwrap_or_else(|e| e.into_inner());
        params.insert(key, value.to_string());
        Ok(())
    }

    /// Returns the current effective memory limit in bytes, or `None` for unlimited.
    pub fn memory_limit(&self) -> Option<usize> {
        let params = self.params.read().unwrap_or_else(|e| e.into_inner());
        params
            .get("maxmemory")
            .and_then(|v| parse_byte_size(v).ok())
            .filter(|&n| n > 0)
    }

    /// Returns the current eviction policy.
    pub fn eviction_policy(&self) -> EvictionPolicy {
        let params = self.params.read().unwrap_or_else(|e| e.into_inner());
        params
            .get("maxmemory-policy")
            .and_then(|v| parse_eviction_policy(v).ok())
            .unwrap_or(EvictionPolicy::NoEviction)
    }

    /// Writes the runtime parameters back into the config file.
    ///
    /// Loads the file as it is on disk and overlays only the parameters
    /// CONFIG SET can change. Settings the registry does not hold, such as
    /// requirepass, TLS, persistence and cluster options, are kept as they
    /// are. Writes atomically through a temp file and a rename.
    pub fn rewrite(&self, config_path: &Path) -> Result<(), String> {
        // one rewrite at a time: they share the temp file, and the last
        // one written must hold the newest values
        static REWRITE: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _rewriting = REWRITE.lock().unwrap_or_else(|e| e.into_inner());
        let mut cfg = EmberConfig::from_file(config_path)
            .map_err(|e| format!("ERR CONFIG REWRITE failed: {e}"))?;
        {
            let params = self.params.read().unwrap_or_else(|e| e.into_inner());
            for &key in MUTABLE_PARAMS {
                let Some(raw) = params.get(key) else {
                    continue;
                };
                let bad_value =
                    || format!("ERR CONFIG REWRITE failed: invalid value '{raw}' for '{key}'");
                match key {
                    "slowlog-log-slower-than" => {
                        cfg.slowlog_log_slower_than = raw.parse().map_err(|_| bad_value())?
                    }
                    "slowlog-max-len" => {
                        cfg.slowlog_max_len = raw.parse().map_err(|_| bad_value())?
                    }
                    "maxmemory" => cfg.maxmemory = raw.clone(),
                    "maxmemory-policy" => cfg.maxmemory_policy = raw.clone(),
                    "notify-keyspace-events" => cfg.notify_keyspace_events = raw.clone(),
                    other => {
                        return Err(format!(
                            "ERR CONFIG REWRITE does not know how to save '{other}'"
                        ))
                    }
                }
            }
        }

        let toml_str = cfg.to_toml()?;

        write_private(config_path, toml_str.as_bytes())
            .map_err(|e| format!("ERR failed to write config: {e}"))
    }
}

/// Replaces `path` with `contents` atomically, through a temp file and a
/// rename. The file may hold requirepass, so the temp file is created
/// readable by the owner only, then given the permissions `path` had.
fn write_private(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    struct TempFileGuard {
        path: PathBuf,
        armed: bool,
    }

    impl Drop for TempFileGuard {
        fn drop(&mut self) {
            if self.armed {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }

    let permissions = std::fs::metadata(path)?.permissions();
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);
    // a temp file left by a crash keeps its old permissions when reopened
    let _ = std::fs::remove_file(&tmp_path);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&tmp_path)?;
    let mut guard = TempFileGuard {
        path: tmp_path,
        armed: true,
    };

    file.write_all(contents)?;
    file.set_permissions(permissions)?;
    file.sync_all()?;
    drop(file);

    std::fs::rename(&guard.path, path)?;
    guard.armed = false;

    // fsync parent directory so the rename is durable across power loss
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        let dir = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(dir_file) = std::fs::File::open(dir) {
            let _ = dir_file.sync_all();
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn a_rewritten_config_keeps_its_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ember.toml");
        std::fs::write(&path, "requirepass = \"old\"\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();

        write_private(&path, b"requirepass = \"new\"\n").unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(std::fs::read_to_string(&path).unwrap().contains("new"));
    }

    #[test]
    fn parse_plain_bytes() {
        assert_eq!(parse_byte_size("1024").unwrap(), 1024);
    }

    #[test]
    fn parse_kilobytes() {
        assert_eq!(parse_byte_size("100K").unwrap(), 100 * 1024);
        assert_eq!(parse_byte_size("100KB").unwrap(), 100 * 1024);
        assert_eq!(parse_byte_size("100k").unwrap(), 100 * 1024);
    }

    #[test]
    fn parse_megabytes() {
        assert_eq!(parse_byte_size("50M").unwrap(), 50 * 1024 * 1024);
        assert_eq!(parse_byte_size("50MB").unwrap(), 50 * 1024 * 1024);
    }

    #[test]
    fn parse_gigabytes() {
        assert_eq!(parse_byte_size("2G").unwrap(), 2 * 1024 * 1024 * 1024);
        assert_eq!(parse_byte_size("2GB").unwrap(), 2 * 1024 * 1024 * 1024);
    }

    #[test]
    fn parse_empty_is_error() {
        assert!(parse_byte_size("").is_err());
    }

    #[test]
    fn parse_invalid_is_error() {
        assert!(parse_byte_size("abc").is_err());
        assert!(parse_byte_size("M").is_err());
    }

    #[test]
    fn parse_eviction_policies() {
        assert_eq!(
            parse_eviction_policy("noeviction").unwrap(),
            EvictionPolicy::NoEviction
        );
        assert_eq!(
            parse_eviction_policy("allkeys-lru").unwrap(),
            EvictionPolicy::AllKeysLru
        );
        assert_eq!(
            parse_eviction_policy("ALLKEYS-LRU").unwrap(),
            EvictionPolicy::AllKeysLru
        );
    }

    #[test]
    fn parse_unknown_policy_is_error() {
        assert!(parse_eviction_policy("random").is_err());
    }

    #[test]
    fn parse_fsync_policies() {
        assert_eq!(parse_fsync_policy("always").unwrap(), FsyncPolicy::Always);
        assert_eq!(
            parse_fsync_policy("everysec").unwrap(),
            FsyncPolicy::EverySec
        );
        assert_eq!(parse_fsync_policy("no").unwrap(), FsyncPolicy::No);
        assert_eq!(parse_fsync_policy("ALWAYS").unwrap(), FsyncPolicy::Always);
    }

    #[test]
    fn parse_unknown_fsync_policy_is_error() {
        assert!(parse_fsync_policy("sometimes").is_err());
    }

    #[test]
    fn build_config_divides_memory() {
        let cfg = build_engine_config(Some(400), EvictionPolicy::AllKeysLru, 4, None, 0);
        assert_eq!(cfg.shard.max_memory, Some(100));
        assert_eq!(cfg.shard.eviction_policy, EvictionPolicy::AllKeysLru);
    }

    #[test]
    fn build_config_no_limit() {
        let cfg = build_engine_config(None, EvictionPolicy::NoEviction, 4, None, 0);
        assert_eq!(cfg.shard.max_memory, None);
    }

    #[test]
    fn config_registry_get_matching() {
        let mut params = HashMap::new();
        params.insert("port".into(), "6379".into());
        params.insert("maxmemory".into(), "0".into());
        params.insert("slowlog-log-slower-than".into(), "10000".into());
        let registry = ConfigRegistry::new(params);

        let all = registry.get_matching("*");
        assert_eq!(all.len(), 3);

        let slow = registry.get_matching("slow*");
        assert_eq!(slow.len(), 1);
        assert_eq!(slow[0].0, "slowlog-log-slower-than");
    }

    #[test]
    fn config_registry_set_mutable() {
        let mut params = HashMap::new();
        params.insert("slowlog-log-slower-than".into(), "10000".into());
        let registry = ConfigRegistry::new(params);

        assert!(registry.set("slowlog-log-slower-than", "5000").is_ok());
        let result = registry.get_matching("slowlog-log-slower-than");
        assert_eq!(result[0].1, "5000");
    }

    #[test]
    fn config_registry_set_maxmemory_accepted() {
        let mut params = HashMap::new();
        params.insert("maxmemory".into(), "100M".into());
        let registry = ConfigRegistry::new(params);

        // maxmemory is mutable at runtime
        assert!(registry.set("maxmemory", "200M").is_ok());
        assert!(registry.set("maxmemory", "0").is_ok()); // 0 = unlimited
        assert!(registry.set("maxmemory", "not-a-size").is_err());
    }

    #[test]
    fn config_registry_set_immutable_rejected() {
        let params = HashMap::new();
        let registry = ConfigRegistry::new(params);

        // truly immutable params are still rejected
        assert!(registry.set("bind", "0.0.0.0").is_err());
        assert!(registry.set("port", "6380").is_err());
    }

    // -- EmberConfig tests --

    #[test]
    fn default_config_roundtrips_through_toml() {
        let cfg = EmberConfig::default();
        let toml_str = cfg.to_toml().unwrap();
        let parsed: EmberConfig = toml::from_str(&toml_str).unwrap();
        assert_eq!(parsed.port, 6379);
        assert_eq!(parsed.bind, "127.0.0.1");
        assert_eq!(parsed.maxclients, 10_000);
        assert_eq!(parsed.cluster.port_offset, 10_000);
        assert_eq!(parsed.engine.shard_channel_buffer, 256);
    }

    #[test]
    fn partial_toml_uses_defaults() {
        let toml_str = r#"
            port = 7777
            [cluster]
            enabled = true
        "#;
        let cfg: EmberConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.port, 7777);
        assert!(cfg.cluster.enabled);
        // everything else should be default
        assert_eq!(cfg.bind, "127.0.0.1");
        assert_eq!(cfg.maxclients, 10_000);
        assert!(!cfg.appendonly);
    }

    #[test]
    fn example_config_lists_valid_keys_and_defaults() {
        // uncomment every `# key = value` and `# [table]` line
        let example = include_str!("../../../ember.example.toml");
        let uncommented: String = example
            .lines()
            .filter_map(|line| {
                let line = line.strip_prefix("# ")?;
                let (key, _) = line.split_once(" = ").unwrap_or((line, ""));
                let is_key =
                    !key.is_empty() && key.bytes().all(|b| b.is_ascii_lowercase() || b == b'-');
                (is_key || line.starts_with('[')).then_some(line)
            })
            .collect::<Vec<_>>()
            .join("\n");

        let parsed: EmberConfig = toml::from_str(&uncommented).unwrap();
        assert_eq!(parsed.to_toml(), EmberConfig::default().to_toml());
    }

    #[test]
    fn unknown_field_rejected() {
        let toml_str = r#"
            port = 6379
            bogus_field = "nope"
        "#;
        let result: Result<EmberConfig, _> = toml::from_str(toml_str);
        assert!(result.is_err());
    }

    #[test]
    fn connection_limits_from_defaults() {
        let cfg = EmberConfig::default();
        let limits = cfg.connection_limits().unwrap();
        assert_eq!(limits.buf_capacity, 4096);
        assert_eq!(limits.max_buf_size, 64 * 1024 * 1024);
        assert_eq!(limits.idle_timeout, Some(Duration::from_secs(300)));
        assert_eq!(limits.max_key_len, 512 * 1024);
        assert_eq!(limits.max_value_len, 512 * 1024 * 1024);
    }

    #[test]
    fn zero_stats_interval_and_broadcast_capacity_are_refused() {
        let mut cfg = EmberConfig::default();
        cfg.engine.stats_poll_interval_secs = 0;
        assert!(cfg.connection_limits().is_err());
        let mut cfg = EmberConfig::default();
        cfg.engine.replication_broadcast_capacity = 0;
        assert!(cfg.connection_limits().is_err());
    }

    #[test]
    fn idle_timeout_zero_means_never() {
        let cfg = EmberConfig {
            idle_timeout_secs: 0,
            ..Default::default()
        };
        assert_eq!(cfg.connection_limits().unwrap().idle_timeout, None);
    }

    #[test]
    fn config_to_registry_populates_params() {
        let cfg = EmberConfig::default();
        let registry = cfg.to_registry();
        let all = registry.get_matching("*");
        assert!(all.len() > 10);

        let port = registry.get_matching("port");
        assert_eq!(port.len(), 1);
        assert_eq!(port[0].1, "6379");
    }

    #[test]
    fn resolved_shard_count_auto_detects() {
        let cfg = EmberConfig::default();
        assert_eq!(cfg.shards, 0);
        let count = cfg.resolved_shard_count();
        assert!(count >= 1);
    }

    #[test]
    fn resolved_shard_count_explicit() {
        let cfg = EmberConfig {
            shards: 4,
            ..Default::default()
        };
        assert_eq!(cfg.resolved_shard_count(), 4);
    }

    #[test]
    fn max_memory_bytes_parsing() {
        let mut cfg = EmberConfig::default();
        assert_eq!(cfg.max_memory_bytes().unwrap(), None);

        cfg.maxmemory = "100M".into();
        assert_eq!(cfg.max_memory_bytes().unwrap(), Some(100 * 1024 * 1024));

        cfg.maxmemory = "0".into();
        assert_eq!(cfg.max_memory_bytes().unwrap(), None);
    }

    #[test]
    fn config_set_rejects_limits_read_only_at_startup() {
        let registry = EmberConfig::default().to_registry();
        for param in ["maxclients", "idle-timeout-secs", "max-pipeline-depth"] {
            assert!(registry.set(param, "10").is_err(), "{param}");
        }
    }

    #[test]
    fn config_registry_set_validates_numbers() {
        let cfg = EmberConfig::default();
        let registry = cfg.to_registry();

        assert!(registry.set("slowlog-max-len", "not-a-number").is_err());
        assert!(registry.set("slowlog-log-slower-than", "xyz").is_err());
    }

    #[test]
    fn connection_limits_rejects_buffer_mismatch() {
        let cfg = EmberConfig {
            read_buffer_capacity: 1024 * 1024, // 1 MB
            max_buffer_size: "512KB".into(),   // 512 KB < 1 MB
            ..Default::default()
        };
        let result = cfg.connection_limits();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("must be >="));
    }

    #[test]
    fn connection_limits_rejects_zero_maxclients() {
        let cfg = EmberConfig {
            maxclients: 0,
            ..Default::default()
        };
        assert!(cfg.connection_limits().is_err());
    }

    #[test]
    fn connection_limits_rejects_zero_key_len() {
        let cfg = EmberConfig {
            max_key_len: "0".into(),
            ..Default::default()
        };
        let result = cfg.connection_limits();
        assert!(result.is_err());
    }

    #[test]
    fn config_rewrite_keeps_settings_the_registry_does_not_hold() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ember.toml");
        std::fs::write(
            &path,
            "port = 7000\nrequirepass = \"s3cret\"\nappendonly = true\n",
        )
        .unwrap();

        let cfg = EmberConfig::from_file(&path).unwrap();
        let registry = cfg.to_registry();
        registry.set("maxmemory", "100M").unwrap();
        registry.set("slowlog-max-len", "64").unwrap();
        registry.rewrite(&path).unwrap();

        let reloaded = EmberConfig::from_file(&path).unwrap();
        assert_eq!(reloaded.port, 7000);
        assert_eq!(reloaded.requirepass, "s3cret");
        assert!(reloaded.appendonly);
        assert_eq!(reloaded.maxmemory, "100M");
        assert_eq!(reloaded.slowlog_max_len, 64);
    }

    #[test]
    fn config_set_slowlog_rejects_below_minus_one() {
        let cfg = EmberConfig::default();
        let registry = cfg.to_registry();
        // -1 means disabled (valid)
        assert!(registry.set("slowlog-log-slower-than", "-1").is_ok());
        // -2 is invalid
        let result = registry.set("slowlog-log-slower-than", "-2");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("must be >= -1"));
    }

    #[test]
    fn debug_redacts_requirepass_and_cluster_auth_pass() {
        let mut cfg = EmberConfig::default();
        let empty_dbg = format!("{cfg:?}");
        assert!(!empty_dbg.contains("[REDACTED]"));

        cfg.requirepass = "super-secret-pass".into();
        cfg.cluster.auth_pass = "cluster-shared-secret".into();
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-pass"), "{dbg}");
        assert!(!dbg.contains("cluster-shared-secret"), "{dbg}");
        assert!(dbg.contains("[REDACTED]"), "{dbg}");
    }

    #[test]
    fn resolve_tls_auth_clients_defaults_to_mtls_when_ca_set() {
        // default ("auto" or "") enables mTLS when CA cert is configured
        assert_eq!(resolve_tls_auth_clients("auto", false), Ok(false));
        assert_eq!(resolve_tls_auth_clients("auto", true), Ok(true));
        assert_eq!(resolve_tls_auth_clients("", true), Ok(true));
        // explicit opt-out and opt-in
        assert_eq!(resolve_tls_auth_clients("no", true), Ok(false));
        assert_eq!(resolve_tls_auth_clients("yes", true), Ok(true));
        // explicit yes without CA is rejected
        assert!(resolve_tls_auth_clients("yes", false).is_err());
        assert!(resolve_tls_auth_clients("maybe", true).is_err());

        // CONFIG GET tls-auth-clients reflects effective mTLS state
        let mut cfg = EmberConfig::default();
        assert_eq!(
            cfg.to_registry().get_matching("tls-auth-clients")[0].1,
            "no"
        );
        cfg.tls_ca_cert_file = "/etc/ssl/ca.pem".into();
        assert_eq!(
            cfg.to_registry().get_matching("tls-auth-clients")[0].1,
            "yes"
        );
        cfg.tls_auth_clients = "no".into();
        assert_eq!(
            cfg.to_registry().get_matching("tls-auth-clients")[0].1,
            "no"
        );
    }

    #[test]
    fn config_registry_clone_shares_live_params_for_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ember.toml");
        std::fs::write(&path, "port = 6379\n").unwrap();

        let registry = EmberConfig::from_file(&path).unwrap().to_registry();
        let writer = registry.clone();
        // Mutate via original registry AFTER cloning for rewrite
        registry.set("maxmemory", "256M").unwrap();
        writer.rewrite(&path).unwrap();

        let reloaded = EmberConfig::from_file(&path).unwrap();
        assert_eq!(reloaded.maxmemory, "256M");
    }
}
