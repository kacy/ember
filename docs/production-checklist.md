# Production checklist

A practical guide for running Ember in production covering OS configuration, memory sizing, persistence, monitoring, TLS, security, clustering, and backups.

## 1. OS tuning

Before running Ember under production load, adjust four kernel settings.

### Connection queue depth

```ini
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
```

The kernel listen backlog caps how many connections can wait to be accepted. The default (128 on many Linux distributions) is too low for a busy cache. Add these lines to `/etc/sysctl.conf` and apply with `sysctl -p`.

### File descriptor limit

Ember opens one file descriptor per client connection plus descriptors for per-shard AOF and snapshot files. The default per-process limit of 1024 is not enough:

```bash
ulimit -n 65536
```

For systemd deployments, set `LimitNOFILE=65536` in the service unit. For containers, raise `ulimits` in your container runtime.

### Transparent huge pages

The default build instructs jemalloc not to use transparent huge pages (`thp:never`), so Ember's heap stays on normal pages even when host THP is `always`. You only need to change the host setting for a build without jemalloc, which logs a warning at startup when THP is `always`. To disable THP on the host:

```bash
echo never > /sys/kernel/mm/transparent_hugepage/enabled
echo never > /sys/kernel/mm/transparent_hugepage/defrag
```

Persist this through `/etc/rc.local` or a systemd `ExecStartPre` hook.

### TCP keepalive

Detect dead clients faster and reclaim their connections:

```ini
net.ipv4.tcp_keepalive_time = 60
net.ipv4.tcp_keepalive_intvl = 10
net.ipv4.tcp_keepalive_probes = 6
```

This marks a connection dead after roughly 60 + (10 * 6) = 120 seconds of silence from a broken peer.

## 2. Memory sizing

### Maxmemory guideline

Set `maxmemory` to roughly 80% of available RAM. The remaining 20% leaves headroom for the OS page cache (used for AOF and snapshot I/O), client connection buffers and protocol parsing, and per-replica replication queues (up to 256 MiB per replica in cluster mode).

On a 32 GB host, a sensible starting point is:

```toml
maxmemory = "25gb"
```

### Per-key overhead

Each key uses roughly 104 bytes of base entry overhead plus the key bytes, value payload, and hash table bookkeeping (in practice around 200 B/key for short keys and 64-byte string values).

### Capacity formula

```text
rough_keys = maxmemory / (128 + avg_value_size_in_bytes)
```

For 64-byte average values on a 25 GB limit:

```text
rough_keys = 26_843_545_600 / (128 + 64) = ~139 million keys
```

Treat this as an upper bound. Workloads with longer keys or nested collections will hold fewer keys.

### Internal eviction threshold

Ember enforces an effective limit at 90% of `maxmemory` (`max_memory_effective` in `INFO memory`) to absorb accounting variance and write bursts. Evictions or OOM rejections begin once tracked memory reaches that threshold.

### Eviction policy

Ember supports two `maxmemory-policy` settings:

- `noeviction` (default): rejects writes with an OOM error once the limit is reached. Use this when dropping keys silently is unacceptable.
- `allkeys-lru`: evicts approximate least-recently-used keys across the shard via random sampling. Use this for cache workloads where evicting older entries is expected.

```toml
maxmemory-policy = "allkeys-lru"
```

## 3. Persistence

### AOF (append-only file)

Enable AOF when you want write durability across restarts:

```toml
data-dir = "/var/lib/ember"
appendonly = true
appendfsync = "everysec"
```

Ember writes one AOF file per shard (`shard-{id}.aof`). On restart, shards replay their AOF files in parallel, so recovery time scales with the largest shard instead of the whole dataset. Keep `shards` constant across restarts.

`appendfsync` controls when data is flushed to disk:

| Value | Behavior | Risk |
|---|---|---|
| `always` | Fsync after every write, before its reply | Safest, lowest throughput |
| `everysec` | Fsync once per second | A machine crash or power loss can lose up to 1 second of writes |
| `no` | Let the OS decide when to fsync | A machine crash can lose more than a second of writes |

Under every policy, writes reach the OS before their replies are sent, so a crash of the Ember process alone loses no acknowledged write. `everysec` is the right default for most deployments.

### Snapshots

`BGSAVE` triggers a non-blocking, forkless point-in-time snapshot per shard (`shard-{id}.snap`) in `data-dir` and returns `Background saving started` immediately. Ember does not call `fork()` and does not block shards on disk or encryption I/O: pre-mutation copy-on-write capture preserves the point-in-time view while cooperative 256-key chunks stream to a background writer that fsyncs and atomically renames each snapshot into place. Concurrent `BGSAVE` calls return `ERR Background save already in progress`. Track progress and results with `rdb_bgsave_in_progress`, `rdb_last_save_time`, and `rdb_last_bgsave_status` in `INFO persistence` (or `LASTSAVE`).

For periodic automatic snapshots, set `save-interval-secs` (or `--save-interval`):

```toml
save-interval-secs = 900
```

Snapshots pair with AOF so restarts load the latest snapshot and replay only the AOF records written after it.

### Storage

Put `data-dir` on an SSD. AOF writes are sequential, and spinning disks still bottleneck under heavy write load and during snapshots or AOF compaction.

### AOF compaction

Over time the AOF grows as writes accumulate. Run `BGREWRITEAOF` to trigger a non-blocking background snapshot and atomically re-anchor each shard's AOF with a checkpoint plus any writes that arrived during the save. It returns `Background append only file rewriting started` immediately and rejects overlapping rewrites with `ERR Background append only file rewriting already in progress`. Monitor `aof_rewrite_in_progress` and `aof_last_bgrewrite_status` in `INFO persistence`, and leave enough free disk space on the volume for temporary `.snap.tmp` files alongside existing data.

## 4. Monitoring

### Prometheus metrics and health check

Metrics are disabled by default (`metrics-port = 0`). Set a port to expose `/metrics` (Prometheus text format) and `/health` (JSON, HTTP 200 when healthy and 503 when a cluster node's `cluster_state` is not `ok`):

```toml
metrics-port = 9100
```

Example Prometheus scrape config:

```yaml
scrape_configs:
  - job_name: ember
    static_configs:
      - targets: ['localhost:9100']
```

### Metrics to alert on

| Metric | Type | What it signals |
|---|---|---|
| `ember_memory_used_bytes` | Gauge | Tracked memory approaching `maxmemory` |
| `ember_oom_rejections_total` | Counter | Writes rejected due to memory limit |
| `ember_commands_total` | Counter (`cmd`) | Command rate baseline and anomalies |
| `ember_commands_duration_seconds` | Histogram (`cmd`) | Per-command latency distribution (p50/p99) |
| `ember_commands_errors_total` | Counter (`cmd`) | Elevated command error rate |
| `ember_connections_active` | Gauge | Client connection saturation |
| `ember_connections_rejected` | Counter | Connections refused at `maxclients` |
| `ember_auth_failures_total` | Counter (`reason`) | `wrongpass`, `noauth`, or `acl_deny` spikes |
| `ember_keyspace_hits_total` / `ember_keyspace_misses_total` | Counter | Cache hit rate drops |
| `ember_evicted_keys_total` | Counter | Sustained eviction pressure |
| `ember_replication_max_lag_records` | Gauge | Replica falling behind its primary |

A sudden hit rate drop often catches an expiry wave, traffic shift, or client key bug before latency alerts fire.

### Slowlog

Use `SLOWLOG GET` to inspect commands that exceeded `slowlog-log-slower-than` (default `10000` microseconds, or 10 ms).

### `INFO` command

`INFO` (with no arguments) returns all seven sections at once. Pass a single section name to fetch just that section:

- `INFO server`: `ember_version`, `process_id`, `uptime_in_seconds`, `shard_count`, `tcp_port`, `hz`, `config_file`
- `INFO clients`: `connected_clients`, `max_clients`
- `INFO memory`: `used_memory`, `used_memory_human`, `used_memory_peak`, `used_memory_peak_human`, `used_memory_rss`, `used_memory_rss_human`, `mem_fragmentation_ratio`, `max_memory`, `max_memory_human`, `max_memory_effective`, `max_memory_effective_human`
- `INFO persistence`: `persistence_enabled`, `aof_enabled`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`, `rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`
- `INFO stats`: `total_connections_received`, `total_commands_processed`, `instantaneous_ops_per_sec`, `rejected_connections`, `expired_keys`, `evicted_keys`, `oom_rejections`, `keyspace_hits`, `keyspace_misses`
- `INFO keyspace`: `db0:keys=...,expires=...,used_bytes=...`
- `INFO replication`: `role`, `connected_replicas`, `sync_full` (on primaries) or `master_host`, `master_port`, `master_link_status` (on replicas)

Do not pass `INFO all`: Ember matches exact section names and returns an empty string for unknown section names.

### Quick health check (`ember-cli doctor`)

Run `ember-cli doctor` for a one-shot diagnostic report covering `PING` latency, server metadata, client utilization, memory, `DBSIZE`, `SLOWLOG LEN`, hit rate, persistence status, and cluster state:

```bash
ember-cli -H 10.0.1.42 -p 6379 --password-file /etc/ember/pass doctor
```

`doctor` flags warnings for OOM rejections, failed `BGSAVE` or `BGREWRITEAOF` runs, client counts at or above 90% of `maxclients`, and non-`ok` cluster states.

## 5. TLS

Configure TLS on a dedicated port in `ember.toml`:

```toml
tls-port = 6381
tls-cert-file = "/etc/ember/server.crt"
tls-key-file = "/etc/ember/server.key"
```

The plain RESP port and the TLS port run independently. You can run both during a migration, then disable the plain port with `port = 0` once clients use TLS. `port = 0` requires `tls-port` and works in standalone mode only (cluster mode requires a plaintext port). Because `--healthcheck` connects to the plain port, probe a TLS-only server via `/health` on `metrics-port` instead.

When `tls-port` is configured, the gRPC port (`6380` by default in `grpc` builds) uses the same certificate, key, and client-verification settings and refuses plaintext connections. `tls-port` and `grpc-port` must use different port numbers.

### Client certificate verification (mTLS)

To require client certificates:

```toml
tls-ca-cert-file = "/etc/ember/ca.crt"
tls-auth-clients = "yes"
```

`tls-auth-clients` defaults to `"auto"`, which already enables mTLS whenever `tls-ca-cert-file` is set (set `"no"` to opt out). Connections without a valid client certificate are rejected during the TLS handshake before any commands run.

Rotate certificates before they expire. Ember loads certificates at startup and does not reload them live, so plan a rolling restart after rotation.

## 6. Security

### Authentication

Set a strong password with `requirepass`, or pass `--requirepass-file` / `EMBER_REQUIREPASS_FILE` to avoid exposing it in process arguments:

```toml
requirepass = "a-long-random-string"
```

### ACL

For multi-tenant or multi-service setups, use ACLs to restrict each user's commands, key patterns, and pub/sub channel patterns. Store users in an ACL file (one `user <name> <rules...>` line per user, matching Redis syntax) and load it at startup with `aclfile` (or `--aclfile`):

```toml
aclfile = "/etc/ember/users.acl"
```

With `aclfile` configured, you can manage persistence and auditing live:

- `ACL SAVE` atomically writes the active user list back to `aclfile` (temp file with `0600` permissions for new files or preserved existing permissions, fsync, atomic rename, and parent-directory fsync). Without `aclfile`, runtime `ACL SETUSER` changes stay in memory only.
- `ACL LOAD` reads, validates, and atomically reloads all users from `aclfile` without a restart, invalidating open sessions whose credentials changed.
- `ACL LOG [count | RESET]` inspects or clears the bounded 128-entry ring buffer of coalesced authentication, command, key, and channel denials.

As in Redis 7, a newly created user has no pub/sub channel access until granted `&pattern` rules or `allchannels`, so arbitrary users cannot subscribe to keyspace notification channels.

The same ACL users and rules apply to gRPC. gRPC clients send the password in the `authorization` metadata header and the username in the `username` header (defaulting to `default` when omitted).

### Terminating client connections

Use `CLIENT LIST` to inspect active connections and `CLIENT KILL` to disconnect misbehaving or revoked clients without restarting:

```text
CLIENT KILL 10.0.1.50:48210
CLIENT KILL ID 42
CLIENT KILL TYPE normal SKIPME yes
```

### Encryption at rest and offline key rotation

Builds compiled with `--features encryption` encrypt `.snap` and `.aof` files with AES-256-GCM when `encryption-key-file` (or `--encryption-key-file`) is set. Keep the 32-byte key file at `0600` permissions and back it up separately from `data-dir`.

Live in-place key rotation is not supported. To rotate keys offline, stop `ember-server`, run `--rotate-key` to re-encrypt every shard snapshot and AOF under the new key, then start the server with the new key file:

```bash
ember-server --rotate-key \
  --data-dir /var/lib/ember \
  --encryption-key-file /etc/ember/old.key \
  --new-encryption-key-file /etc/ember/new.key

ember-server --data-dir /var/lib/ember --appendonly \
  --encryption-key-file /etc/ember/new.key
```

`--rotate-key` acquires `data-dir/.lock` so it cannot race a running server, stages and read-back verifies every file into `*.rotate.tmp` under the new key (preserving snapshot IDs and upgrading legacy v6 encrypted AOFs to v7), and only then atomically renames the files into place. Any failure during staging removes all temporary files and leaves live data untouched.

### Protected mode

When the `default` user has no password and Ember binds to a non-loopback address, protected mode (`protected-mode = "yes"` by default) rejects remote connections on RESP, gRPC, and metrics ports. Protected mode is a safety net; configure authentication for any network-reachable deployment.

### Bind address

Bind to the specific private interface clients use instead of `0.0.0.0`:

```toml
bind = "10.0.1.42"
```

If clients only connect locally, keep `bind = "127.0.0.1"`. Layer firewall rules or security groups on top.

### Cluster transport auth

In cluster mode, gossip and replication handshakes are authenticated with HMAC-SHA256. Set the same secret on every node (or pass `--cluster-auth-pass-file`):

```toml
[cluster]
auth-pass = "shared-cluster-secret"
```

Nodes bound to non-loopback addresses refuse to start in cluster mode without `auth-pass`. Replication handshakes authenticate both sides, though the replication stream itself is unencrypted, so keep cluster traffic on a private network. Signed gossip messages carry a timestamp and nodes drop messages more than 30 seconds off their own clock, so keep clocks synchronized with NTP.

### Key and value size limits

Ember caps key length at `512kb` and value length at `512mb` by default (`max-key-len` and `max-value-len` in `ember.toml`). These settings load at startup and cannot be changed with `CONFIG SET`.

## 7. Clustering

### Initial setup

Start all nodes with clustering enabled and a `data-dir` for `nodes.conf`:

```toml
data-dir = "/var/lib/ember"

[cluster]
enabled = true
auth-pass = "shared-cluster-secret"
```

Join the nodes and divide all 16,384 slots with `ember-cli`:

```bash
ember-cli cluster create 10.0.1.11:6379 10.0.1.12:6379 10.0.1.13:6379
```

For a single-node test cluster, set `bootstrap = true` (or `--cluster-bootstrap`) so the first node immediately claims all 16,384 slots. If you later add nodes to a bootstrapped node with `CLUSTER MEET`, move slots to them with `ember-cli cluster rebalance` or `ember-cli cluster reshard` (do not run `CLUSTER ADDSLOTS` on slots the bootstrap node already owns).

### Production topology

For fault tolerance, run at least 3 primaries splitting the 16,384 hash slots, attach at least 1 replica per primary, and place primaries and their replicas on separate hosts or availability zones. A 3-primary / 3-replica cluster (6 nodes) tolerates losing any single node without downtime. Verify replica attachment on any primary with `CLUSTER REPLICAS <primary-node-id>`.

### Failover

Run `CLUSTER FAILOVER` on a replica to promote it manually. Automatic failover triggers when a primary becomes unreachable: its replicas run an epoch-based election ranked by replication offset, and the winner needs votes from a majority of all primaries (including the failed one). Automatic failover requires at least 3 primaries; a primary isolated in a minority partition stops accepting writes with `CLUSTERDOWN`.

### Resharding

Use `ember-cli` to move slots between nodes live without downtime (put connection flags like `-a` before the `cluster` subcommand):

```bash
# move 1000 slots from one primary to another
ember-cli -a <password> cluster reshard 10.0.1.11:6379 \
  --slots 1000 --from <source-node-id> --to <target-node-id>

# or rebalance slots evenly across all primaries
ember-cli -a <password> cluster rebalance 10.0.1.11:6379
```

While a slot migrates, the source serves keys it still owns and returns `ASK` redirects for keys already moved or absent, while commands spanning both sides receive `TRYAGAIN`. Once the move finishes, clients receive `MOVED` and update their slot map.

## 8. Backup and restore

### Taking a backup

```text
BGSAVE
```

`BGSAVE` triggers a non-blocking per-shard snapshot (`shard-{id}.snap`) in `data-dir` and updates `LASTSAVE` (along with `rdb_last_save_time` and `rdb_last_bgsave_status` in `INFO persistence`) once every shard finishes. With AOF enabled, the snapshots plus the AOF files together hold the full durable state.

### Automated backups

Either enable `save-interval-secs` in `ember.toml` or schedule a cron job that:

1. Runs `ember-cli BGSAVE` and waits until `INFO persistence` reports `rdb_bgsave_in_progress:0` and `rdb_last_bgsave_status:ok` (or `LASTSAVE` advances).
2. Copies the contents of `data-dir` to remote storage (S3, GCS, etc.), copying `.snap` files before `.aof` files so the AOF tail is at least as recent as the snapshot.

If encryption at rest is enabled, back up your encryption key separately from the data directory.

### Restore

1. Stop the running `ember-server` process.
2. Copy the backed-up `.snap` and `.aof` files into `data-dir`.
3. Start `ember-server` with the same `shards` count and `data-dir` (and the same `--encryption-key-file` if encrypted).

On startup, each shard loads its snapshot (dropping keys whose TTL expired while stopped) and replays any newer AOF records automatically.
