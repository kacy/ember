# Migrating from Redis to Ember

Ember speaks RESP3 on port `6379` by default, so most existing Redis clients connect without code changes. This guide covers command gaps to audit, config mapping from `redis.conf` to CLI flags and `EMBER_*` environment variables, behavioral differences, and a cutover checklist.

## Table of contents

1. [Command compatibility](#command-compatibility)
2. [Configuration mapping](#configuration-mapping)
3. [Behavioral differences](#behavioral-differences)
4. [Migration steps](#migration-steps)

## Command compatibility

Ember registers 183 top-level commands in `COMMAND_TABLE` (164 Redis commands, 8 built-in vector `V*` commands, and 11 protobuf `PROTO.*` commands enabled with `--protobuf`; 223 distinct commands and subcommands). See [compatibility.md](compatibility.md) for the complete command support matrix.

Before migrating, audit your application against the main gaps and differences:

- **Unsupported commands:** Lua scripting (`EVAL`, `EVALSHA`, `SCRIPT *`, `FCALL`, `FUNCTION *`), Streams (`XADD`, `XREAD`, and related commands), multiple databases (`MOVE`, `SWAPDB`, and non-zero `SELECT`; `SELECT 0` is accepted), `BITFIELD`/`BITFIELD_RO`, Geo commands (`GEOADD`, `GEOSEARCH`, and related commands, not implemented yet), and `SHUTDOWN` (send `SIGTERM` instead).
- **Same-shard requirement:** `RENAME`, `RENAMENX`, and `COPY` require both keys to hash to the same shard. Use `{tag}` hash tags to co-locate keys you plan to rename or copy.
- **Transactions:** `MULTI`/`EXEC` is atomic within one shard. Cross-shard transactions run in order without global rollback, matching Redis Cluster.
- **HyperLogLog type:** `PFADD`, `PFCOUNT`, and `PFMERGE` work on single-shard and multi-shard keys, though `TYPE` returns `hyperloglog` instead of `string`. String commands like `GET` return `WRONGTYPE` on HyperLogLog keys.
- **Supported legacy and parity commands:** `HMSET`, `RENAMENX`, `LPUSHX`, `RPUSHX`, `ZMSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `BZPOPMIN`, `BZPOPMAX`, `PFADD`, `PFCOUNT`, `PFMERGE`, `CLIENT KILL`, `CLUSTER REPLICAS`, `ACL SAVE`/`LOAD`/`LOG`, `SETNX`, `SETEX`, `PSETEX`, `SUBSTR`, `GETSET`, `FLUSHALL`, `HINCRBYFLOAT`, `SAVE`, `DUMP`, `REPLICAOF`/`SLAVEOF`, and `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE` all work as-is.

## Configuration mapping

Ember is configured via environment variables (`EMBER_` prefix) and CLI flags, resolving from lowest to highest priority: built-in defaults, environment variables, and CLI flags.

```bash
# start with CLI flags
ember-server --host 127.0.0.1 --port 6379 --maxmemory 256M --eviction allkeys-lru

# configure with environment variables (used by Docker Compose and Helm)
EMBER_PORT=6381 EMBER_MAX_MEMORY=256M EMBER_EVICTION_POLICY=allkeys-lru ember-server
```

### Server and connections

| `redis.conf` | CLI flag | Env var | Notes |
|--------------|----------|---------|-------|
| `bind 127.0.0.1` | `--host 127.0.0.1` | `EMBER_HOST` | Default is `127.0.0.1` |
| `port 6379` | `--port 6379` | `EMBER_PORT` | `0` disables plaintext when `--tls-port` is set |
| `requirepass secret` | `--requirepass secret` | `EMBER_REQUIREPASS` | Prefer `--requirepass-file` / `EMBER_REQUIREPASS_FILE` in production |
| `aclfile /path/users.acl` | `--aclfile /path/users.acl` | `EMBER_ACLFILE` | Same `user <name> <rules...>` line format |
| `protected-mode yes` | `--protected-mode yes` | `EMBER_PROTECTED_MODE` | Default is `yes` |
| `maxclients 10000` | `--max-clients 10000` | `EMBER_MAX_CLIENTS` | Same default |
| `tcp-backlog 511` | - | - | Managed by OS (`net.core.somaxconn`) |
| `databases 16` | - | - | Ember has a single database (`db0`) |

### Memory

| `redis.conf` | CLI flag | Env var | Notes |
|--------------|----------|---------|-------|
| `maxmemory 256mb` | `--maxmemory 256M` | `EMBER_MAX_MEMORY` | Accepts `K`/`KB`, `M`/`MB`, `G`/`GB` suffixes or raw bytes |
| `maxmemory-policy noeviction` | `--eviction noeviction` | `EMBER_EVICTION_POLICY` | Supports `noeviction` and `allkeys-lru` |
| `active-defrag-enabled yes` | - | - | Not applicable |

Eviction begins at 90% of `--maxmemory` (`max_memory_effective`), using random sampling across the shard.

### Persistence

| `redis.conf` | CLI flag | Env var | Notes |
|--------------|----------|---------|-------|
| `appendonly yes` | `--appendonly` | `EMBER_APPENDONLY=true` | Requires `--data-dir` |
| `appendfsync everysec` | `--appendfsync everysec` | `EMBER_APPENDFSYNC` | `always`, `everysec`, or `no` |
| `dir /var/lib/redis` | `--data-dir /var/lib/ember` | `EMBER_DATA_DIR` | Stores per-shard `.aof` and `.snap` files |
| `save 900 1` | `--save-interval 900` | `EMBER_SAVE_INTERVAL` | Periodic automatic snapshot every N seconds (`0` disables) |
| `appendfilename` / `dbfilename` | - | - | Managed per shard (`shard-{id}.aof`, `shard-{id}.snap`) |
| `rdbcompression yes` | - | - | Not applicable |

Ember writes one AOF and one snapshot file per shard inside `--data-dir`, and replays shards on startup. `BGSAVE` and `BGREWRITEAOF` write atomic point-in-time snapshots without calling `fork()`; monitor progress with `INFO persistence`.

### Monitoring

| `redis.conf` | CLI flag | Env var | Notes |
|--------------|----------|---------|-------|
| `slowlog-log-slower-than 10000` | `--slowlog-log-slower-than 10000` | `EMBER_SLOWLOG_LOG_SLOWER_THAN` | Microseconds (`-1` disables) |
| `slowlog-max-len 128` | `--slowlog-max-len 128` | `EMBER_SLOWLOG_MAX_LEN` | |
| `latency-tracking yes` | `--metrics-port 9100` | `EMBER_METRICS_PORT` | Built-in Prometheus `/metrics` histograms and `/health` JSON |

### TLS

| `redis.conf` | CLI flag | Env var | Notes |
|--------------|----------|---------|-------|
| `tls-port 6381` | `--tls-port 6381` | `EMBER_TLS_PORT` | Must differ from `--port` and `--grpc-port` |
| `tls-cert-file /path/cert.pem` | `--tls-cert-file /path/cert.pem` | `EMBER_TLS_CERT_FILE` | PEM server certificate |
| `tls-key-file /path/key.pem` | `--tls-key-file /path/key.pem` | `EMBER_TLS_KEY_FILE` | PEM private key |
| `tls-ca-cert-file /path/ca.pem` | `--tls-ca-cert-file /path/ca.pem` | `EMBER_TLS_CA_CERT_FILE` | Enables mTLS when `--tls-auth-clients` is `auto` or `yes` |
| `tls-auth-clients yes` | `--tls-auth-clients yes` | `EMBER_TLS_AUTH_CLIENTS` | `auto` (default), `yes`, or `no` |

### Cluster

| `redis.conf` | CLI flag | Env var | Notes |
|--------------|----------|---------|-------|
| `cluster-enabled yes` | `--cluster-enabled` | `EMBER_CLUSTER_ENABLED=true` | Requires `--data-dir` |
| `cluster-config-file nodes.conf` | - | - | Stored as `nodes.conf` inside `--data-dir` |
| `cluster-node-timeout 15000` | `--cluster-node-timeout 5000` | `EMBER_CLUSTER_NODE_TIMEOUT` | Default is `5000` ms |
| `cluster-announce-ip` | `--cluster-announce-ip` | `EMBER_CLUSTER_ANNOUNCE_IP` | IP advertised to peers |

A minimal cluster node command:

```bash
ember-server \
  --host 10.0.1.11 \
  --port 6379 \
  --data-dir /var/lib/ember \
  --cluster-enabled \
  --cluster-auth-pass-file /etc/ember/cluster.secret
```

## Behavioral differences

These differences follow from Ember's sharded architecture and operational defaults.

### Concurrency model

Redis processes commands on a single main thread. Ember runs M:N green tasks over `N` independent shards (default: CPU core count), with per-shard guarded locks and no global keyspace lock on the hot path. Throughput scales across shards when keys distribute evenly; workloads hammering a single hot key stay bounded by one shard.

### Per-shard persistence files

Redis writes a single `appendonly.aof` and `dump.rdb`. Ember writes `shard-{id}.aof` and `shard-{id}.snap` per shard inside `--data-dir`. Back up the entire `--data-dir` instead of a single file, and keep `--shards` unchanged across restarts (a shard-count manifest prevents accidental mismatches).

### `RENAME`, `RENAMENX`, and `COPY` same-shard constraint

`RENAME`, `RENAMENX`, and `COPY` return an error if the source and destination keys hash to different shards. Use `{tag}` hash tags (such as `{user:1}:old` and `{user:1}:new`) to place both keys on the same shard.

### HyperLogLog key type

Redis stores HyperLogLogs inside string values, so `TYPE` returns `string`. Ember stores HyperLogLog as a dedicated data type (`TYPE` returns `hyperloglog`, `OBJECT ENCODING` returns `sparse` or `dense`). Applications that read raw HyperLogLog bytes with `GET` or `SET` will receive `WRONGTYPE`; use `PFADD`, `PFCOUNT`, and `PFMERGE` instead.

### Cluster configuration and failover

Like Redis Cluster, Ember uses 16,384 CRC16 hash slots, SWIM gossip for membership and failure detection, and config epochs for slot ownership. Failover elections rank replicas by replication offset and require votes from a majority of all primaries (including the failed primary); isolated primaries reject writes with `CLUSTERDOWN`.

### Memory limits

Eviction (or OOM rejections under `noeviction`) starts at 90% of `--maxmemory` (`max_memory_effective`) to leave headroom for write bursts and accounting variance.

### Protected mode

When the `default` user has no password and you bind `--host` to a non-loopback address, protected mode refuses remote connections on RESP, gRPC, and metrics listeners. Set `--requirepass-file` (or a password in `--aclfile`), bind to `127.0.0.1`, or pass `--protected-mode no` (`EMBER_PROTECTED_MODE=no`) on a private container network.

### Single database

Only one database (`db0`) exists: `SELECT 0` succeeds as a no-op for client pool compatibility, while non-zero `SELECT`, `MOVE`, and `SWAPDB` return errors. If you used Redis numbered databases for isolation, switch to key prefixes or separate instances.

### Built-in Prometheus metrics

Setting `--metrics-port` serves `/metrics` and `/health` directly from `ember-server`, so you do not need an external `redis_exporter` sidecar.

## Migration steps

### 1. Audit command usage

Check your codebase against [compatibility.md](compatibility.md). Common replacements when coming from Redis:

| Redis usage | Ember equivalent |
|-------------|------------------|
| `SHUTDOWN` | Send `SIGTERM` to `ember-server` |
| `SELECT <db>` | Key prefixes or separate instances |
| `INFO all` | `INFO` (with no arguments) |
| Lua scripts (`EVAL` / `EVALSHA`) | Application logic or `WATCH`/`MULTI`/`EXEC` |

Commands including `HMSET`, `SETNX`, `SETEX`, `PSETEX`, `FLUSHALL`, `SUBSTR`, `HINCRBYFLOAT`, `LPUSHX`, `RPUSHX`, `ZMSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `BZPOPMIN`, `BZPOPMAX`, `PFADD`, `PFCOUNT`, `PFMERGE`, `CLIENT KILL`, `CLUSTER REPLICAS`, `ACL SAVE`/`LOAD`/`LOG`, and `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE` already work in Ember and need no changes.

### 2. Translate your config

Map your `redis.conf` settings to an environment file (for systemd, Docker Compose, or Kubernetes) or CLI arguments using the tables above:

```bash
EMBER_HOST=127.0.0.1
EMBER_PORT=6379
EMBER_REQUIREPASS_FILE=/etc/ember/pass
EMBER_MAX_MEMORY=256M
EMBER_EVICTION_POLICY=allkeys-lru
EMBER_APPENDONLY=true
EMBER_APPENDFSYNC=everysec
EMBER_SAVE_INTERVAL=900
EMBER_DATA_DIR=/var/lib/ember
EMBER_METRICS_PORT=9100
```

### 3. Plan data migration

For cache workloads, the simplest path is to start Ember empty and let the application warm it up.

Ember does not import Redis RDB files directly.

To pre-populate persistent keys from Redis, write a short migration script with your language's Redis client: iterate keys with `SCAN`, inspect each key's `TYPE` and `PTTL`, read the value with the matching command (`GET`, `HGETALL`, `LRANGE`, `SMEMBERS`, `ZRANGE WITHSCORES`), and write it to Ember with its remaining TTL.

### 4. Start Ember

```bash
# single node
ember-server \
  --host 127.0.0.1 \
  --port 6379 \
  --requirepass-file /etc/ember/pass \
  --maxmemory 256M \
  --eviction allkeys-lru \
  --data-dir /var/lib/ember \
  --appendonly \
  --metrics-port 9100

# side-by-side testing while Redis still runs on 6379
ember-server --port 6381 --requirepass-file /etc/ember/pass
```

### 5. Verify with `ember-cli`

```bash
ember-cli --port 6381 --password-file /etc/ember/pass doctor
ember-cli --port 6381 --password-file /etc/ember/pass
```

`ember-cli doctor` prints a one-shot health summary covering ping latency, memory, persistence, stats, and cluster state. You can also run a smoke test in the REPL:

```text
> PING
PONG
> SET migration-test "hello"
OK
> GET migration-test
"hello"
> INFO server
```

### 6. Update client connection strings

Point your existing Redis client at Ember's host and port. In cluster mode, use a cluster-aware Redis client such as `ioredis` Cluster, `go-redis` `ClusterClient`, or `redis-py` `RedisCluster`. See [clients.md](clients.md) for RESP and gRPC client examples.

### 7. Enable monitoring

Start Ember with `--metrics-port 9100` (`EMBER_METRICS_PORT=9100`) and scrape `http://your-host:9100/metrics`. Watch these metrics during cutover:

- `ember_commands_total`: command rate by `cmd`
- `ember_commands_duration_seconds`: per-command latency histogram
- `ember_memory_used_bytes`: total tracked memory across shards
- `ember_connections_active` and `ember_connections_rejected`: connection usage and rejections
- `ember_keyspace_hits_total` and `ember_keyspace_misses_total`: cache hit rate

### 8. Cut over traffic

Where possible, shadow traffic first by writing to both Redis and Ember while reading from Redis and comparing hit rates, latencies, and error logs. Once behavior matches, shift reads to Ember and retire Redis.
