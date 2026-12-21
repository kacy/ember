# migrating from redis to ember

ember speaks RESP3 on port `6379` by default, so most existing Redis client libraries connect without code changes. this guide covers command differences to audit, config mapping from `redis.conf` to `ember.toml`, behavioral differences, and a step-by-step cutover plan.

## table of contents

1. [command compatibility](#command-compatibility)
2. [configuration mapping](#configuration-mapping)
3. [behavioral differences](#behavioral-differences)
4. [migration steps](#migration-steps)

## command compatibility

ember registers 180 top-level commands in `COMMAND_TABLE` (161 Redis commands plus optional vector `V*` and protobuf `PROTO.*` commands; 220 distinct commands and subcommands). see [compatibility.md](compatibility.md) for the complete, authoritative command support matrix.

before migrating, check your application for the main unsupported commands and behavioral caveats:

- **not implemented**: Lua scripting (`EVAL`, `EVALSHA`, `SCRIPT *`, `FCALL`, `FUNCTION *`), Streams (`XADD`, `XREAD`, etc.), multiple databases (`SELECT`, `MOVE`, `SWAPDB`), `BITFIELD`/`BITFIELD_RO`, Geo (`GEOADD`, `GEOSEARCH`, etc., not implemented yet), HyperLogLog (`PFADD`, `PFCOUNT`, `PFMERGE`), `SAVE` (use `BGSAVE`), `SHUTDOWN` (send `SIGTERM`).
- **same-shard requirement**: `RENAME`, `RENAMENX`, and `COPY` require both keys to hash to the same shard. use `{tag}` hash tags to co-locate keys you plan to rename or copy.
- **transactions**: `MULTI`/`EXEC` is atomic within a single shard; cross-shard transactions run in order without global rollback (matching Redis Cluster).
- **supported parity and legacy commands**: `HMSET`, `RENAMENX`, `LPUSHX`, `RPUSHX`, `ZMSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `BZPOPMIN`, `BZPOPMAX`, `CLIENT KILL`, `CLUSTER REPLICAS`, `ACL SAVE`/`LOAD`/`LOG`, `SETNX`, `SETEX`, `PSETEX`, `SUBSTR`, `GETSET`, `FLUSHALL`, `HINCRBYFLOAT`, and `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE` (including cross-shard) all work as-is.

## configuration mapping

ember uses TOML instead of `redis.conf`. configuration resolves in order from lowest to highest priority: built-in defaults, config file (`--config`), environment variables (`EMBER_` prefix), and CLI flags.

```bash
# start with a config file
ember-server --config /etc/ember/ember.toml

# override a setting via env var
EMBER_PORT=6381 ember-server --config /etc/ember/ember.toml
```

### server and connections

| redis.conf | ember.toml | notes |
|------------|------------|-------|
| `bind 127.0.0.1` | `bind = "127.0.0.1"` | default is `127.0.0.1` |
| `port 6379` | `port = 6379` | same default (`0` disables plaintext when `tls-port` is set) |
| `requirepass secret` | `requirepass = "secret"` | prefer `--requirepass-file` / `EMBER_REQUIREPASS_FILE` in production |
| `aclfile /path/users.acl` | `aclfile = "/path/users.acl"` | same `user <name> <rules...>` line format |
| `protected-mode yes` | `protected-mode = "yes"` | default is `"yes"` |
| `maxclients 10000` | `maxclients = 10000` | same default |
| `timeout 300` | `idle-timeout-secs = 300` | `0` disables idle timeout; write timeout still defaults to 300s |
| `tcp-backlog 511` | - | managed by OS/tokio |
| `databases 16` | - | ember has a single database |
| `hz 10` | `active-expiry-interval-ms = 100` | background expiry sweep interval |

### memory

| redis.conf | ember.toml | notes |
|------------|------------|-------|
| `maxmemory 256mb` | `maxmemory = "256mb"` | accepts `kb`, `mb`, `gb` suffixes (quoted string in TOML) |
| `maxmemory-policy noeviction` | `maxmemory-policy = "noeviction"` | supports `noeviction` and `allkeys-lru` |
| `active-defrag-enabled yes` | - | not implemented |

eviction begins at 90% of `maxmemory` (`max_memory_effective`), using random sampling across the shard.

### persistence

| redis.conf | ember.toml | notes |
|------------|------------|-------|
| `appendonly yes` | `appendonly = true` | requires `data-dir` |
| `appendfsync everysec` | `appendfsync = "everysec"` | `always`, `everysec`, or `no` |
| `dir /var/lib/redis` | `data-dir = "/var/lib/ember"` | stores per-shard `.aof` and `.snap` files |
| `save 900 1` | `save-interval-secs = 900` | periodic automatic snapshot every N seconds (`0` disables; CLI: `--save-interval`) |
| `appendfilename` / `dbfilename` | - | managed per shard (`shard-{id}.aof`, `shard-{id}.snap`) |
| `rdbcompression yes` | - | not applicable |

ember writes one AOF and one snapshot file per shard inside `data-dir`, and replays shards in parallel on startup. `BGSAVE` and `BGREWRITEAOF` run forkless point-in-time snapshots in the background without calling `fork()` or blocking shard traffic on disk or encryption I/O; monitor progress with `INFO persistence`.

### monitoring

| redis.conf | ember.toml | notes |
|------------|------------|-------|
| `slowlog-log-slower-than 10000` | `slowlog-log-slower-than = 10000` | microseconds (`-1` disables) |
| `slowlog-max-len 128` | `slowlog-max-len = 128` | |
| `latency-tracking yes` | `metrics-port = 9100` | built-in Prometheus `/metrics` histograms and `/health` JSON |
| `loglevel notice` | - | controlled via `RUST_LOG` env var (e.g. `RUST_LOG=info`) |

### tls

| redis.conf | ember.toml | notes |
|------------|------------|-------|
| `tls-port 6381` | `tls-port = 6381` | must differ from `port` and `grpc-port` (default `6380` in `grpc` builds) |
| `tls-cert-file /path/to/cert.pem` | `tls-cert-file = "/path/to/cert.pem"` | |
| `tls-key-file /path/to/key.pem` | `tls-key-file = "/path/to/key.pem"` | |
| `tls-ca-cert-file /path/to/ca.pem` | `tls-ca-cert-file = "/path/to/ca.pem"` | enables mTLS when `tls-auth-clients` is `"auto"` or `"yes"` |
| `tls-auth-clients yes` | `tls-auth-clients = "yes"` | `"auto"` (default), `"yes"`, or `"no"` |

### cluster

| redis.conf | ember.toml | notes |
|------------|------------|-------|
| `cluster-enabled yes` | `[cluster]` + `enabled = true` | requires `data-dir` |
| `cluster-config-file nodes.conf` | - | stored as `nodes.conf` inside `data-dir` |
| `cluster-node-timeout 15000` | `node-timeout-ms = 5000` | default is 5000 ms |
| `cluster-announce-ip` | - | ember uses `bind` |

a minimal cluster config:

```toml
bind = "10.0.1.11"
port = 6379
data-dir = "/var/lib/ember"

[cluster]
enabled = true
auth-pass = "shared-cluster-secret"
```

## behavioral differences

these differences are intentional design choices in ember's architecture.

### threading model

Redis processes commands on a single main thread. ember runs a shared-nothing shard per CPU core by default, with no cross-shard locks on the hot path. throughput scales with core count when keys are spread across shards; workloads hammering a single hot key stay bounded by one shard.

### per-shard persistence files

Redis writes a single `appendonly.aof` and `dump.rdb`. ember writes `shard-{id}.aof` and `shard-{id}.snap` per shard inside `data-dir` so startup recovers shards in parallel. back up the entire `data-dir` rather than a single file, and keep `shards` unchanged across restarts.

### RENAME, RENAMENX, and COPY same-shard constraint

`RENAME`, `RENAMENX`, and `COPY` return an error if the source and destination keys hash to different shards. use `{tag}` hash tags (such as `{user:1}:old` and `{user:1}:new`) to place both keys on the same shard.

### cluster configuration and failover

like Redis Cluster, ember uses 16,384 CRC16 hash slots, SWIM gossip for membership and failure detection, and config epochs for slot ownership. failover elections rank replicas by replication offset and require votes from a majority of all primaries (including the failed primary); isolated primaries reject writes with `CLUSTERDOWN`.

### memory limits and lazy freeing

ember starts evicting (or returning OOM under `noeviction`) at 90% of `maxmemory` (`max_memory_effective`) to leave headroom for bursts and accounting variance. large collections are handed off to a background drop thread even on `DEL`, keeping command latency predictable.

### protected mode

when the `default` user has no password and `bind` is a non-loopback address, protected mode refuses remote connections on RESP, gRPC, and metrics listeners. set `requirepass` (or a password in `aclfile`), bind to `127.0.0.1`, or set `protected-mode = "no"` when running on a private container network.

### single database

ember has one database (`db0`) and does not support `SELECT`, `MOVE`, or `SWAPDB`. if you used Redis numbered databases for isolation, switch to key prefixes or separate ember instances.

### built-in Prometheus metrics

ember serves `/metrics` and `/health` directly when `metrics-port` is set, without requiring an external `redis_exporter` sidecar.

## migration steps

### 1. audit command usage

check your codebase against [compatibility.md](compatibility.md). the most common changes needed when coming from Redis are:

- `SHUTDOWN` -> send `SIGTERM` to `ember-server`
- `SELECT <db>` -> key prefixes or separate instances
- `INFO all` -> `INFO` (with no arguments)
- Lua scripts (`EVAL`/`EVALSHA`) -> move logic to the application or use `WATCH`/`MULTI`/`EXEC`

commands like `HMSET`, `SETNX`, `SETEX`, `PSETEX`, `FLUSHALL`, `SUBSTR`, `HINCRBYFLOAT`, `LPUSHX`, `RPUSHX`, `ZMSCORE`, `ZRANGEBYLEX`, `ZLEXCOUNT`, `BZPOPMIN`, `BZPOPMAX`, `CLIENT KILL`, `CLUSTER REPLICAS`, `ACL SAVE`/`LOAD`/`LOG`, and `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE` already work in ember and do not need rewriting.

### 2. translate your config

map your `redis.conf` into `ember.toml` using the tables above, or start from `ember-server --config-template > ember.toml`:

```toml
bind = "127.0.0.1"
port = 6379
requirepass = "your-password"
maxmemory = "256mb"
maxmemory-policy = "allkeys-lru"

appendonly = true
appendfsync = "everysec"
save-interval-secs = 900
data-dir = "/var/lib/ember"
```

### 3. plan data migration

for cache workloads, the simplest path is to start ember empty and let the application warm it up.

ember does not import Redis RDB files directly. if you need to pre-populate persistent keys from Redis, write a short migration script using your language's Redis client that scans keys with `SCAN`, inspects each key's `TYPE` and `PTTL`, reads its value with the type-appropriate command (`GET`, `HGETALL`, `LRANGE`, `SMEMBERS`, `ZRANGE WITHSCORES`), and writes it to ember with the remaining TTL.

### 4. start ember

```bash
# single node with a config file
ember-server --config /etc/ember/ember.toml

# side-by-side testing while Redis still runs on 6379
# (avoid port 6380 if built with --features grpc, or pass --no-grpc)
ember-server --port 6381 --config /etc/ember/ember.toml
```

### 5. verify with ember-cli

```bash
ember-cli --port 6381 -a your-password doctor
ember-cli --port 6381 -a your-password
```

`ember-cli doctor` prints a one-shot health summary (ping latency, memory, persistence, stats, and cluster state). you can also run a quick smoke test in the REPL:

```text
> PING
PONG
> SET migration-test "hello"
OK
> GET migration-test
"hello"
> INFO server
```

### 6. update client connection strings

point your existing Redis client at ember's host and port. in cluster mode, use a cluster-aware Redis client (such as `ioredis`, `go-redis` ClusterClient, or `redis-py` RedisCluster). see [clients.md](clients.md) for RESP and gRPC client examples.

### 7. enable monitoring

set `metrics-port` in `ember.toml` and scrape `http://your-host:9100/metrics`:

```toml
metrics-port = 9100
```

watch these metrics during cutover:

- `ember_commands_total`: command rate by `cmd`
- `ember_commands_duration_seconds`: per-command latency histogram
- `ember_memory_used_bytes`: total tracked memory across shards
- `ember_connections_active` and `ember_connections_rejected`: connection usage and limits
- `ember_keyspace_hits_total` and `ember_keyspace_misses_total`: cache hit rate

### 8. cut over traffic

where possible, shadow traffic first by writing to both Redis and ember while reading from Redis and comparing hit rates, latencies, and error logs. once behavior matches, shift reads to ember and retire Redis.
