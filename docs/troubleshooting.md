# troubleshooting

common problems and how to diagnose or fix them.

## connection issues

**"DENIED: protected mode is enabled"**

ember enables protected mode when the `default` user has no password and the server binds to a non-loopback address such as `0.0.0.0`. in that state, RESP, gRPC, and metrics listeners only accept loopback connections so an unauthenticated instance is not exposed on a public interface by accident.

fix: give the `default` user a password via `requirepass` (or in your `--aclfile`), or bind to `127.0.0.1`. on a private container network where clients connect over the container bridge, set `protected-mode = "no"` (or `EMBER_PROTECTED_MODE=no`). the docker compose quickstart and Helm chart set this by default.

**connection refused**

first, confirm the server is running and listening on the expected address and port (connection flags go before the command):

```bash
ember-cli --host 127.0.0.1 --port 6379 PING
```

if the process is running, check:

- `bind`: if set to `127.0.0.1`, remote hosts cannot connect
- `port`: defaults to `6379` (`port = 0` disables the plaintext listener)
- `maxclients`: if reached, new connections are rejected; compare `connected_clients` against `max_clients` in `INFO clients`, check `rejected_connections` in `INFO stats`, and check `ember_connections_rejected` on `/metrics`

**TLS handshake failure**

verify that the configured paths exist and are readable by the `ember-server` process:

- `tls-cert-file`: server certificate (PEM)
- `tls-key-file`: private key (PEM)
- `tls-ca-cert-file`: CA bundle for client verification (enables mTLS automatically when `tls-auth-clients = "auto"`)

a mismatch between the server certificate's CN/SAN and the hostname the client connects to also fails verification. test the handshake directly with:

```bash
openssl s_client -connect host:port -CAfile ca.pem
```

also make sure you are connecting to `tls-port` (for RESP over TLS) or `grpc-port` (for gRPC over TLS), not the plaintext RESP `port`.

**"too many connections"**

`INFO clients` reports `connected_clients` and `max_clients`, and `INFO stats` tracks `rejected_connections`. if you are hitting `maxclients` (default `10000`):

- increase `maxclients` in `ember.toml` or via `--maxclients`
- check applications for connection leaks where clients open connections without closing or pooling them
- use a bounded client-side connection pool and configure `idle-timeout-secs` so abandoned connections are closed
- inspect active sessions with `CLIENT LIST` and drop stuck or leaked clients with `CLIENT KILL ID <id>` or `CLIENT KILL ADDR <ip:port>`

## memory issues

**"ERR OOM command not allowed when used memory > 'maxmemory'"**

ember is rejecting writes because tracked memory reached the effective memory limit (90% of `maxmemory`).

options:

- raise `maxmemory` if the host has headroom
- switch `maxmemory-policy` to `allkeys-lru` so ember evicts least-recently-used keys automatically (ember supports `noeviction` and `allkeys-lru`)

both settings can be changed live:

```text
CONFIG SET maxmemory 4gb
CONFIG SET maxmemory-policy allkeys-lru
```

**memory keeps growing**

the most common cause in cache workloads is keys written without a TTL.

audit key patterns with `SCAN` (avoid `KEYS` in production because it scans the full keyspace):

```text
SCAN 0 MATCH * COUNT 100
```

check TTLs on sample keys:

```text
TTL some-key
```

if many keys return `-1` (no expiry), set TTLs in your application or switch `maxmemory-policy` to `allkeys-lru` so ember can reclaim space.

**high resident memory (RSS vs tracked memory)**

check `used_memory`, `used_memory_peak`, `used_memory_rss`, and `mem_fragmentation_ratio` in `INFO memory`. a `mem_fragmentation_ratio` well above `1.5` (or a wide gap between `used_memory_rss` and `used_memory`) usually points to allocator fragmentation from workloads that allocate and delete values of varying sizes, or transparent huge pages on builds without jemalloc.

- a rolling restart compacts heap memory immediately
- default builds use jemalloc with THP disabled (`thp:never`); if you built without the `jemalloc` feature, check that host THP is set to `madvise` or `never`

## persistence issues

**"ERR the aof can't be written"**

a shard failed to write or fsync its AOF, usually because the disk holding `data-dir` is full. the shard rejects writes until a retry succeeds (it retries once per second); reads continue to work.

1. free disk space on the volume (logs, old backups, etc.)
2. or move `data-dir` to a larger volume and restart

note that `BGSAVE` and `BGREWRITEAOF` run asynchronously in the background without blocking shards on disk or encryption I/O, and write temporary `.snap.tmp` files alongside existing data before renaming them into place. leave sufficient disk headroom, and check `rdb_bgsave_in_progress`, `rdb_last_bgsave_status`, `aof_rewrite_in_progress`, and `aof_last_bgrewrite_status` in `INFO persistence` if a save fails or returns `ERR Background save already in progress`.

**slow startup**

startup time scales with the size of the largest shard's snapshot and AOF tail.

- run `BGREWRITEAOF` periodically to compact long AOF histories
- keep snapshots recent (via `BGSAVE` or `save-interval-secs`) so startup loads the snapshot and replays only the remaining AOF tail

**server exits at startup with "failed to load snapshot" or "failed to read aof"**

a shard could not read one of its files, so the server exited without modifying anything on disk. the error message names the file and reason:

- `file is encrypted but no encryption key was provided` or `decryption failed`: start with the `encryption-key-file` that wrote those files. if you need to switch to a new key, stop the server and rotate offline with `ember-server --rotate-key --data-dir <dir> --encryption-key-file <old> --new-encryption-key-file <new>` (`--rotate-key` requires all files in `data-dir` to be encrypted and acquires `data-dir/.lock` so it cannot run while the server is up)
- `file is not encrypted but an encryption key was provided`: the files on disk are plaintext, and a server configured with an encryption key refuses plaintext files. start without `encryption-key-file`, or move the files out of `data-dir`. to encrypt existing data, start an empty server with `--encryption-key-file` and `--appendonly` as a replica of the unencrypted instance so it writes all replicated data encrypted
- `unsupported format version`: another version of ember wrote the files in an incompatible layout. start that version again, or move the files out of `data-dir` to start clean
- `crc32 mismatch`, `frame length failed its check`, `invalid magic bytes`, or `unknown record tag`: the file is corrupted. restore from a backup, or remove the file to start without it (which loses that shard's data)

**data loss after crash**

check your `appendfsync` setting:

| setting | behavior | risk |
|---|---|---|
| `always` | fsync after every write | zero data loss, lower throughput |
| `everysec` | fsync once per second | a machine crash can lose up to ~1 second |
| `no` | OS decides when to fsync | a machine crash can lose more than a second |

a crash of the `ember-server` process alone loses no acknowledged write under any policy because each write reaches the OS before its reply is sent. use `appendfsync = "always"` if you cannot tolerate losing writes on a host crash or power loss.

## performance issues

**high p99 latency**

high tail latency usually points to an expensive O(N) command stalling a shard. check the slow log:

```text
SLOWLOG GET 10
```

common culprits:

- `KEYS *` scanning the entire keyspace (use `SCAN` instead)
- `SMEMBERS` on large sets (use `SSCAN`)
- `LRANGE` with wide bounds on long lists
- `SORT` without `LIMIT` on large collections

**throughput below expected**

check these three factors first:

- pipeline depth: sending one command per round trip is network-bound; enable pipelining in your client (`-P` in `ember-cli benchmark`)
- shard count: defaults to logical CPU cores; setting `--shards` lower caps throughput proportionally
- client concurrency: a single non-pipelined connection will not saturate a multi-shard server

**CPU not fully utilized**

ember uses one worker thread per shard. if CPU usage stays low under load:

- verify `shards` matches the cores allocated to the process (especially inside containers with CPU limits)
- verify clients are actually generating concurrent or pipelined traffic by checking `instantaneous_ops_per_sec` and `total_commands_processed` in `INFO stats`, or `rate(ember_commands_total[1m])` on `/metrics`

## cluster issues

**MOVED errors in client**

`MOVED` tells the client which node owns a key's hash slot. this is normal cluster routing, not a server bug. use a cluster-aware Redis client that caches the slot map and follows `MOVED` and `ASK` redirects automatically.

**cluster formation fails**

when bringing up a cluster:

- every node must be reachable on both its data port (default `6379`) and its gossip port (`port + cluster.port-offset`, `16379` by default)
- if `cluster.auth-pass` is set (required off loopback), it must match on every node or gossip packets are dropped silently
- keep system clocks within 30 seconds of each other via NTP (signed gossip messages older or newer than 30 seconds are dropped)
- inspect `CLUSTER INFO`, `CLUSTER NODES`, and `CLUSTER REPLICAS <primary-id>` on each node to check its topology view and replica attachment

**split-brain**

if a network partition separates nodes, a replica can only win promotion with votes from a majority of all primaries (including the failed primary), so a minority partition cannot elect a new primary. a primary isolated from a majority rejects writes with `CLUSTERDOWN this primary can't reach a majority of the primaries` and serves reads only. writes accepted before failure detection fired can still be lost when the majority promotes a replica.

to recover:

1. restore network connectivity between partitions
2. check `CLUSTER NODES` on each node until every node agrees on slot owners
3. confirm `CLUSTER INFO` reports `cluster_state:ok`

if a primary is permanently lost and no replica can win an election, reassign its slots manually on the replacement node with `CLUSTER SETSLOT <slot> NODE <replacement-node-id>` (claiming them at a new config epoch), then run `CLUSTER FORGET <lost-node-id>` on every node. do this only when the lost node will not return.

**slot migration stuck**

a migration can stall if the source or destination node becomes unreachable mid-transfer. inspect cluster state with `CLUSTER NODES` and `ember-cli cluster check <host:port>`.

to clear an importing or migrating state for a stuck slot, run on both the source and destination nodes:

```text
CLUSTER SETSLOT <slot> STABLE
```

this returns the slot to stable ownership so you can retry resharding once both nodes are healthy.

## debugging tools

**ember-cli doctor**

run a quick server health snapshot from the CLI:

```bash
ember-cli -H 127.0.0.1 -p 6379 doctor
```

`doctor` measures `PING` latency, summarizes `INFO`, `DBSIZE`, `SLOWLOG LEN`, and `CLUSTER INFO`, and prints `[WARN]` lines for OOM rejections, failed `BGSAVE`/`BGREWRITEAOF` runs, near-limit client counts, and unhealthy cluster state.

**INFO**

run `INFO` with no arguments for all seven sections, or pass a single section name:

- `INFO server`: version, PID, uptime, shard count, port, `hz`, config file path
- `INFO clients`: `connected_clients`, `max_clients`
- `INFO memory`: `used_memory`, `used_memory_peak`, `used_memory_rss`, `mem_fragmentation_ratio`, `max_memory`, `max_memory_effective`
- `INFO persistence`: `persistence_enabled`, `aof_enabled`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`, `rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`
- `INFO stats`: total connections/commands, `instantaneous_ops_per_sec`, `rejected_connections`, expired/evicted keys, `oom_rejections`, `keyspace_hits`, `keyspace_misses`
- `INFO keyspace`: `db0` key count, expires, and `used_bytes`
- `INFO replication`: role, connected replicas, `sync_full`, or primary link info

```text
INFO
INFO memory
INFO persistence
```

**ACL LOG, ACL LOAD, and ACL SAVE**

when clients hit `WRONGPASS` or `NOPERM` errors, inspect the bounded 128-entry ACL denial log (auth, command, key, and channel denials):

```text
ACL LOG 10
ACL LOG RESET
```

when `--aclfile` is configured, reload updated rules from disk with `ACL LOAD` or flush in-memory `ACL SETUSER` edits back to disk with `ACL SAVE`.

**CLIENT LIST and CLIENT KILL**

inspect active connections and disconnect misbehaving clients without restarting:

```text
CLIENT LIST
CLIENT KILL ID 42
CLIENT KILL ADDR 10.0.1.50:48210
CLIENT KILL TYPE pubsub SKIPME yes
```

**SLOWLOG**

records commands slower than `slowlog-log-slower-than` (default 10 ms):

```text
# last 25 slow commands
SLOWLOG GET 25

# total entries in the slow log
SLOWLOG LEN

# clear the slow log
SLOWLOG RESET

# change threshold to 5 ms (in microseconds)
CONFIG SET slowlog-log-slower-than 5000
```

**MONITOR**

streams every command processed by the server in real time:

```text
MONITOR
```

use this sparingly in production because broadcasting every command adds overhead proportional to throughput.

**CONFIG GET**

inspect live configuration values without restarting:

```text
CONFIG GET maxmemory
CONFIG GET appendfsync
CONFIG GET "*"
```

**Prometheus metrics**

when enabled with `--metrics-port` / `metrics-port` (disabled by default; `0`), ember serves `/metrics` (per-command counters and latency histograms, memory and key gauges, connection and auth counters, replication lag) and `/health`.

**CLUSTER INFO / CLUSTER NODES / CLUSTER REPLICAS**

for cluster deployments, start here:

```text
CLUSTER INFO
CLUSTER NODES
CLUSTER REPLICAS <primary-node-id>
```

a healthy cluster reports `cluster_state:ok` and `cluster_slots_assigned:16384`.
