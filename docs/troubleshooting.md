# Troubleshooting

Common operational problems and how to diagnose or resolve them.

## Connection issues

### "DENIED: protected mode is enabled"

Ember enables protected mode when the `default` user has no password and the server binds to a non-loopback address such as `0.0.0.0`. In that state, RESP, gRPC, and metrics listeners only accept loopback connections so an unauthenticated instance is not exposed on a public interface by accident.

To fix this, give the `default` user a password via `requirepass` (or in your `--aclfile`), or bind to `127.0.0.1`. On a private container network where clients connect over the container bridge, set `protected-mode = "no"` (or `EMBER_PROTECTED_MODE=no`). The Docker Compose quickstart and Helm chart set this by default.

### Connection refused

First, confirm the server is running and listening on the expected address and port (connection flags go before the command):

```bash
ember-cli --host 127.0.0.1 --port 6379 PING
```

If the process is running, check these three settings:

- `bind`: if set to `127.0.0.1`, remote hosts cannot connect.
- `port`: defaults to `6379` (`port = 0` disables the plaintext listener).
- `maxclients`: if reached, new connections are rejected; compare `connected_clients` against `max_clients` in `INFO clients`, check `rejected_connections` in `INFO stats`, and check `ember_connections_rejected` on `/metrics`.

### TLS handshake failure

Verify that the configured paths exist and are readable by the `ember-server` process:

- `tls-cert-file`: server certificate (PEM)
- `tls-key-file`: private key (PEM)
- `tls-ca-cert-file`: CA bundle for client verification (enables mTLS automatically when `tls-auth-clients = "auto"`)

A mismatch between the server certificate's CN/SAN and the hostname the client connects to also fails verification. Test the handshake directly with:

```bash
openssl s_client -connect host:port -CAfile ca.pem
```

Verify that clients connect to `tls-port` for RESP over TLS or `grpc-port` for gRPC over TLS; plaintext RESP remains on `port`.

### "Too many connections"

`INFO clients` reports `connected_clients` and `max_clients`, and `INFO stats` tracks `rejected_connections`. If you hit `maxclients` (default `10000`):

- Increase `maxclients` in `ember.toml` or via `--maxclients`.
- Check applications for connection leaks where clients open connections without closing or pooling them.
- Use a bounded client-side connection pool and keep `idle-timeout-secs` configured so abandoned connections are closed.
- Inspect active sessions with `CLIENT LIST` and drop stuck or leaked clients with `CLIENT KILL ID <id>` or `CLIENT KILL ADDR <ip:port>`.

## Memory issues

### "ERR OOM command not allowed when used memory > 'maxmemory'"

Ember is rejecting writes because tracked memory reached the effective memory limit (90% of `maxmemory`). You can raise `maxmemory` if the host has headroom, or switch `maxmemory-policy` to `allkeys-lru` so Ember evicts least-recently-used keys automatically (Ember supports `noeviction` and `allkeys-lru`).

Both settings can be changed live:

```text
CONFIG SET maxmemory 4gb
CONFIG SET maxmemory-policy allkeys-lru
```

### Memory keeps growing

The most common cause in cache workloads is keys written without a TTL. Audit key patterns with `SCAN` (avoid `KEYS` in production because it scans the full keyspace):

```text
SCAN 0 MATCH * COUNT 100
```

Check TTLs on sample keys:

```text
TTL some-key
```

If many keys return `-1` (no expiry), set TTLs in your application or switch `maxmemory-policy` to `allkeys-lru` so Ember can reclaim space.

### High resident memory (RSS vs tracked memory)

Check `used_memory`, `used_memory_peak`, `used_memory_rss`, and `mem_fragmentation_ratio` in `INFO memory`. A `mem_fragmentation_ratio` well above `1.5` (or a wide gap between `used_memory_rss` and `used_memory`) usually points to allocator fragmentation from workloads that allocate and delete values of varying sizes, or transparent huge pages on builds without jemalloc.

A rolling restart compacts heap memory immediately. Default builds use jemalloc with THP disabled (`thp:never`); if you built without the `jemalloc` feature, verify that host THP is set to `madvise` or `never`.

## Persistence issues

### "ERR the aof can't be written"

A shard failed to write or fsync its AOF, usually because the disk holding `data-dir` is full. The shard rejects writes until a retry succeeds (it retries once per second); reads continue to work. Free disk space on the volume (logs, old backups, etc.), or move `data-dir` to a larger volume and restart.

`BGSAVE` and `BGREWRITEAOF` run asynchronously in the background without blocking shards on disk or encryption I/O, and write temporary `.snap.tmp` files alongside existing data before renaming them into place. Leave sufficient disk headroom, and check `rdb_bgsave_in_progress`, `rdb_last_bgsave_status`, `aof_rewrite_in_progress`, and `aof_last_bgrewrite_status` in `INFO persistence` if a save fails or returns `ERR Background save already in progress`.

### Slow startup

Startup time scales with the size of the largest shard's snapshot and AOF tail. Run `BGREWRITEAOF` periodically to compact long AOF histories, and keep snapshots recent (via `BGSAVE` or `save-interval-secs`) so startup loads the snapshot and replays only the remaining AOF tail.

### Server exits at startup with "failed to load snapshot" or "failed to read aof"

A shard could not read one of its files, so the server exited without modifying anything on disk. The error message names the file and reason:

- `file is encrypted but no encryption key was provided` or `decryption failed`: start with the `encryption-key-file` that wrote those files. To switch to a new key, stop the server and rotate offline with `ember-server --rotate-key --data-dir <dir> --encryption-key-file <old> --new-encryption-key-file <new>` (`--rotate-key` requires all files in `data-dir` to be encrypted and acquires `data-dir/.lock` so it cannot run while the server is up).
- `file is not encrypted but an encryption key was provided`: the files on disk are plaintext, and a server configured with an encryption key refuses plaintext files. Start without `encryption-key-file`, or move the files out of `data-dir`. To encrypt existing data, start an empty server with `--encryption-key-file` and `--appendonly` as a replica of the unencrypted instance so it writes all replicated data encrypted.
- `unsupported format version`: another version of Ember wrote the files in an incompatible layout. Start that version again, or move the files out of `data-dir` to start clean.
- `crc32 mismatch`, `frame length failed its check`, `invalid magic bytes`, or `unknown record tag`: the file is corrupted. Restore from a backup, or remove the file to start without it (which loses that shard's data).

### Data loss after crash

Check your `appendfsync` setting:

| Setting | Behavior | Risk |
|---|---|---|
| `always` | Fsync after every write | Zero data loss, lower throughput |
| `everysec` | Fsync once per second | A machine crash can lose up to ~1 second |
| `no` | OS decides when to fsync | A machine crash can lose more than a second |

A crash of the `ember-server` process alone loses no acknowledged write under any policy because each write reaches the OS before its reply is sent. Use `appendfsync = "always"` if you cannot tolerate losing writes on a host crash or power loss.

## Performance issues

### High p99 latency

High tail latency usually points to an expensive O(N) command stalling a shard. Check the slow log:

```text
SLOWLOG GET 10
```

Common culprits include `KEYS *` scanning the entire keyspace (use `SCAN` instead), `SMEMBERS` on large sets (use `SSCAN`), `LRANGE` with wide bounds on long lists, and `SORT` without `LIMIT` on large collections.

### Throughput below expected

Check three factors first:

- Pipeline depth: sending one command per round trip is network-bound; enable pipelining in your client (`-P` in `ember-cli benchmark`).
- Shard count: defaults to logical CPU cores; setting `--shards` lower caps throughput proportionally.
- Client concurrency: a single non-pipelined connection will not saturate a multi-shard server.

### CPU not fully utilized

Ember uses one worker thread per shard. If CPU usage stays low under load, verify that `shards` matches the cores allocated to the process (especially inside containers with CPU limits), and confirm clients are generating concurrent or pipelined traffic by checking `instantaneous_ops_per_sec` and `total_commands_processed` in `INFO stats`, or `rate(ember_commands_total[1m])` on `/metrics`.

## Cluster issues

### `MOVED` errors in client

`MOVED` tells the client which node owns a key's hash slot. This is normal cluster routing. Use a cluster-aware Redis client that caches the slot map and follows `MOVED` and `ASK` redirects automatically.

### Cluster formation fails

When bringing up a cluster:

- Every node must be reachable on both its data port (default `6379`) and its gossip port (`port + cluster.port-offset`, `16379` by default).
- If `cluster.auth-pass` is set (required off loopback), it must match on every node or gossip packets are dropped silently.
- Keep system clocks within 30 seconds of each other via NTP (signed gossip messages older or newer than 30 seconds are dropped).
- Inspect `CLUSTER INFO`, `CLUSTER NODES`, and `CLUSTER REPLICAS <primary-id>` on each node to check its topology view and replica attachment.

### Split-brain

If a network partition separates nodes, a replica can only win promotion with votes from a majority of all primaries (including the failed primary), so a minority partition cannot elect a new primary. A primary isolated from a majority rejects writes with `CLUSTERDOWN this primary can't reach a majority of the primaries` and serves reads only. Writes accepted before failure detection fired can still be lost when the majority promotes a replica.

To recover:

1. Restore network connectivity between partitions.
2. Check `CLUSTER NODES` on each node until every node agrees on slot owners.
3. Confirm `CLUSTER INFO` reports `cluster_state:ok`.

If a primary is permanently lost and no replica can win an election, reassign its slots manually on the replacement node with `CLUSTER SETSLOT <slot> NODE <replacement-node-id>` (claiming them at a new config epoch), then run `CLUSTER FORGET <lost-node-id>` on every node. Do this only when the lost node will not return.

### Slot migration stuck

A migration can stall if the source or destination node becomes unreachable mid-transfer. Inspect cluster state with `CLUSTER NODES` and `ember-cli cluster check <host:port>`.

To clear an importing or migrating state for a stuck slot, run on both the source and destination nodes:

```text
CLUSTER SETSLOT <slot> STABLE
```

This returns the slot to stable ownership so you can retry resharding once both nodes are healthy.

## Debugging tools

### `ember-cli doctor`

Run a quick server health snapshot from the CLI:

```bash
ember-cli -H 127.0.0.1 -p 6379 doctor
```

`doctor` measures `PING` latency, summarizes `INFO`, `DBSIZE`, `SLOWLOG LEN`, and `CLUSTER INFO`, and prints `[WARN]` lines for OOM rejections, failed `BGSAVE`/`BGREWRITEAOF` runs, near-limit client counts, and unhealthy cluster state.

### `INFO`

Run `INFO` with no arguments for all seven sections, or pass a single section name:

- `INFO server`: version, PID, uptime, shard count, port, `hz`, config file path
- `INFO clients`: `connected_clients`, `max_clients`
- `INFO memory`: `used_memory`, `used_memory_peak`, `used_memory_rss`, `mem_fragmentation_ratio`, `max_memory`, `max_memory_effective`
- `INFO persistence`: `persistence_enabled`, `aof_enabled`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`, `rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`
- `INFO stats`: total connections and commands, `instantaneous_ops_per_sec`, `rejected_connections`, expired and evicted keys, `oom_rejections`, `keyspace_hits`, `keyspace_misses`
- `INFO keyspace`: `db0` key count, expires, and `used_bytes`
- `INFO replication`: role, connected replicas, `sync_full`, or primary link info

```text
INFO
INFO memory
INFO persistence
```

### `ACL LOG`, `ACL LOAD`, and `ACL SAVE`

When clients hit `WRONGPASS` or `NOPERM` errors, inspect the bounded 128-entry ACL denial log (auth, command, key, and channel denials):

```text
ACL LOG 10
ACL LOG RESET
```

When `--aclfile` is configured, reload updated rules from disk with `ACL LOAD` or flush in-memory `ACL SETUSER` edits back to disk with `ACL SAVE`.

### `CLIENT LIST` and `CLIENT KILL`

Inspect active connections and disconnect misbehaving clients without restarting:

```text
CLIENT LIST
CLIENT KILL ID 42
CLIENT KILL ADDR 10.0.1.50:48210
CLIENT KILL TYPE pubsub SKIPME yes
```

### `SLOWLOG`

Records commands slower than `slowlog-log-slower-than` (default 10 ms):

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

### `MONITOR`

Streams every command processed by the server in real time:

```text
MONITOR
```

Use `MONITOR` sparingly in production because broadcasting every command adds overhead proportional to throughput.

### `CONFIG GET`

Inspect live configuration values without restarting:

```text
CONFIG GET maxmemory
CONFIG GET appendfsync
CONFIG GET "*"
```

### Prometheus metrics

When enabled with `--metrics-port` / `metrics-port` (disabled by default; `0`), Ember serves `/metrics` (per-command counters and latency histograms, memory and key gauges, connection and auth counters, replication lag) and `/health`.

### `CLUSTER INFO`, `CLUSTER NODES`, and `CLUSTER REPLICAS`

For cluster deployments, start here:

```text
CLUSTER INFO
CLUSTER NODES
CLUSTER REPLICAS <primary-node-id>
```

A healthy cluster reports `cluster_state:ok` and `cluster_slots_assigned:16384`.
