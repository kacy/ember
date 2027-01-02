# Redis compatibility

Ember speaks RESP3 on port `6379` by default, so existing Redis clients work without code changes. Clients that speak RESP2 also work out of the box.

Ember supports 228 top-level commands (206 Redis and drop-in commands, 11 built-in vector `V*` commands, and 11 protobuf `PROTO.*` commands enabled with `--protobuf`).

Status legend: `✓` supported, `~` partial or with caveats, `✗` not supported.

## Strings

| Command | Status | Notes |
|---------|--------|-------|
| `GET` | ✓ | |
| `SET` | ✓ | `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`, `NX`, `XX`, `IFEQ`, `IFNE`, `GET` flags supported |
| `MGET` | ✓ | |
| `MSET` | ✓ | |
| `MSETNX` | ✓ | |
| `INCR` | ✓ | |
| `DECR` | ✓ | |
| `INCRBY` | ✓ | |
| `DECRBY` | ✓ | |
| `INCRBYFLOAT` | ✓ | |
| `APPEND` | ✓ | |
| `STRLEN` | ✓ | |
| `GETRANGE` | ✓ | |
| `SUBSTR` | ✓ | Alias for `GETRANGE` |
| `SETRANGE` | ✓ | |
| `GETSET` | ✓ | Atomic get-and-set; deprecated in Redis 6.2 |
| `GETDEL` | ✓ | |
| `GETEX` | ✓ | |
| `SETNX` | ✓ | Legacy alias; prefer `SET key value NX` |
| `SETEX` | ✓ | Legacy alias; prefer `SET key value EX seconds` |
| `PSETEX` | ✓ | Legacy alias; prefer `SET key value PX millis` |

## Key lifecycle

| Command | Status | Notes |
|---------|--------|-------|
| `DEL` | ✓ | Multi-key supported |
| `DELEX` | ✓ | Conditional compare-and-delete (`IFEQ value` / `IFNE value`) |
| `UNLINK` | ✓ | Async background free for large collections |
| `EXISTS` | ✓ | Multi-key supported |
| `EXPIRE` | ✓ | `NX`, `XX`, `GT`, `LT` flags supported |
| `PEXPIRE` | ✓ | `NX`, `XX`, `GT`, `LT` flags supported |
| `EXPIREAT` | ✓ | `NX`, `XX`, `GT`, `LT` flags supported |
| `PEXPIREAT` | ✓ | `NX`, `XX`, `GT`, `LT` flags supported |
| `EXPIRETIME` | ✓ | |
| `PEXPIRETIME` | ✓ | |
| `TTL` | ✓ | |
| `PTTL` | ✓ | |
| `PERSIST` | ✓ | |
| `RENAME` | ~ | Source and destination must hash to the same shard (use `{tag}` hash tags) |
| `RENAMENX` | ~ | Renames only if destination does not exist; same-shard requirement as `RENAME` (use `{tag}` hash tags) |
| `COPY` | ~ | Source and destination must hash to the same shard (use `{tag}` hash tags) |
| `TYPE` | ✓ | Returns `hyperloglog` for HyperLogLog keys (see below) |
| `KEYS` | ✓ | Glob patterns supported |
| `SCAN` | ✓ | Cursor encoding is shard-aware and opaque to clients |
| `TOUCH` | ✓ | Multi-key supported |
| `RANDOMKEY` | ✓ | |
| `SORT` | ✓ | `ALPHA`, `ASC`/`DESC`, `LIMIT`, `STORE` |
| `OBJECT ENCODING` | ✓ | |
| `OBJECT REFCOUNT` | ✓ | |
| `WAIT` | ✓ | Waits for replica acknowledgements (capped at 300s) |
| `RESTORE` | ✓ | Restores binary payloads from `DUMP` or cluster `MIGRATE` |
| `MOVE` | ✗ | Single database only |
| `SELECT` | ~ | Accepts `SELECT 0` (`OK`) for client compatibility; non-zero databases return `ERR DB index is out of range` |
| `SWAPDB` | ✗ | Single database only |
| `DUMP` | ✓ | Serializes a key in Ember's binary payload format for `RESTORE` and `MIGRATE` |

## Lists

| Command | Status | Notes |
|---------|--------|-------|
| `LPUSH` | ✓ | Multi-value |
| `RPUSH` | ✓ | Multi-value |
| `LPUSHX` | ✓ | Multi-value; pushes only if key already exists |
| `RPUSHX` | ✓ | Multi-value; pushes only if key already exists |
| `LPOP` | ✓ | Optional count argument |
| `RPOP` | ✓ | Optional count argument |
| `LRANGE` | ✓ | |
| `LLEN` | ✓ | |
| `LINDEX` | ✓ | |
| `LSET` | ✓ | |
| `LTRIM` | ✓ | |
| `LINSERT` | ✓ | `BEFORE` and `AFTER` |
| `LREM` | ✓ | |
| `LPOS` | ✓ | |
| `LMOVE` | ✓ | |
| `LMPOP` | ✓ | |
| `BLPOP` | ✓ | Multi-key with timeout |
| `BRPOP` | ✓ | Multi-key with timeout |
| `BLMOVE` | ✓ | Blocking list move with timeout (`LEFT`/`RIGHT`, single-shard atomic and cross-shard rollback) |

## Hashes

| Command | Status | Notes |
|---------|--------|-------|
| `HSET` | ✓ | Multi-field; clears any existing per-field TTL on overwritten fields |
| `HSETNX` | ✓ | Sets field only if absent or expired |
| `HMSET` | ✓ | Multi-field; returns `OK` (legacy alias for `HSET`) |
| `HGET` | ✓ | |
| `HGETALL` | ✓ | |
| `HDEL` | ✓ | Multi-field |
| `HEXISTS` | ✓ | |
| `HLEN` | ✓ | |
| `HINCRBY` | ✓ | Preserves existing per-field TTL |
| `HINCRBYFLOAT` | ✓ | Preserves existing per-field TTL |
| `HKEYS` | ✓ | |
| `HVALS` | ✓ | |
| `HMGET` | ✓ | |
| `HSCAN` | ✓ | |
| `HRANDFIELD` | ✓ | Optional count with `WITHVALUES` |
| `HEXPIRE` | ✓ | Per-field TTL in seconds (`NX`, `XX`, `GT`, `LT`, `FIELDS n ...`) |
| `HPEXPIRE` | ✓ | Per-field TTL in milliseconds (`NX`, `XX`, `GT`, `LT`, `FIELDS n ...`) |
| `HEXPIREAT` | ✓ | Per-field Unix timestamp in seconds (`NX`, `XX`, `GT`, `LT`, `FIELDS n ...`) |
| `HPEXPIREAT` | ✓ | Per-field Unix timestamp in milliseconds (`NX`, `XX`, `GT`, `LT`, `FIELDS n ...`) |
| `HTTL` | ✓ | Per-field remaining TTL in seconds (`FIELDS n ...`) |
| `HPTTL` | ✓ | Per-field remaining TTL in milliseconds (`FIELDS n ...`) |
| `HEXPIRETIME` | ✓ | Per-field Unix expiration timestamp in seconds (`FIELDS n ...`) |
| `HPEXPIRETIME` | ✓ | Per-field Unix expiration timestamp in milliseconds (`FIELDS n ...`) |
| `HPERSIST` | ✓ | Removes per-field TTL (`FIELDS n ...`) |
| `HSETEX` | ✓ | Atomic conditional set with optional field TTL (`FNX`, `FXX`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`, `FIELDS n ...`) |
| `HGETEX` | ✓ | Fetch fields and optionally set or clear field TTL (`EX`, `PX`, `EXAT`, `PXAT`, `PERSIST`, `FIELDS n ...`) |
| `HGETDEL` | ✓ | Atomically fetch and delete hash fields (`FIELDS n ...`) |

## Sets

| Command | Status | Notes |
|---------|--------|-------|
| `SADD` | ✓ | Multi-member |
| `SREM` | ✓ | Multi-member |
| `SMEMBERS` | ✓ | |
| `SISMEMBER` | ✓ | |
| `SCARD` | ✓ | |
| `SMISMEMBER` | ✓ | |
| `SUNION` | ✓ | |
| `SINTER` | ✓ | |
| `SDIFF` | ✓ | |
| `SUNIONSTORE` | ✓ | |
| `SINTERSTORE` | ✓ | |
| `SDIFFSTORE` | ✓ | |
| `SRANDMEMBER` | ✓ | Optional count argument |
| `SPOP` | ✓ | Optional count argument |
| `SSCAN` | ✓ | |
| `SMOVE` | ✓ | Cross-shard moves run sequentially (not atomic) |
| `SINTERCARD` | ✓ | Optional `LIMIT` cap |

## Sorted sets

| Command | Status | Notes |
|---------|--------|-------|
| `ZADD` | ✓ | `NX`, `XX`, `GT`, `LT`, `CH` flags supported |
| `ZREM` | ✓ | Multi-member |
| `ZSCORE` | ✓ | |
| `ZMSCORE` | ✓ | Multi-member score lookup |
| `ZRANK` | ✓ | |
| `ZREVRANK` | ✓ | |
| `ZCARD` | ✓ | |
| `ZRANGE` | ✓ | Unified Redis 6.2+ syntax: rank, `BYSCORE`, `BYLEX`, `REV`, `LIMIT offset count`, `WITHSCORES` |
| `ZREVRANGE` | ✓ | Optional `WITHSCORES` |
| `ZINCRBY` | ✓ | |
| `ZRANGEBYSCORE` | ✓ | Optional `WITHSCORES` and `LIMIT` |
| `ZREVRANGEBYSCORE` | ✓ | Optional `WITHSCORES` and `LIMIT` |
| `ZRANGEBYLEX` | ✓ | `-`, `+`, `[`, `(` bounds with optional `LIMIT offset count` |
| `ZREVRANGEBYLEX` | ✓ | Reverse lex range with optional `LIMIT offset count` |
| `ZLEXCOUNT` | ✓ | `-`, `+`, `[`, `(` bounds |
| `ZREMRANGEBYRANK` | ✓ | Removes entries in inclusive rank range `[start, stop]` |
| `ZREMRANGEBYSCORE` | ✓ | Removes entries with scores in `[min, max]` |
| `ZREMRANGEBYLEX` | ✓ | Removes entries in lex range `[min, max]` |
| `ZCOUNT` | ✓ | |
| `ZPOPMIN` | ✓ | Optional count argument |
| `ZPOPMAX` | ✓ | Optional count argument |
| `BZPOPMIN` | ✓ | Multi-key with timeout |
| `BZPOPMAX` | ✓ | Multi-key with timeout |
| `ZSCAN` | ✓ | |
| `ZRANDMEMBER` | ✓ | Optional count with `WITHSCORES` |
| `ZUNION` | ✓ | Cross-shard supported |
| `ZINTER` | ✓ | Cross-shard supported |
| `ZDIFF` | ✓ | Cross-shard supported |
| `ZUNIONSTORE` | ✓ | Cross-shard supported (single-shard path runs in one step) |
| `ZINTERSTORE` | ✓ | Cross-shard supported (single-shard path runs in one step) |
| `ZDIFFSTORE` | ✓ | Cross-shard supported (single-shard path runs in one step) |
| `ZMPOP` | ✓ | |
| `ZRANGESTORE` | ✗ | Not implemented |

## Geospatial

| Command | Status | Notes |
|---------|--------|-------|
| `GEOADD` | ✓ | `NX`, `XX`, `CH` flags; stores 52-bit geohash scores in a sorted set |
| `GEOPOS` | ✓ | |
| `GEODIST` | ✓ | `M`, `KM`, `FT`, `MI` units |
| `GEOHASH` | ✓ | 11-character base32 geohash strings |
| `GEOSEARCH` | ✓ | `FROMMEMBER`, `FROMLONLAT`, `BYRADIUS`, `BYBOX`, `ASC`/`DESC`, `COUNT [ANY]`, `WITHCOORD`, `WITHDIST`, `WITHHASH` |
| `GEOSEARCHSTORE` | ✓ | Cross-shard supported; optional `STOREDIST` |
| `GEORADIUS` | ✓ | Legacy radius search with optional `STORE`/`STOREDIST` |
| `GEORADIUS_RO` | ✓ | Read-only variant of `GEORADIUS` |
| `GEORADIUSBYMEMBER` | ✓ | Legacy member radius search with optional `STORE`/`STOREDIST` |
| `GEORADIUSBYMEMBER_RO` | ✓ | Read-only variant of `GEORADIUSBYMEMBER` |

## Bitmaps

| Command | Status | Notes |
|---------|--------|-------|
| `BITCOUNT` | ✓ | Optional byte/bit range |
| `GETBIT` | ✓ | |
| `SETBIT` | ✓ | |
| `BITOP` | ✓ | `AND`, `OR`, `XOR`, `NOT` (cross-shard supported) |
| `BITPOS` | ✓ | Optional byte/bit range |
| `BITFIELD` | ✗ | Out of scope |
| `BITFIELD_RO` | ✗ | Out of scope |

## HyperLogLog

| Command | Status | Notes |
|---------|--------|-------|
| `PFADD` | ✓ | 14-bit precision (16,384 registers, ~0.81% standard error); sparse auto-promotes to 12 KiB dense |
| `PFCOUNT` | ✓ | Single-key O(1) cached estimate and multi-key union count (cross-shard supported) |
| `PFMERGE` | ✓ | Merges one or more sources into `destkey` (single-shard atomic and cross-shard supported) |

Ember stores HyperLogLogs as a dedicated data type instead of encoding them inside string values: `TYPE` returns `hyperloglog`, `OBJECT ENCODING` returns `sparse` or `dense`, and string commands like `GET` return `WRONGTYPE` on a HyperLogLog key. Persistence (AOF and snapshots) and replication support HyperLogLog keys directly.

## Pub/sub

| Command | Status | Notes |
|---------|--------|-------|
| `SUBSCRIBE` | ✓ | |
| `UNSUBSCRIBE` | ✓ | |
| `PSUBSCRIBE` | ✓ | Glob pattern matching |
| `PUNSUBSCRIBE` | ✓ | |
| `PUBLISH` | ✓ | |
| `PUBSUB CHANNELS` | ✓ | Optional pattern filter |
| `PUBSUB NUMSUB` | ✓ | |
| `PUBSUB NUMPAT` | ✓ | |
| `PUBSUB SHARDCHANNELS` | ✓ | Optional pattern filter (Redis 7 sharded Pub/Sub) |
| `PUBSUB SHARDNUMSUB` | ✓ | Subscriber counts per shard channel |
| `SSUBSCRIBE` | ✓ | Sharded channel subscription; enforces slot routing in cluster mode |
| `SUNSUBSCRIBE` | ✓ | Sharded channel unsubscription |
| `SPUBLISH` | ✓ | Publishes to sharded subscribers (`smessage`); enforces slot routing in cluster mode |

## Server and connection

| Command | Status | Notes |
|---------|--------|-------|
| `PING` | ✓ | Optional message echo |
| `ECHO` | ✓ | |
| `HELLO` | ✓ | `HELLO [2\|3] [AUTH user pass] [SETNAME name]`; returns RESP3 map or RESP2 array |
| `AUTH` | ✓ | Password and username/password forms |
| `RATELIMIT` | ✓ | Atomic per-shard GCRA rate limiter: `RATELIMIT key max_burst count period [quantity]` |
| `QUIT` | ✓ | |
| `INFO` | ✓ | 7 sections: `server`, `clients`, `memory` (including `used_memory_peak`, `mem_fragmentation_ratio`), `persistence` (`rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`), `stats` (`instantaneous_ops_per_sec`, `rejected_connections`, `expired_keys`, `evicted_keys`, `keyspace_hits`/`misses`), `keyspace`, `replication` (call with no args for all sections) |
| `DBSIZE` | ✓ | |
| `FLUSHDB` | ✓ | `ASYNC` mode supported |
| `FLUSHALL` | ✓ | `ASYNC` mode supported; single-database, equivalent to `FLUSHDB` |
| `BGSAVE` | ✓ | Non-blocking per-shard point-in-time snapshot; check `INFO persistence` or `LASTSAVE` |
| `BGREWRITEAOF` | ✓ | Non-blocking per-shard snapshot and AOF re-anchoring; check `INFO persistence` |
| `TIME` | ✓ | |
| `LASTSAVE` | ✓ | Unix timestamp of last successful save |
| `ROLE` | ✓ | Returns master/slave role and replication info |
| `MONITOR` | ✓ | Real-time command stream |
| `SLOWLOG GET` | ✓ | Optional count argument |
| `SLOWLOG LEN` | ✓ | |
| `SLOWLOG RESET` | ✓ | |
| `CONFIG GET` | ✓ | Glob pattern matching |
| `CONFIG SET` | ✓ | Runtime-mutable: `slowlog-log-slower-than`, `slowlog-max-len`, `maxmemory`, `maxmemory-policy`, `notify-keyspace-events` |
| `CONFIG REWRITE` | ~ | Accepted (`OK`) for client compatibility; runtime settings are managed via CLI flags and `EMBER_*` env vars |
| `CLIENT ID` | ✓ | |
| `CLIENT INFO` | ✓ | Returns connection metadata line for the current client |
| `CLIENT SETINFO` | ✓ | `LIB-NAME` and `LIB-VER` (used during modern SDK handshakes) |
| `CLIENT SETNAME` | ✓ | |
| `CLIENT GETNAME` | ✓ | |
| `CLIENT LIST` | ✓ | |
| `CLIENT KILL` | ✓ | Legacy `ip:port` and filter forms (`ID`, `ADDR`, `TYPE`, `SKIPME`) |
| `COMMAND` | ✓ | Static metadata for all supported commands |
| `COMMAND COUNT` | ✓ | |
| `COMMAND INFO` | ✓ | Metadata for named commands |
| `COMMAND DOCS` | ✓ | Empty docs map for client compatibility |
| `COMMAND LIST` | ✓ | |
| `COMMAND GETKEYS` | ~ | Returns empty array |
| `MEMORY USAGE` | ✓ | Estimated key memory in bytes; `SAMPLES` option accepted and ignored |
| `SAVE` | ✓ | Synchronous per-shard snapshot; prefer `BGSAVE` in production |
| `SHUTDOWN` | ✗ | Send `SIGTERM` to `ember-server` |
| `DEBUG` | ✗ | Not implemented |
| `CONFIG RESETSTAT` | ✗ | Not implemented |
| `CLIENT PAUSE` | ✗ | Not implemented |
| `CLIENT UNPAUSE` | ✗ | Not implemented |
| `CLIENT NO-EVICT` | ✗ | Not implemented |
| `CLIENT NO-TOUCH` | ✗ | Not implemented |
| `LATENCY` | ✗ | Use `/metrics` Prometheus histograms instead |
| `MEMORY STATS` | ✗ | Not implemented |
| `MEMORY DOCTOR` | ✗ | Not implemented |
| `RESET` | ✓ | Resets session state (`MULTI`, `WATCH`, `AUTH`, RESP version, client name/info) and replies `+RESET` |
| `REPLICAOF` | ✓ | Stream from `host port`, or `REPLICAOF NO ONE` to promote |
| `SLAVEOF` | ✓ | Alias for `REPLICAOF` |
| `PSYNC` | ✗ | Internal replication protocol |

## Transactions

| Command | Status | Notes |
|---------|--------|-------|
| `MULTI` | ✓ | Starts command queuing |
| `EXEC` | ✓ | Executes queued commands atomically within a single shard |
| `DISCARD` | ✓ | Discards queued commands |
| `WATCH` | ✓ | Optimistic locking on one or more keys |
| `UNWATCH` | ✓ | Clears watched keys |

Single-shard transactions are atomic because each shard executes requests serially without interleaving.

Cross-shard transactions execute commands in order without global atomicity, and a mid-transaction error does not roll back commands already applied to other shards (matching Redis Cluster). To keep a transaction atomic across related keys, co-locate them on the same shard using a `{tag}` hash tag such as `{user:42}:balance` and `{user:42}:name`.

Blocking commands (`BLPOP`, `BRPOP`, `BZPOPMIN`, `BZPOPMAX`) inside `MULTI` return an error.

## Cluster commands

See [production-checklist.md](production-checklist.md#7-clustering) for setup and operational guidance, and [ARCHITECTURE.md](../ARCHITECTURE.md#clustering-and-replication) for how gossip, epochs, and slot migration work.

| Command | Status | Notes |
|---------|--------|-------|
| `CLUSTER INFO` | ✓ | |
| `CLUSTER NODES` | ✓ | |
| `CLUSTER SLOTS` | ✓ | |
| `CLUSTER KEYSLOT` | ✓ | |
| `CLUSTER MYID` | ✓ | |
| `CLUSTER MEET` | ✓ | |
| `CLUSTER ADDSLOTS` | ✓ | |
| `CLUSTER ADDSLOTSRANGE` | ✓ | |
| `CLUSTER DELSLOTS` | ✓ | |
| `CLUSTER SETSLOT` | ✓ | `IMPORTING`, `MIGRATING`, `NODE`, `STABLE` |
| `CLUSTER FORGET` | ✓ | |
| `CLUSTER REPLICATE` | ✓ | |
| `CLUSTER REPLICAS` | ✓ | Lists replicas of a primary in `CLUSTER NODES` format |
| `CLUSTER FAILOVER` | ✓ | `FORCE` and `TAKEOVER` modes |
| `CLUSTER COUNTKEYSINSLOT` | ✓ | |
| `CLUSTER GETKEYSINSLOT` | ✓ | |
| `MIGRATE` | ✓ | Cluster mode only; targets known cluster nodes |
| `RESTORE` | ✓ | Restores payloads from `DUMP` or `MIGRATE` |
| `ASKING` | ✓ | Allows access to importing slots during migration |
| `CLUSTER SLAVES` | ✗ | Not implemented |
| `CLUSTER RESET` | ✗ | Not implemented |
| `CLUSTER SAVECONFIG` | ✗ | Not implemented |
| `CLUSTER FLUSHSLOTS` | ✗ | Not implemented |
| `CLUSTER LINKS` | ✗ | Not implemented |

## ACL

| Command | Status | Notes |
|---------|--------|-------|
| `ACL WHOAMI` | ✓ | |
| `ACL LIST` | ✓ | |
| `ACL USERS` | ✓ | |
| `ACL GETUSER` | ✓ | |
| `ACL SETUSER` | ✓ | Commands, categories, key patterns, channel patterns |
| `ACL DELUSER` | ✓ | |
| `ACL CAT` | ✓ | Lists command categories |
| `ACL LOG` | ✓ | Bounded 128-entry ring buffer of coalesced security denials (`ACL LOG [count \| RESET]`) |
| `ACL SAVE` | ✓ | Atomically persists active ACL users to the configured `--aclfile` |
| `ACL LOAD` | ✓ | Validates and reloads ACL users from the configured `--aclfile` at runtime |

## Vector similarity

Built into every `ember-server` binary with no extra build flags:

| Command | Status | Notes |
|---------|--------|-------|
| `VADD` | ✓ | `METRIC COSINE\|L2\|IP`, `QUANT F32\|F16\|Q8\|I8`, `M`, `EF`, optional `SETATTR <json>` |
| `VADD_BATCH` | ✓ | Bulk insert (`DIM`, optional `BINARY` little-endian f32 blobs) |
| `VSIM` | ✓ | `COUNT k`, `EF n`, `WITHSCORES`, optional `FILTER <expr>` hybrid search |
| `VSIM_MULTI` | ✓ | Server-side parallel scatter-gather across sharded vector keys (`numkeys key... q... COUNT k [EF n] [WITHSCORES] [FILTER expr]`) |
| `VSETATTR` | ✓ | Set or clear (`""` / `"{}"`) JSON metadata attributes on a vector |
| `VGETATTR` | ✓ | Read raw JSON metadata attributes for a vector |
| `VREM` | ✓ | Remove a vector |
| `VGET` | ✓ | Retrieve stored (or dequantized) float values |
| `VCARD` | ✓ | Number of vectors in the set |
| `VDIM` | ✓ | Dimensionality of the vector set |
| `VINFO` | ✓ | Metadata: dim, count, metric, quantization, M, ef |

## Commands out of scope or unimplemented

| Area | Commands | Status |
|------|----------|--------|
| Scripting | `EVAL`, `EVALSHA`, `EVALRO`, `SCRIPT *`, `FCALL`, `FUNCTION *` | Lua scripting is not planned |
| Streams | `XADD`, `XREAD`, `XRANGE`, `XREVRANGE`, `XLEN`, `XACK`, `XGROUP`, `XDEL`, `XTRIM`, `XINFO` | Not planned; use a dedicated stream store such as Kafka or Redpanda |
| Bitfield | `BITFIELD`, `BITFIELD_RO` | Not planned; use application-level serialization instead |
| Geo | `GEOADD`, `GEOPOS`, `GEODIST`, `GEORADIUS`, `GEORADIUSBYMEMBER`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEOHASH` | Not implemented yet |
| Other | `LOLWUT` | Not implemented |
