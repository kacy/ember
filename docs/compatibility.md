# redis compatibility

ember speaks RESP3 on port `6379` by default, so existing Redis clients work without code changes. clients that speak RESP2 also work out of the box.

ember registers 180 top-level commands in `COMMAND_TABLE` (161 Redis commands, 8 optional vector `V*` commands, and 11 optional protobuf `PROTO.*` commands; 220 distinct commands and subcommands).

legend: `✓` supported, `~` partial or with caveats, `✗` not supported.

## strings

| command | status | notes |
|---------|--------|-------|
| GET | ✓ | |
| SET | ✓ | EX, PX, NX, XX flags supported |
| MGET | ✓ | |
| MSET | ✓ | |
| MSETNX | ✓ | |
| INCR | ✓ | |
| DECR | ✓ | |
| INCRBY | ✓ | |
| DECRBY | ✓ | |
| INCRBYFLOAT | ✓ | |
| APPEND | ✓ | |
| STRLEN | ✓ | |
| GETRANGE | ✓ | |
| SUBSTR | ✓ | alias for GETRANGE |
| SETRANGE | ✓ | |
| GETSET | ✓ | atomic get-and-set; deprecated in Redis 6.2 |
| GETDEL | ✓ | |
| GETEX | ✓ | |
| SETNX | ✓ | legacy alias; prefer `SET key value NX` |
| SETEX | ✓ | legacy alias; prefer `SET key value EX seconds` |
| PSETEX | ✓ | legacy alias; prefer `SET key value PX millis` |

## key lifecycle

| command | status | notes |
|---------|--------|-------|
| DEL | ✓ | multi-key supported |
| UNLINK | ✓ | async background free for large collections |
| EXISTS | ✓ | multi-key supported |
| EXPIRE | ✓ | |
| PEXPIRE | ✓ | |
| EXPIREAT | ✓ | |
| PEXPIREAT | ✓ | |
| EXPIRETIME | ✓ | |
| PEXPIRETIME | ✓ | |
| TTL | ✓ | |
| PTTL | ✓ | |
| PERSIST | ✓ | |
| RENAME | ~ | source and destination must hash to the same shard (use `{tag}` hash tags) |
| COPY | ~ | source and destination must hash to the same shard (use `{tag}` hash tags) |
| TYPE | ✓ | |
| KEYS | ✓ | glob patterns supported |
| SCAN | ✓ | cursor encoding is shard-aware and opaque to clients |
| TOUCH | ✓ | multi-key supported |
| RANDOMKEY | ✓ | |
| SORT | ✓ | ALPHA, ASC/DESC, LIMIT, STORE |
| OBJECT ENCODING | ✓ | |
| OBJECT REFCOUNT | ✓ | |
| WAIT | ✓ | waits for replica acknowledgements (capped at 300s) |
| RESTORE | ~ | used by cluster MIGRATE |
| RENAMENX | ✓ | renames only if destination does not exist; same-shard requirement as RENAME (use `{tag}` hash tags) |
| MOVE | ✗ | single database only |
| SELECT | ✗ | single database only |
| SWAPDB | ✗ | single database only |
| DUMP | ✗ | not implemented |

## lists

| command | status | notes |
|---------|--------|-------|
| LPUSH | ✓ | multi-value |
| RPUSH | ✓ | multi-value |
| LPOP | ✓ | optional count argument |
| RPOP | ✓ | optional count argument |
| LRANGE | ✓ | |
| LLEN | ✓ | |
| LINDEX | ✓ | |
| LSET | ✓ | |
| LTRIM | ✓ | |
| LINSERT | ✓ | BEFORE and AFTER |
| LREM | ✓ | |
| LPOS | ✓ | |
| LMOVE | ✓ | |
| LMPOP | ✓ | |
| BLPOP | ✓ | multi-key with timeout |
| BRPOP | ✓ | multi-key with timeout |
| BLMOVE | ✗ | not implemented |
| LPUSHX | ✓ | multi-value; pushes only if key already exists |
| RPUSHX | ✓ | multi-value; pushes only if key already exists |

## hashes

| command | status | notes |
|---------|--------|-------|
| HSET | ✓ | multi-field |
| HGET | ✓ | |
| HGETALL | ✓ | |
| HDEL | ✓ | multi-field |
| HEXISTS | ✓ | |
| HLEN | ✓ | |
| HINCRBY | ✓ | |
| HINCRBYFLOAT | ✓ | |
| HKEYS | ✓ | |
| HVALS | ✓ | |
| HMGET | ✓ | |
| HSCAN | ✓ | |
| HRANDFIELD | ✓ | optional count with WITHVALUES |
| HMSET | ✓ | multi-field; returns OK (legacy alias for HSET) |

## sets

| command | status | notes |
|---------|--------|-------|
| SADD | ✓ | multi-member |
| SREM | ✓ | multi-member |
| SMEMBERS | ✓ | |
| SISMEMBER | ✓ | |
| SCARD | ✓ | |
| SMISMEMBER | ✓ | |
| SUNION | ✓ | |
| SINTER | ✓ | |
| SDIFF | ✓ | |
| SUNIONSTORE | ✓ | |
| SINTERSTORE | ✓ | |
| SDIFFSTORE | ✓ | |
| SRANDMEMBER | ✓ | optional count argument |
| SPOP | ✓ | optional count argument |
| SSCAN | ✓ | |
| SMOVE | ✓ | cross-shard moves are sequential (not atomic) |
| SINTERCARD | ✓ | optional LIMIT cap |

## sorted sets

| command | status | notes |
|---------|--------|-------|
| ZADD | ✓ | NX, XX, GT, LT, CH flags supported |
| ZREM | ✓ | multi-member |
| ZSCORE | ✓ | |
| ZRANK | ✓ | |
| ZREVRANK | ✓ | |
| ZCARD | ✓ | |
| ZRANGE | ✓ | rank-based with optional WITHSCORES |
| ZREVRANGE | ✓ | optional WITHSCORES |
| ZINCRBY | ✓ | |
| ZRANGEBYSCORE | ✓ | optional WITHSCORES and LIMIT |
| ZREVRANGEBYSCORE | ✓ | optional WITHSCORES and LIMIT |
| ZCOUNT | ✓ | |
| ZPOPMIN | ✓ | optional count argument |
| ZPOPMAX | ✓ | optional count argument |
| ZSCAN | ✓ | |
| ZRANDMEMBER | ✓ | optional count with WITHSCORES |
| ZUNION | ✓ | cross-shard supported |
| ZINTER | ✓ | cross-shard supported |
| ZDIFF | ✓ | cross-shard supported |
| ZUNIONSTORE | ✓ | cross-shard supported (single-shard path runs in one step) |
| ZINTERSTORE | ✓ | cross-shard supported (single-shard path runs in one step) |
| ZDIFFSTORE | ✓ | cross-shard supported (single-shard path runs in one step) |
| ZMPOP | ✓ | |
| ZRANGEBYLEX | ✓ | `-`, `+`, `[`, `(` bounds with optional `LIMIT offset count` |
| ZRANGESTORE | ✗ | not implemented |
| ZLEXCOUNT | ✓ | `-`, `+`, `[`, `(` bounds |
| BZPOPMIN | ✓ | multi-key with timeout |
| BZPOPMAX | ✓ | multi-key with timeout |
| ZMSCORE | ✓ | multi-member score lookup |

## bitmaps

| command | status | notes |
|---------|--------|-------|
| BITCOUNT | ✓ | optional byte/bit range |
| GETBIT | ✓ | |
| SETBIT | ✓ | |
| BITOP | ✓ | AND, OR, XOR, NOT (cross-shard supported) |
| BITPOS | ✓ | optional byte/bit range |
| BITFIELD | ✗ | out of scope |
| BITFIELD_RO | ✗ | out of scope |

## pub/sub

| command | status | notes |
|---------|--------|-------|
| SUBSCRIBE | ✓ | |
| UNSUBSCRIBE | ✓ | |
| PSUBSCRIBE | ✓ | glob pattern matching |
| PUNSUBSCRIBE | ✓ | |
| PUBLISH | ✓ | |
| PUBSUB CHANNELS | ✓ | optional pattern filter |
| PUBSUB NUMSUB | ✓ | |
| PUBSUB NUMPAT | ✓ | |
| PUBSUB SHARDCHANNELS | ✗ | not implemented |
| PUBSUB SHARDNUMSUB | ✗ | not implemented |
| SSUBSCRIBE | ✗ | not implemented |
| SUNSUBSCRIBE | ✗ | not implemented |
| SPUBLISH | ✗ | not implemented |

## server & connection

| command | status | notes |
|---------|--------|-------|
| PING | ✓ | optional message echo |
| ECHO | ✓ | |
| AUTH | ✓ | password and username/password forms |
| QUIT | ✓ | |
| INFO | ✓ | 7 sections: `server`, `clients`, `memory` (with `used_memory_peak`, `mem_fragmentation_ratio`), `persistence` (with `rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`), `stats` (with `instantaneous_ops_per_sec`, `rejected_connections`, `expired_keys`, `evicted_keys`, `keyspace_hits`/`misses`), `keyspace`, `replication` (call with no args for all sections) |
| DBSIZE | ✓ | |
| FLUSHDB | ✓ | ASYNC mode supported |
| FLUSHALL | ✓ | ASYNC mode supported; single-database, equivalent to FLUSHDB |
| BGSAVE | ✓ | non-blocking forkless point-in-time snapshot per shard; background disk/crypto I/O with AOF delta replay; returns immediately (check `INFO persistence` or `LASTSAVE`) |
| BGREWRITEAOF | ✓ | non-blocking forkless background snapshot and AOF re-anchoring with post-snapshot delta replay; returns immediately (check `INFO persistence`) |
| TIME | ✓ | |
| LASTSAVE | ✓ | unix timestamp of last successful save |
| ROLE | ✓ | returns master/slave role and replication info |
| MONITOR | ✓ | real-time command stream |
| SLOWLOG GET | ✓ | optional count argument |
| SLOWLOG LEN | ✓ | |
| SLOWLOG RESET | ✓ | |
| CONFIG GET | ✓ | glob pattern matching |
| CONFIG SET | ✓ | runtime-mutable: `slowlog-log-slower-than`, `slowlog-max-len`, `maxmemory`, `maxmemory-policy`, `notify-keyspace-events` |
| CONFIG REWRITE | ✓ | flushes runtime config back to file |
| CLIENT ID | ✓ | |
| CLIENT SETNAME | ✓ | |
| CLIENT GETNAME | ✓ | |
| CLIENT LIST | ✓ | |
| COMMAND | ✓ | static metadata for all supported commands |
| COMMAND COUNT | ✓ | |
| COMMAND INFO | ✓ | metadata for named commands |
| COMMAND DOCS | ✓ | empty docs map for client compatibility |
| COMMAND LIST | ✓ | |
| COMMAND GETKEYS | ~ | returns empty array |
| MEMORY USAGE | ✓ | estimated key memory in bytes; SAMPLES option accepted and ignored |
| SAVE | ✗ | use BGSAVE instead |
| SHUTDOWN | ✗ | send SIGTERM to `ember-server` |
| DEBUG | ✗ | not implemented |
| CONFIG RESETSTAT | ✗ | not implemented |
| CLIENT KILL | ✓ | legacy `ip:port` and filter forms (`ID`, `ADDR`, `TYPE`, `SKIPME`) |
| CLIENT PAUSE | ✗ | not implemented |
| CLIENT UNPAUSE | ✗ | not implemented |
| CLIENT NO-EVICT | ✗ | not implemented |
| CLIENT NO-TOUCH | ✗ | not implemented |
| LATENCY | ✗ | use `/metrics` Prometheus histograms instead |
| MEMORY STATS | ✗ | not implemented |
| MEMORY DOCTOR | ✗ | not implemented |
| RESET | ✗ | not implemented |
| REPLICAOF | ✗ | use CLUSTER REPLICATE instead |
| SLAVEOF | ✗ | use CLUSTER REPLICATE instead |
| PSYNC | ✗ | internal replication protocol |

## transactions

| command | status | notes |
|---------|--------|-------|
| MULTI | ✓ | starts command queuing |
| EXEC | ✓ | executes queued commands atomically within a single shard |
| DISCARD | ✓ | discards queued commands |
| WATCH | ✓ | optimistic locking on one or more keys |
| UNWATCH | ✓ | clears watched keys |

single-shard transactions are atomic because each shard executes requests serially without interleaving.

cross-shard transactions execute commands in order but are not globally atomic, and a mid-transaction error does not roll back commands already applied to other shards (the same constraint as Redis Cluster). to guarantee atomicity across related keys, co-locate them on the same shard using a `{tag}` hash tag such as `{user:42}:balance` and `{user:42}:name`.

blocking commands (`BLPOP`, `BRPOP`, `BZPOPMIN`, `BZPOPMAX`) inside `MULTI` return an error.

## cluster commands

see [production-checklist.md](production-checklist.md#7-clustering) for setup and operational guidance, and [ARCHITECTURE.md](../ARCHITECTURE.md#clustering-and-replication) for how gossip, epochs, and slot migration work.

| command | status | notes |
|---------|--------|-------|
| CLUSTER INFO | ✓ | |
| CLUSTER NODES | ✓ | |
| CLUSTER SLOTS | ✓ | |
| CLUSTER KEYSLOT | ✓ | |
| CLUSTER MYID | ✓ | |
| CLUSTER MEET | ✓ | |
| CLUSTER ADDSLOTS | ✓ | |
| CLUSTER ADDSLOTSRANGE | ✓ | |
| CLUSTER DELSLOTS | ✓ | |
| CLUSTER SETSLOT | ✓ | IMPORTING, MIGRATING, NODE, STABLE |
| CLUSTER FORGET | ✓ | |
| CLUSTER REPLICATE | ✓ | |
| CLUSTER FAILOVER | ✓ | FORCE and TAKEOVER modes |
| CLUSTER COUNTKEYSINSLOT | ✓ | |
| CLUSTER GETKEYSINSLOT | ✓ | |
| MIGRATE | ✓ | cluster mode only; targets known cluster nodes |
| RESTORE | ~ | used by MIGRATE |
| ASKING | ✓ | allows access to importing slots during migration |
| CLUSTER REPLICAS | ✓ | lists replicas of a primary in `CLUSTER NODES` format |
| CLUSTER SLAVES | ✗ | not implemented |
| CLUSTER RESET | ✗ | not implemented |
| CLUSTER SAVECONFIG | ✗ | not implemented |
| CLUSTER FLUSHSLOTS | ✗ | not implemented |
| CLUSTER LINKS | ✗ | not implemented |

## acl

| command | status | notes |
|---------|--------|-------|
| ACL WHOAMI | ✓ | |
| ACL LIST | ✓ | |
| ACL USERS | ✓ | |
| ACL GETUSER | ✓ | |
| ACL SETUSER | ✓ | commands, categories, key patterns, channel patterns |
| ACL DELUSER | ✓ | |
| ACL CAT | ✓ | lists command categories |
| ACL LOG | ✓ | bounded 128-entry ring buffer of coalesced security denials (`ACL LOG [count \| RESET]`) |
| ACL SAVE | ✓ | atomically persists active ACL users to the configured `--aclfile` |
| ACL LOAD | ✓ | validates and reloads ACL users from the configured `--aclfile` at runtime |

## commands out of scope or unimplemented

**scripting**

- `EVAL`, `EVALSHA`, `EVALRO`, `SCRIPT *`, `FCALL`, `FUNCTION *`: Lua scripting is not planned.

**streams**

- `XADD`, `XREAD`, `XRANGE`, `XREVRANGE`, `XLEN`, `XACK`, `XGROUP`, `XDEL`, `XTRIM`, `XINFO`: not planned. use a dedicated stream store (such as Kafka or Redpanda).

**bitfield**

- `BITFIELD`, `BITFIELD_RO`: not planned; use application-level serialization instead.

**geo**

- `GEOADD`, `GEOPOS`, `GEODIST`, `GEORADIUS`, `GEORADIUSBYMEMBER`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEOHASH`: not implemented yet.

**hyperloglog**

- `PFADD`, `PFCOUNT`, `PFMERGE`: not implemented.

**other**

- `LOLWUT`: not implemented.
