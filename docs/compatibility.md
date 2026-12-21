# redis compatibility

ember speaks RESP3 on port `6379` by default, so existing Redis clients work without code changes. clients that speak RESP2 also work out of the box.

ember implements 171 top-level commands (210 including subcommands), plus optional vector (`V*`) and protobuf (`PROTO.*`) extension commands.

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
| RENAMENX | ✗ | not implemented |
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
| LPUSHX | ✗ | not implemented |
| RPUSHX | ✗ | not implemented |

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
| HMSET | ✗ | deprecated in Redis; use HSET with multiple fields |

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
| ZRANGEBYLEX | ✗ | not implemented |
| ZRANGESTORE | ✗ | not implemented |
| ZLEXCOUNT | ✗ | not implemented |
| BZPOPMIN | ✗ | not implemented |
| BZPOPMAX | ✗ | not implemented |
| ZMSCORE | ✗ | not implemented |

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
| INFO | ✓ | 7 sections: `server`, `clients`, `memory`, `persistence`, `stats`, `keyspace`, `replication` (call with no args for all sections) |
| DBSIZE | ✓ | |
| FLUSHDB | ✓ | ASYNC mode supported |
| FLUSHALL | ✓ | ASYNC mode supported; single-database, equivalent to FLUSHDB |
| BGSAVE | ✓ | writes per-shard snapshots to `data-dir` (awaits completion across shards) |
| BGREWRITEAOF | ✓ | writes a fresh snapshot and truncates each shard's AOF |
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
| CLIENT KILL | ✗ | not implemented |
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

blocking commands (`BLPOP`, `BRPOP`) inside `MULTI` return an error.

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
| CLUSTER REPLICAS | ✗ | not implemented |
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
| ACL LOG | ✗ | not implemented |
| ACL SAVE | ✗ | not implemented; use `--aclfile` to persist users across restarts |
| ACL LOAD | ✗ | not implemented |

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
