# ember-server

the main server binary for [ember](https://github.com/kacy/ember). accepts TCP connections, parses RESP3 commands, routes them through the sharded engine, and writes responses back. supports pipelining and graceful shutdown.

## what's in here

- `main`: CLI arg parsing, config resolution, data-dir lock, and server bootstrap
- `server`: thread-per-core accept loops with `SO_REUSEPORT`, connection limits, protected mode, and graceful shutdown on `SIGINT`/`SIGTERM`
- `connection`: per-connection event loop handling framing, pipelined batch dispatch, idle/write timeouts, transactions (`MULTI`/`EXEC`/`WATCH`), and ACL checks
- `config`: TOML configuration, env/CLI overrides, runtime `CONFIG GET`/`SET`/`REWRITE`, and byte-size/policy parsing
- `acl`: per-user command, key pattern, and pub/sub channel rules with SHA-256 password hashing and constant-time comparison
- `pubsub` & `keyspace_notifications`: channel/pattern subscriptions and keyspace event publishing
- `metrics`: Prometheus `/metrics` exporter, `/health` JSON endpoint, and background shard stats poller
- `slowlog`: ring buffer for slow command logging with configurable threshold and capacity
- `tls`: TLS and mTLS listener support shared by RESP (`--tls-port`) and gRPC (`--grpc-port`)
- `grpc`: optional tonic gRPC service (`--features grpc`)
- `cluster` & `replication`: cluster mode integration (SWIM gossip, slot routing, failover) and primary-to-replica streaming

## running

```bash
# basic: listens on 127.0.0.1:6379, no persistence
cargo run --release -p ember-server

# with memory limit and LRU eviction
cargo run --release -p ember-server -- --max-memory 256M --eviction-policy allkeys-lru

# with AOF persistence
cargo run --release -p ember-server -- --data-dir ./data --appendonly --appendfsync everysec

# with prometheus metrics on port 9100
cargo run --release -p ember-server -- --metrics-port 9100

# with encryption at rest (requires --features encryption)
cargo run --release -p ember-server --features encryption -- \
  --data-dir ./data --appendonly --encryption-key-file /path/to/keyfile
```

compatible with `redis-cli` and any RESP3 client.

## related crates

| crate | what it does |
|-------|-------------|
| [emberkv-core](../ember-core) | storage engine, keyspace, sharding |
| [ember-protocol](../ember-protocol) | RESP3 parsing and command dispatch |
| [ember-persistence](../ember-persistence) | AOF, snapshots, and crash recovery |
| [ember-cluster](../ember-cluster) | distributed coordination |
| [ember-client](../ember-client) | async Rust RESP3 client library |
| [emberkv-cli](../ember-cli) | interactive CLI client (REPL, cluster subcommands, benchmark) |
