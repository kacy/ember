# ember-server

Main server binary for [Ember](https://github.com/kacy/ember). The server accepts TCP and TLS connections, parses RESP3 commands (and optional gRPC requests), routes them through the sharded engine, and writes responses with pipelining and graceful shutdown.

## Modules

- `main`: CLI argument parsing, config resolution, data-dir lock, offline key rotation (`--rotate-key`), and server bootstrap.
- `server`: thread-per-core accept loops with `SO_REUSEPORT`, connection limits, protected mode, and graceful shutdown on `SIGINT`/`SIGTERM`.
- `connection`: per-connection event loop handling framing, pipelined batch dispatch, idle and write timeouts, transactions (`MULTI`/`EXEC`/`WATCH`), and ACL checks.
- `config`: TOML configuration, environment and CLI overrides, runtime `CONFIG GET`/`SET`/`REWRITE`, and byte-size and policy parsing.
- `acl`: per-user command, key pattern, and pub/sub channel rules with SHA-256 password hashing and constant-time comparison, plus `ACL LOG`/`SAVE`/`LOAD`.
- `pubsub` and `keyspace_notifications`: channel and pattern subscriptions and keyspace event publishing.
- `metrics`: Prometheus `/metrics` exporter, `/health` JSON endpoint, and background shard stats poller.
- `slowlog`: ring buffer for slow command logging with configurable threshold and capacity.
- `tls`: TLS and mTLS listener support shared by RESP (`--tls-port`) and gRPC (`--grpc-port`).
- `grpc`: optional Tonic gRPC service (`--features grpc`).
- `cluster` and `replication`: cluster mode integration (SWIM gossip, slot routing, failover) and primary-to-replica streaming.

## Running

```bash
# basic: listens on 127.0.0.1:6379, no persistence
cargo run --release -p ember-server

# with memory limit and LRU eviction
cargo run --release -p ember-server -- --max-memory 256M --eviction-policy allkeys-lru

# with AOF persistence
cargo run --release -p ember-server -- --data-dir ./data --appendonly --appendfsync everysec

# with Prometheus metrics on port 9100
cargo run --release -p ember-server -- --metrics-port 9100

# with encryption at rest (requires --features encryption)
cargo run --release -p ember-server --features encryption -- \
  --data-dir ./data --appendonly --encryption-key-file /path/to/keyfile

# rotate at-rest encryption keys offline (stop ember-server first)
cargo run --release -p ember-server --features encryption -- \
  --rotate-key --data-dir ./data \
  --encryption-key-file /path/to/old.key \
  --new-encryption-key-file /path/to/new.key
```

The server works with `redis-cli` and any RESP2 or RESP3 client.

## Related crates

| Crate | Description |
|-------|-------------|
| [emberkv-core](https://github.com/kacy/ember/blob/main/crates/ember-core/README.md) | Storage engine, keyspace, sharding |
| [ember-protocol](https://github.com/kacy/ember/blob/main/crates/ember-protocol/README.md) | RESP3 parsing and command dispatch |
| [ember-persistence](https://github.com/kacy/ember/blob/main/crates/ember-persistence/README.md) | AOF, snapshots, and crash recovery |
| [ember-cluster](https://github.com/kacy/ember/blob/main/crates/ember-cluster/README.md) | Distributed coordination |
| [ember-client](https://github.com/kacy/ember/blob/main/crates/ember-client/README.md) | Async Rust RESP3 client library |
| [emberkv-cli](https://github.com/kacy/ember/blob/main/crates/ember-cli/README.md) | Interactive CLI client (REPL, `doctor`, cluster subcommands, benchmark) |
