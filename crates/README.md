# Crates

This directory holds all workspace crates for Ember. Each crate has its own `Cargo.toml` and `README.md`.

## Crate index

| Directory | Package | Description |
|-----------|---------|-------------|
| `ember-server` | `ember-server` | TCP server, connection handling, RESP3 dispatch, gRPC, TLS, ACLs, metrics |
| `ember-core` | `emberkv-core` | Shared-nothing storage engine, keyspace, sharding, expiry, eviction |
| `ember-protocol` | `ember-protocol` | RESP3 parser and serializer, typed `Command` enum, 183 top-level commands |
| `ember-persistence` | `ember-persistence` | AOF, snapshots, crash recovery, optional AES-256-GCM encryption and key rotation |
| `ember-cluster` | `ember-cluster` | SWIM gossip, config epochs, slot migration, failover |
| `ember-client` | `ember-client` | Async Rust RESP3 client with connection pooling, pipelining, TLS, pub/sub, and vector commands |
| `ember-cli` | `emberkv-cli` | Interactive REPL, `doctor` diagnostics, cluster subcommands, `watch`, built-in benchmark |

> Note on package names: the directory name and Cargo package name differ for two crates. Pass `-p emberkv-core` or `-p emberkv-cli` to Cargo.

## Dependency graph

```text
ember-server
  ├── emberkv-core
  │     ├── ember-protocol
  │     └── ember-persistence
  ├── ember-cluster
  │     └── ember-protocol
  ├── ember-protocol
  └── ember-persistence

emberkv-cli
  ├── ember-client
  │     └── ember-protocol
  └── ember-protocol
```

`ember-client` and `emberkv-cli` share `ember-protocol` for RESP3 framing and speak directly over TCP or TLS without depending on server internals.

## Cargo commands

```bash
# build everything (debug)
cargo build --workspace

# build a single crate
cargo build -p emberkv-core

# test everything
cargo test --workspace --features protobuf,grpc,vector,encryption

# test a single crate
cargo test -p ember-server

# lint
cargo clippy --workspace --all-targets --features protobuf,grpc,vector,encryption -- -D warnings

# format
cargo fmt --all
```

## Makefile targets

Run these from the workspace root (see [Makefile](../Makefile) for full definitions):

| Target | Action |
|--------|--------|
| `make build` | Run `cargo build` (debug build) |
| `make release` | Run `cargo build --release` |
| `make test` | Run `cargo test --workspace` with optional features |
| `make fmt` | Run `cargo fmt --all` |
| `make clippy` | Run Clippy with warnings treated as errors |
| `make check` | Run `fmt-check`, `clippy`, and `test` |
| `make bench-quick` | Run a quick single-node throughput check |
| `make bench-compare` | Run a full comparison against Redis |
| `make cluster` | Start a local 3-node cluster |
| `make cluster-stop` | Stop the local cluster |
| `make cluster-status` | Show cluster node status |
| `make proto-gen` | Compile protobuf definitions used by `ember-server` |
| `make proto-go` | Generate Go gRPC bindings in `clients/ember-go/proto/ember/v1/` |
| `make proto-py` | Generate Python gRPC bindings in `clients/ember-py/ember/proto/ember/v1/` |
| `make proto-ts` | Sync `proto/ember/v1/ember.proto` into `clients/ember-ts/proto/ember/v1/` |

### Proto generation prerequisites

For Go (`make proto-go`), install the protobuf plugins with `protoc` on `$PATH`:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

For Python (`make proto-py`), install `grpcio-tools`:

```bash
pip install grpcio-tools
```

## Crate READMEs

- [ember-server](ember-server/README.md)
- [ember-core](ember-core/README.md)
- [ember-protocol](ember-protocol/README.md)
- [ember-persistence](ember-persistence/README.md)
- [ember-cluster](ember-cluster/README.md)
- [ember-client](ember-client/README.md)
- [ember-cli](ember-cli/README.md)
