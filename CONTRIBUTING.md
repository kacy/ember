# contributing to ember

thanks for your interest in contributing to ember. this document covers the development workflow and standards used in this repository.

## getting started

```bash
git clone https://github.com/kacy/ember
cd ember
make check
```

## development workflow

1. create a branch from `main` with a descriptive name (for example `feat/add-pubsub`, `fix/memory-leak`, or `docs/api-examples`).
2. make your changes following the code standards below.
3. run the local checks before committing:

   ```bash
   make check  # runs fmt-check, clippy, and tests with protobuf,grpc,vector,encryption
   ```

4. if you modify the gRPC schema (`proto/ember/v1/ember.proto`), regenerate the client bindings and run the drift check so CI passes:

   ```bash
   make proto-go
   make proto-py
   make proto-ts
   bash scripts/check-client-drift.sh
   ```

5. commit with concise, lowercase, present-tense messages (such as `add pubsub support` or `fix memory tracking bug`), keeping commits focused.
6. open a pull request against `main` summarizing the change, what you tested, and any design tradeoffs.

## continuous integration

every PR runs the jobs in `.github/workflows/ci.yml`:

- `check`: `cargo fmt --check` and `cargo clippy --workspace --all-targets --features protobuf,grpc,vector,encryption -- -D warnings`
- `test`: workspace unit and integration tests with `--features protobuf,grpc,vector,encryption` on Ubuntu and macOS
- `build`: release build and binary artifact
- `msrv (1.93)`: verifies compilation on the pinned minimum supported Rust version
- `go / python / ts client`: builds and tests each gRPC client library
- `client proto drift`: verifies generated stubs and bundled proto stay in sync with `proto/ember/v1/ember.proto`
- `helm lint`, `docker build`, and a `security` advisory audit

run `make check` locally to cover the core Rust checks before pushing.

## code standards

### style

- run `cargo fmt --all` before committing
- run `cargo clippy` with `-D warnings`
- avoid `unwrap()` in library code; propagate or handle errors explicitly
- document every `unsafe` block with a safety comment explaining why it is sound

### documentation

- add doc comments to public items
- include usage examples for non-obvious APIs
- document panic conditions and performance characteristics

### testing

- add tests for new behavior, focusing on edge cases and error paths
- run the full test suite before opening a PR

## project structure

```text
crates/
├── ember-server/      # main server binary
├── ember-core/        # sharded engine and data structures
├── ember-protocol/    # RESP3 parsing and commands
├── ember-persistence/ # AOF and snapshots
├── ember-cluster/     # distributed clustering (gossip, slots, failover)
├── ember-client/      # async RESP3 Rust client library
└── ember-cli/         # command-line client (REPL, cluster subcommands, benchmark)
clients/
├── ember-go/          # Go gRPC client
├── ember-py/          # Python gRPC client
└── ember-ts/          # TypeScript gRPC client (npm: emberdb)
```

## questions

open an issue or start a discussion on GitHub.
