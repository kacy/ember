# Contributing to Ember

Thanks for your interest in contributing to Ember. This guide covers the development workflow, CI checks, and code standards used in this repository.

## Getting started

```bash
git clone https://github.com/kacy/ember
cd ember
make check
```

## Development workflow

1. Create a branch from `main` with a descriptive name (for example `feat/add-pubsub`, `fix/memory-leak`, or `docs/api-examples`).
2. Make your changes following the code standards below.
3. Run the local checks before committing:

   ```bash
   make check  # runs fmt-check, clippy, and tests with protobuf,grpc,vector,encryption
   ```

4. If you modify the gRPC schema (`proto/ember/v1/ember.proto`), regenerate the client bindings and run the drift check so CI passes:

   ```bash
   make proto-go
   make proto-py
   make proto-ts
   bash scripts/check-client-drift.sh
   ```

5. Write concise, lowercase, present-tense commit messages (such as `add pubsub support` or `fix memory tracking bug`), keeping each commit focused.
6. Open a pull request against `main` summarizing the change, what you tested, and any design trade-offs.

## Continuous integration

Every PR runs the jobs in `.github/workflows/ci.yml`:

- `check`: `cargo fmt --all --check` and `cargo clippy --workspace --features protobuf,grpc,vector,encryption -- -D warnings`
- `test`: workspace unit and integration tests with `--features protobuf,grpc,vector,encryption` on Ubuntu and macOS
- `build`: release build and binary artifact
- `msrv (1.93)`: compilation check on the pinned minimum supported Rust version
- `go client`, `python client`, `ts client`: builds and unit tests for each gRPC client library
- `client proto drift`: checks that generated stubs and bundled protos stay in sync with `proto/ember/v1/ember.proto`
- `sdk live e2e`: starts `ember-server` (`--features grpc,vector`), runs live Go, Python, and TypeScript E2E tests, and smoke-tests the examples
- `helm lint`, `docker build`, and `security` (`cargo audit`)

Run `make check` locally to cover the core Rust checks before pushing.

## Code standards

### Style

- Run `cargo fmt --all` before committing.
- Keep `cargo clippy` clean under `-D warnings`.
- Avoid `unwrap()` in library code; propagate or handle errors explicitly.
- Document every `unsafe` block with a safety comment explaining why it is sound.

### Documentation

- Add doc comments to public items.
- Include usage examples for non-obvious APIs.
- Document panic conditions and performance characteristics.

### Testing

- Add tests for new behavior, covering edge cases and error paths.
- Run the full test suite before opening a PR.

## Project structure

```text
crates/
├── ember-server/      # main server binary
├── ember-core/        # sharded engine and data structures
├── ember-protocol/    # RESP3 parsing and commands
├── ember-persistence/ # AOF and snapshots
├── ember-cluster/     # distributed clustering (gossip, slots, failover)
├── ember-client/      # async RESP3 Rust client library
└── ember-cli/         # command-line client (REPL, doctor, cluster subcommands, benchmark)
clients/
├── ember-go/          # Go gRPC client
├── ember-py/          # Python gRPC client
└── ember-ts/          # TypeScript gRPC client (npm: emberdb)
fuzz/                  # cargo-fuzz targets for RESP, AOF, snapshot, and gossip codecs
```

## Questions

Open an issue or start a discussion on GitHub.
