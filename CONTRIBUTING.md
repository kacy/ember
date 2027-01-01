# Contributing to Ember

Thanks for your interest in contributing to Ember. This guide covers the Pith development workflow, CI checks, and code standards used in this repository.

## Getting started

Install the [Pith](https://pithlang.org) toolchain (`0.2.20+`), clone the repo, and run the full check suite:

```bash
curl -fsSL https://pithlang.org/install.sh | sh
git clone https://github.com/kacy/ember
cd ember
make check
```

## Development workflow

1. Create a branch from `main` with a descriptive name (for example `feat/add-command`, `fix/lru-accounting`, or `docs/tuning-guide`).
2. Make your changes following the code standards below.
3. Run the full local verification suite before committing:

   ```bash
   make check  # runs fmt-check, typecheck, lint, doc-check, and PITH_QUARANTINE=1 tests
   ```

   For refcount balance checks before opening a PR:

   ```bash
   PITH_CHECK_COUNTS=1 pith build src/main.pith -o /tmp/ember-server-rc
   PITH_CHECK_COUNTS=1 pith build src/cli_main.pith -o /tmp/ember-cli-rc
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

- `check`: `pith fmt --check src/*.pith`, `pith check --json` (server, CLI, microbenchmarks, and all test modules), `pith lint --json src/*.pith`, `pith doc --check src/*.pith`, and a zero-`unsafe` check across `src/`
- `test`: unit and integration tests under `PITH_QUARANTINE=1` (`scripts/run-tests.sh`) plus `PITH_CHECK_COUNTS=1` refcount balance verification on Ubuntu and macOS
- `build`: LLVM release builds for `ember-server` and `ember-cli`
- `go client`, `python client`, `ts client`: builds and unit tests for each gRPC client library
- `client proto drift`: verifies generated stubs and bundled protos stay in sync with `proto/ember/v1/ember.proto`
- `sdk live e2e`: starts `ember-server --port 6379 --grpc-port 6380 --protobuf`, runs live Go, Python, and TypeScript E2E tests, and smoke-tests the examples
- `helm lint` and `docker build`

Run `make check` locally before pushing.

## Code standards

### Style and safety

- Run `make fmt` (`pith fmt src/*.pith`) before committing.
- Keep `make lint` (`pith lint --json src/*.pith`) completely clean (zero warnings).
- **Zero `unsafe`:** Do not introduce `unsafe` blocks or raw `extern "c"` bindings in `src/`. Prefer Pith's standard library (`std.fs`, `std.bytes`, `std.crypto`, `std.math.simd`, `std.net.*`, etc.).
- Guard all shared mutable state used across green tasks with `guard` / `locked` / `holding`, and handle fallible results (`T!`) explicitly with `!` or `catch`.

### Documentation

- Add a `#` doc comment directly above every `pub` function, struct, enum, constant, and method (`make doc-check` enforces 100% coverage).
- Keep documentation examples and performance claims grounded in measured numbers.

### Testing

- Add unit `test "..."` blocks directly in the relevant `src/*.pith` module for pure logic, and end-to-end tests in `src/test_*.pith` for protocol, persistence, cluster, TLS, ACL, and gRPC behavior.
- Integration test files live in `src/test_*.pith` alongside the production modules because Pith resolves local module imports relative to the importing file's directory.
- Run `make test` (which runs every test module under `PITH_QUARANTINE=1`) before opening a PR.

## Project structure

```text
pith.toml              # package manifest (root = "src/main.pith")
src/                   # 29 production Pith modules + 9 integration test modules (0 unsafe)
clients/
├── ember-go/          # Go gRPC client
├── ember-py/          # Python gRPC client
└── ember-ts/          # TypeScript gRPC client (npm: emberdb)
proto/                 # canonical ember.v1.EmberCache protobuf schema
bench/                 # competitor benchmarks and regression harness
helm/                  # Kubernetes Helm chart
scripts/               # test runner, dev-cluster helper, proto drift check, installer
```

## Questions

Open an issue or start a discussion on GitHub.
