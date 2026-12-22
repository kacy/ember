# Ember fuzzing suite

Standalone `cargo-fuzz` workspace targeting Ember's untrusted wire, persistence, and cluster codecs. This directory declares its own `[workspace]` so root workspace builds and tests keep working on stable Rust without nightly dependencies.

## Prerequisites

```bash
rustup toolchain install nightly
cargo install cargo-fuzz
```

## Targets

| Target | Crate | Surfaces covered |
|--------|-------|------------------|
| `resp_parse` | `ember-protocol` | `parse_frame`, `parse_request` (RESP arrays and inline commands), `Command::from_frame`, `Frame::serialize` round-trips, `key_slot` |
| `aof_decode` | `ember-persistence` | `AofRecord::from_bytes`, `AofReader::open` (plaintext), `AofReader::open_encrypted` (v6), `AofReader::open_encrypted_for_shard` (v7) |
| `snapshot_decode` | `ember-persistence` | `read_snapshot_from_bytes`, `deserialize_snap_value`, `SnapshotReader::open` (plaintext), `SnapshotReader::open_encrypted` |
| `gossip_codec` | `ember-cluster` | `GossipMessage::decode`, `GossipMessage::decode_authenticated` (HMAC-SHA256 and timestamp), `ClusterState::from_nodes_conf` |

## Running

From the repository root:

```bash
cargo +nightly fuzz run --fuzz-dir fuzz resp_parse
cargo +nightly fuzz run --fuzz-dir fuzz aof_decode
cargo +nightly fuzz run --fuzz-dir fuzz snapshot_decode
cargo +nightly fuzz run --fuzz-dir fuzz gossip_codec
```

Or from inside `fuzz/`:

```bash
cd fuzz
cargo +nightly fuzz run resp_parse -- -max_total_time=60
```

## Deterministic regression tests (stable Rust)

`ember-protocol`, `ember-persistence`, and `ember-cluster` each ship a deterministic, zero-dependency PRNG regression suite (`tests/fuzz_regression.rs`) that exercises the same decoders and mutators during `cargo test`:

```bash
cargo test --workspace --features protobuf,grpc,vector,encryption --test fuzz_regression
```
