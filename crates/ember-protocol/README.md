# ember-protocol

`ember-protocol` implements the RESP3 wire protocol for [Ember](https://github.com/kacy/ember): zero-copy parsing, direct-to-buffer serialization, and typed command dispatch.

## Modules

- `parse`: RESP3 frame and flat-command-array parser operating on byte slices, returning `(Frame, bytes_consumed)` for pipelining.
- `serialize`: writes frames directly into `BytesMut` with no intermediate allocations.
- `command`: converts raw frames into typed `Command` enums with argument validation, arity checks, flag parsing, and `COMMAND_TABLE` metadata.
- `slots`: CRC16 hash slot calculation and `{tag}` hash tag extraction shared by cluster routing and local sharding.
- `types`: `Frame` enum (`Simple`, `Error`, `Integer`, `Bulk`, `Null`, `Array`, `Map`).

## Quick start

```rust
use bytes::{Bytes, BytesMut};
use ember_protocol::{Frame, parse_frame, Command};

// parse a RESP3 frame from raw bytes
let input = b"+OK\r\n";
let (frame, consumed) = parse_frame(input).unwrap().unwrap();
assert_eq!(frame, Frame::Simple("OK".into()));

// serialize a frame back to bytes
let mut buf = BytesMut::new();
frame.serialize(&mut buf);
assert_eq!(&buf[..], b"+OK\r\n");

// parse a command from an array frame
let frame = Frame::Array(vec![
    Frame::Bulk(Bytes::from("SET")),
    Frame::Bulk(Bytes::from("key")),
    Frame::Bulk(Bytes::from("value")),
]);
let cmd = Command::from_frame(frame).unwrap();
```

## Supported commands

Ember registers 183 top-level commands (223 with subcommands) covering strings, lists, sorted sets, hashes, sets, bitmaps, HyperLogLogs (`PFADD`, `PFCOUNT`, `PFMERGE`), key lifecycle, server/config/slowlog/client/memory introspection, transactions (`MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`), pub/sub, ACLs, and cluster management, plus optional `V*` vector and `PROTO.*` protobuf commands. See [docs/compatibility.md](https://github.com/kacy/ember/blob/main/docs/compatibility.md) for the complete command matrix.

## Related crates

| Crate | Description |
|-------|-------------|
| [emberkv-core](https://github.com/kacy/ember/blob/main/crates/ember-core/README.md) | Storage engine, keyspace, sharding |
| [ember-persistence](https://github.com/kacy/ember/blob/main/crates/ember-persistence/README.md) | AOF, snapshots, and crash recovery |
| [ember-server](https://github.com/kacy/ember/blob/main/crates/ember-server/README.md) | TCP server and connection handling |
| [ember-cluster](https://github.com/kacy/ember/blob/main/crates/ember-cluster/README.md) | Distributed coordination |
| [ember-client](https://github.com/kacy/ember/blob/main/crates/ember-client/README.md) | Async Rust RESP3 client library |
| [emberkv-cli](https://github.com/kacy/ember/blob/main/crates/ember-cli/README.md) | Interactive CLI client (REPL, `doctor`, cluster subcommands, benchmark) |
