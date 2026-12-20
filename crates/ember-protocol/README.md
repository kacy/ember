# ember-protocol

RESP3 wire protocol implementation for [ember](https://github.com/kacy/ember). handles zero-copy parsing, direct-to-buffer serialization, and typed command dispatch.

## what's in here

- `parse`: RESP3 frame and flat-command-array parser operating on byte slices, returning `(Frame, bytes_consumed)` for pipelining
- `serialize`: writes frames directly into `BytesMut` with no intermediate allocations
- `command`: converts raw frames into typed `Command` enums with argument validation, arity checks, flag parsing, and `COMMAND_TABLE` metadata
- `slots`: CRC16 hash slot calculation and `{tag}` hash tag extraction shared by cluster routing and local sharding
- `types`: `Frame` enum (`Simple`, `Error`, `Integer`, `Bulk`, `Null`, `Array`, `Map`)

## quick start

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

## supported commands

171 top-level commands (210 with subcommands) covering strings, lists, sorted sets, hashes, sets, bitmaps, key lifecycle, server/config/slowlog/client/memory introspection, transactions (`MULTI`/`EXEC`/`DISCARD`/`WATCH`/`UNWATCH`), pub/sub, ACLs, cluster management, plus optional `V*` vector and `PROTO.*` protobuf commands. see [docs/compatibility.md](../../docs/compatibility.md) for the complete matrix.

## related crates

| crate | what it does |
|-------|-------------|
| [emberkv-core](../ember-core) | storage engine, keyspace, sharding |
| [ember-persistence](../ember-persistence) | AOF, snapshots, and crash recovery |
| [ember-server](../ember-server) | TCP server and connection handling |
| [ember-cluster](../ember-cluster) | distributed coordination |
| [ember-client](../ember-client) | async Rust RESP3 client library |
| [emberkv-cli](../ember-cli) | interactive CLI client (REPL, cluster subcommands, benchmark) |
