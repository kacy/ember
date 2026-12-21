# Examples

Four self-contained applications demonstrating Ember over gRPC and RESP3.

| Example | Language | Capabilities used |
|---------|----------|-------------------|
| [semantic-search](./semantic-search/README.md) | Python (gRPC) | Vector similarity, `HSET` metadata, string caching |
| [live-leaderboard](./live-leaderboard/README.md) | Go (gRPC) | Sorted sets, pub/sub push, expiring match keys |
| [event-router](./event-router/README.md) | Python (RESP3) | Pattern subscriptions, multi-tenant isolation |
| [protobuf-profiles](./protobuf-profiles/README.md) | Python (gRPC) | Client-side protobuf serialization, field-level hash index, TTL |

## Prerequisites

All four examples expect a running `ember-server` instance.

The gRPC examples (`live-leaderboard` and `protobuf-profiles`) connect on port `6380` and require the `grpc` feature:

```sh
cargo build --release --features grpc
./target/release/ember-server
```

For `semantic-search`, enable both `grpc` and `vector`:

```sh
cargo build --release --features grpc,vector
./target/release/ember-server
```

The `event-router` example connects over RESP3 on port `6379` and works with a default build (`cargo build --release`).
