# ember-py

Python gRPC client for [Ember](https://github.com/kacy/ember), covering all 130 RPCs in `proto/ember/v1/ember.proto` and bidirectional streaming via `Pipeline`.

## Installation

```bash
pip install ember-py
```

Or install from source:

```bash
cd clients/ember-py
pip install -e ".[dev]"
```

## Quick start

```python
from ember import EmberClient

with EmberClient("localhost:6380") as client:
    client.set("greeting", b"hello world")
    print(client.get("greeting"))  # b"hello world"
```

## Pipelining

Batch multiple commands over one bidirectional gRPC `Pipeline` stream using the context manager or chained calls:

```python
with client.pipeline() as pipe:
    pipe.set("greeting", b"hello")
    pipe.get("greeting")
    pipe.incr("visits")
    results = pipe.execute()  # [True, b"hello", 1]
```

Use `pipe.add(ember_pb2.PipelineRequest(...))` to queue any raw `PipelineRequest`. Pass `execute(raise_on_error=False)` to return `PipelineError` instances inline instead of raising on the first failed command.

## Authentication and TLS

```python
client = EmberClient("localhost:6380", username="alice", password="secret")

with open("ca.crt", "rb") as f:
    secure = EmberClient("localhost:6380", root_certificates=f.read())
```

Pass `tls=True` to connect over TLS using the system CA certificates, or pass `root_certificates` with PEM bytes for a custom CA.

## Typed errors

gRPC errors are wrapped in `EmberError` subclasses (`WrongTypeError`, `AuthError`, `AclError`, `OutOfMemoryError`, `InvalidArgumentError`, `UnavailableError`, `TimeoutError`) while keeping `code`, `details`, and the original `grpc.RpcError` as `cause` and `__cause__`:

```python
from ember import AclError, AuthError, EmberError, OutOfMemoryError, WrongTypeError

try:
    client.lpush("string-key", b"val")
except WrongTypeError as err:
    print(err.code, err.details)
except (AuthError, AclError, OutOfMemoryError) as err:
    print("server rejected request:", err)
except EmberError as err:
    print("ember error:", err.code, err.details)
```

## Connection pooling

Use `EmberPool` to spread multi-threaded calls across `N` independent gRPC channels with thread-safe round-robin selection (default `size=4`):

```python
from ember import EmberPool

with EmberPool("localhost:6380", size=4, password="secret") as pool:
    pool.client().set("greeting", b"hello")
    print(pool.client().get("greeting"))
```

`len(pool)` returns the number of underlying channels, and `pool.close()` closes all of them.

## API reference

`EmberClient` covers all 130 RPCs in `proto/ember/v1/ember.proto`:

| Category | Methods |
|----------|---------|
| Strings | `get`, `set`, `mget`, `mset`, `getset`, `msetnx`, `incr`, `incr_by`, `decr`, `decr_by`, `incr_by_float`, `append`, `strlen`, `getdel`, `getex`, `getrange`, `setrange` |
| Bitmaps | `getbit`, `setbit`, `bitcount`, `bitpos`, `bitop` |
| Keys | `delete`, `unlink`, `exists`, `expire`, `pexpire`, `persist`, `ttl`, `pttl`, `expiretime`, `pexpiretime`, `expireat`, `pexpireat`, `type`, `keys`, `rename`, `scan`, `copy`, `randomkey`, `touch` |
| Lists | `lpush`, `rpush`, `lpop`, `rpop`, `lrange`, `llen`, `lindex`, `lset`, `ltrim`, `linsert`, `lrem`, `lpos`, `lmove`, `lmpop` |
| Hashes | `hset`, `hget`, `hgetall`, `hdel`, `hexists`, `hlen`, `hincrby`, `hkeys`, `hvals`, `hmget`, `hscan`, `hrandfield` |
| Sets | `sadd`, `srem`, `smembers`, `sismember`, `scard`, `sunion`, `sinter`, `sdiff`, `sunionstore`, `sinterstore`, `sdiffstore`, `srandmember`, `spop`, `smismember`, `sscan`, `smove`, `sintercard` |
| Sorted sets | `zadd`, `zrem`, `zscore`, `zrank`, `zrevrank`, `zcard`, `zrange`, `zrevrange`, `zcount`, `zincrby`, `zrangebyscore`, `zrevrangebyscore`, `zpopmin`, `zpopmax`, `zdiff`, `zinter`, `zunion`, `zscan`, `zmpop`, `zrandmember` |
| Vectors | `vadd`, `vadd_batch`, `vsim`, `vrem`, `vget`, `vcard`, `vdim`, `vinfo` |
| Pub/sub | `publish`, `subscribe`, `pubsub_channels`, `pubsub_numsub`, `pubsub_numpat` |
| Server and slowlog | `ping`, `echo`, `flushdb`, `dbsize`, `info`, `bgsave`, `bgrewriteaof`, `time`, `lastsave`, `slowlog_get`, `slowlog_len`, `slowlog_reset` |
| Streaming | `pipeline()` (returns `Pipeline`) |

## Development

Run unit tests:

```bash
pytest -v
```

Run live-server integration tests against a running `ember-server --grpc-port 6380`:

```bash
EMBER_TEST_ADDR=127.0.0.1:6380 pytest -v
```

Regenerate protobuf stubs after editing `proto/ember/v1/ember.proto`:

```bash
make proto-gen
```
