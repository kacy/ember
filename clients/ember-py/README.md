# ember-py

Python gRPC client for the [ember](https://github.com/kacy/ember) cache server. Implements all 130 RPCs in `proto/ember/v1/ember.proto`, including bidirectional streaming `Pipeline`.

## installation

```bash
pip install ember-py
```

Or install from source:

```bash
cd clients/ember-py
pip install -e ".[dev]"
```

## quickstart

```python
from ember import EmberClient

with EmberClient("localhost:6380") as client:
    client.set("greeting", b"hello world")
    print(client.get("greeting"))  # b"hello world"
```

## pipelining

Batch commands over a single bidirectional gRPC `Pipeline` stream using the context manager or fluent chaining:

```python
with client.pipeline() as pipe:
    pipe.set("greeting", b"hello")
    pipe.get("greeting")
    pipe.incr("visits")
    results = pipe.execute()  # [True, b"hello", 1]
```

Use `pipe.add(ember_pb2.PipelineRequest(...))` for any raw `PipelineRequest`. Pass `execute(raise_on_error=False)` to receive `PipelineError` instances inline instead of raising on the first command error.

## authentication & tls

```python
client = EmberClient("localhost:6380", username="alice", password="secret")

with open("ca.crt", "rb") as f:
    secure = EmberClient("localhost:6380", root_certificates=f.read())
```

## typed errors

gRPC errors are wrapped into `EmberError` subclasses (`WrongTypeError`, `AuthError`, `AclError`, `OutOfMemoryError`, `InvalidArgumentError`, `UnavailableError`, `TimeoutError`) while preserving `code`, `details`, and the original `grpc.RpcError` as `cause` / `__cause__`:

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

## connection pooling

Use `EmberPool` to distribute multi-threaded calls across `N` independent gRPC channels via thread-safe round-robin:

```python
from ember import EmberPool

with EmberPool("localhost:6380", size=4, password="secret") as pool:
    pool.client().set("greeting", b"hello")
    print(pool.client().get("greeting"))
```

## API reference

`EmberClient` exposes full 130/130 RPC parity with `proto/ember/v1/ember.proto`:

- **strings**: `get`, `set`, `mget`, `mset`, `getset`, `msetnx`, `incr`, `incr_by`, `decr`, `decr_by`, `incr_by_float`, `append`, `strlen`, `getdel`, `getex`, `getrange`, `setrange`
- **bitmaps**: `getbit`, `setbit`, `bitcount`, `bitpos`, `bitop`
- **keys**: `delete`, `unlink`, `exists`, `expire`, `pexpire`, `persist`, `ttl`, `pttl`, `expiretime`, `pexpiretime`, `expireat`, `pexpireat`, `type`, `keys`, `rename`, `scan`, `copy`, `randomkey`, `touch`
- **lists**: `lpush`, `rpush`, `lpop`, `rpop`, `lrange`, `llen`, `lindex`, `lset`, `ltrim`, `linsert`, `lrem`, `lpos`, `lmove`, `lmpop`
- **hashes**: `hset`, `hget`, `hgetall`, `hdel`, `hexists`, `hlen`, `hincrby`, `hkeys`, `hvals`, `hmget`, `hscan`, `hrandfield`
- **sets**: `sadd`, `srem`, `smembers`, `sismember`, `scard`, `sunion`, `sinter`, `sdiff`, `sunionstore`, `sinterstore`, `sdiffstore`, `srandmember`, `spop`, `smismember`, `sscan`, `smove`, `sintercard`
- **sorted sets**: `zadd`, `zrem`, `zscore`, `zrank`, `zrevrank`, `zcard`, `zrange`, `zrevrange`, `zcount`, `zincrby`, `zrangebyscore`, `zrevrangebyscore`, `zpopmin`, `zpopmax`, `zdiff`, `zinter`, `zunion`, `zscan`, `zmpop`, `zrandmember`
- **vectors**: `vadd`, `vadd_batch`, `vsim`, `vrem`, `vget`, `vcard`, `vdim`, `vinfo`
- **pub/sub**: `publish`, `subscribe`, `pubsub_channels`, `pubsub_numsub`, `pubsub_numpat`
- **server & slowlog**: `ping`, `echo`, `flushdb`, `dbsize`, `info`, `bgsave`, `bgrewriteaof`, `time`, `lastsave`, `slowlog_get`, `slowlog_len`, `slowlog_reset`
- **streaming**: `pipeline()` -> `Pipeline`

## development

Run unit tests:

```bash
pytest -v
```

Run live-server integration tests against a running `ember-server --grpc-port 6380`:

```bash
EMBER_TEST_ADDR=127.0.0.1:6380 pytest -v
```

Regenerate protobuf stubs after changing `proto/ember/v1/ember.proto`:

```bash
make proto-gen
```
