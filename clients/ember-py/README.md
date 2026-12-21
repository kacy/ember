# ember-py

Python gRPC client for the [ember](https://github.com/kacy/ember) cache server.

## installation

```bash
pip install ember-py
```

Or install from source:

```bash
cd clients/ember-py
pip install .
```

For development (includes grpc tools and pytest):

```bash
pip install -e ".[dev]"
```

## quickstart

```python
from ember import EmberClient

client = EmberClient("localhost:6380")
client.set("greeting", b"hello world")

value = client.get("greeting")
print(value)  # b"hello world"

client.close()
```

Or use the context manager for automatic cleanup:

```python
with EmberClient("localhost:6380") as client:
    client.set("counter", b"0")
    client.incr("counter")
    print(client.get("counter"))  # b"1"
```

## authentication

Pass a password to the client constructor; it is sent as gRPC metadata on every request:

```python
client = EmberClient("localhost:6380", password="secret")
```

To log in as an ACL user, add `username`:

```python
client = EmberClient("localhost:6380", username="alice", password="secret")
```

## tls

A server with `tls-port` set serves gRPC over TLS only. Pass `tls=True` to trust the system's certificate authorities, or `root_certificates` with PEM bytes to trust your own CA:

```python
with open("ca.crt", "rb") as f:
    client = EmberClient("localhost:6380", root_certificates=f.read())
```

## API reference

### strings

| method | description |
|--------|-------------|
| `get(key) -> bytes \| None` | get value by key |
| `set(key, value, ex=None, px=None, nx=False, xx=False) -> bool` | set key-value pair |
| `getset(key, value) -> bytes \| None` | atomically set value and return old value |
| `msetnx(pairs) -> bool` | set multiple keys only if none exist |
| `incr(key) -> int` | increment by 1 |
| `incr_by(key, delta) -> int` | increment by delta |
| `decr(key) -> int` | decrement by 1 |

### keys

| method | description |
|--------|-------------|
| `delete(*keys) -> int` | delete keys, returns count removed |
| `unlink(*keys) -> int` | async delete keys, returns count removed |
| `exists(*keys) -> int` | count how many keys exist |
| `expire(key, seconds) -> bool` | set TTL in seconds |
| `ttl(key) -> int` | remaining TTL in seconds (`-1` = no expiry, `-2` = not found) |
| `expiretime(key) -> int` | absolute unix expiry timestamp in seconds |
| `pexpiretime(key) -> int` | absolute unix expiry timestamp in milliseconds |
| `expireat(key, timestamp) -> bool` | set expiry at unix timestamp (seconds) |
| `pexpireat(key, timestamp_ms) -> bool` | set expiry at unix timestamp (milliseconds) |

### bitmaps

| method | description |
|--------|-------------|
| `getbit(key, offset) -> int` | get bit at offset |
| `setbit(key, offset, value) -> int` | set or clear bit, returns previous value |
| `bitcount(key, start=0, end=-1, unit="BYTE", has_range=False) -> int` | count set bits |
| `bitpos(key, bit, start=0, end=-1, unit="BYTE", has_range=False) -> int` | find first set or clear bit |
| `bitop(op, dest, *keys) -> int` | bitwise `AND`, `OR`, `XOR`, or `NOT` |

### lists

| method | description |
|--------|-------------|
| `lpush(key, *values) -> int` | prepend to list, returns new length |
| `rpush(key, *values) -> int` | append to list, returns new length |
| `lpop(key) -> bytes \| None` | pop from head |
| `rpop(key) -> bytes \| None` | pop from tail |
| `lrange(key, start, stop) -> list[bytes]` | get range of elements |
| `llen(key) -> int` | get list length |
| `lmpop(*keys, left=True, count=1) -> tuple[str, list[bytes]] \| None` | pop from first non-empty list |

### hashes

| method | description |
|--------|-------------|
| `hset(key, fields) -> int` | set fields (`dict[str, bytes]`), returns new field count |
| `hget(key, field) -> bytes \| None` | get a single field |
| `hgetall(key) -> dict[str, bytes]` | get all fields |
| `hdel(key, *fields) -> int` | delete fields, returns count removed |
| `hrandfield(key, count=None, with_values=False) -> list[bytes]` | get random field(s) (interleaved with values when `with_values=True`) |

### sets

| method | description |
|--------|-------------|
| `sadd(key, *members) -> int` | add members, returns new member count |
| `smembers(key) -> set[str]` | get all members |
| `scard(key) -> int` | get set cardinality |
| `smove(source, destination, member) -> bool` | atomically move member between sets |
| `sintercard(*keys, limit=0) -> int` | cardinality of set intersection (`limit=0` = unlimited) |

### sorted sets

| method | description |
|--------|-------------|
| `zadd(key, members) -> int` | add scored members (`dict[str, float]`) |
| `zrange(key, start, stop, with_scores=False) -> list[tuple[str, float]]` | get range by rank |
| `zmpop(*keys, min=True, count=1) -> tuple[str, list[tuple[str, float]]] \| None` | pop from first non-empty sorted set |
| `zrandmember(key, count=None, with_scores=False) -> list[bytes]` | get random member(s) (interleaved with scores when `with_scores=True`) |

### vectors

| method | description |
|--------|-------------|
| `vadd(key, element, vector, metric="cosine", m=16, ef=64) -> bool` | add vector to HNSW index (`metric`: `"cosine"`, `"euclidean"`, `"ip"`) |
| `vadd_batch(key, entries, metric="cosine", m=16, ef=64) -> int` | add multiple `(element, vector)` entries in one RPC |
| `vsim(key, query, count=10, ef_search=None) -> list[tuple[str, float]]` | kNN similarity search, returns `(element, distance)` pairs |

Vectors are sent as packed IEEE 754 floats over gRPC.

### pub/sub

| method | description |
|--------|-------------|
| `publish(channel, message) -> int` | publish message to channel, returns subscriber count |
| `subscribe(channels=None, patterns=None)` | yields event dicts (`kind`, `channel`, `data`, `pattern`) |
| `pubsub_channels(pattern=None) -> list[str]` | list active channels |
| `pubsub_numsub(*channels) -> dict[str, int]` | subscriber counts per channel |
| `pubsub_numpat() -> int` | active pattern subscription count |

### server

| method | description |
|--------|-------------|
| `ping() -> str` | health check, returns `"PONG"` |
| `echo(message) -> str` | echo a message back |
| `flushdb(async_mode=False) -> None` | remove all keys |
| `dbsize() -> int` | total key count |
| `bgsave() -> str` | trigger a background snapshot |
| `bgrewriteaof() -> str` | trigger a background AOF rewrite |

### slowlog

| method | description |
|--------|-------------|
| `slowlog_get(count=None) -> list[dict]` | get slow log entries (`id`, `timestamp`, `duration_micros`, `command`) |
| `slowlog_len() -> int` | number of slow log entries |
| `slowlog_reset() -> None` | clear the slow log |

## connection details

The gRPC server runs on port **6380** by default (separate from the RESP3 port 6379). Start ember with gRPC enabled:

```bash
ember-server --grpc-port 6380
```

Connections use plaintext by default; enable TLS with `tls=True` or `root_certificates=...`.

## development

Regenerate protobuf stubs after changing `proto/ember/v1/ember.proto`:

```bash
make proto-gen
```

Run tests:

```bash
make test
```

Install in editable mode with dev dependencies:

```bash
make install-dev
```
