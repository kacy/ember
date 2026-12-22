# ember-client

Async Rust RESP3 client for [Ember](https://github.com/kacy/ember).

## Overview

- Typed API for strings, keys, lists, hashes, sets, sorted sets, bitmaps, server/config/ACL/client, pub/sub, and slowlog commands.
- Async connection pooling via `Pool`, `PoolConfig`, `PooledClient`, and `PoolStatus`.
- Pipelining to batch multiple commands into a single network round trip.
- Optional TLS via the `tls` Cargo feature (enabled by default).
- Optional vector commands via the `vector` Cargo feature.
- Binary-safe values: inputs accept `&str`, `String`, `Vec<u8>`, or `bytes::Bytes`, and outputs return `Bytes`.
- Dedicated `Subscriber` type for pub/sub with typed message frames.

## Quick start

```toml
[dependencies]
ember-client = "0.4.10"
tokio = { version = "1", features = ["full"] }
```

```rust
use ember_client::Client;

#[tokio::main]
async fn main() -> Result<(), ember_client::ClientError> {
    let mut client = Client::connect("127.0.0.1", 6379).await?;

    client.set("greeting", "hello").await?;
    if let Some(value) = client.get("greeting").await? {
        println!("{}", String::from_utf8_lossy(&value));
    }

    Ok(())
}
```

## Connection pooling

`Pool` manages a bounded set of reusable connections backed by a Tokio semaphore and a LIFO idle queue. Cloning a `Pool` is cheap and shares the same connection limit across tasks.

```rust
use std::time::Duration;
use ember_client::{Pool, PoolConfig};

#[tokio::main]
async fn main() -> Result<(), ember_client::ClientError> {
    let config = PoolConfig::new("127.0.0.1", 6379)
        .with_max_size(16)
        .with_acquire_timeout(Duration::from_secs(5))
        .with_idle_timeout(Duration::from_secs(60))
        .with_test_on_checkout(false);

    let pool = Pool::new(config);

    let mut conn = pool.get().await?;
    conn.set("greeting", "hello").await?;
    let val = conn.get("greeting").await?;
    println!("{val:?}");
    // healthy connections return to the pool automatically on drop
    Ok(())
}
```

`PoolConfig` defaults to `max_size = 16` (`0` is clamped to `1`), `acquire_timeout = 5s`, `idle_timeout = Some(60s)`, and `test_on_checkout = false`. Builder methods configure authentication (`with_password`, `with_username`, `with_credentials`), TLS (`with_tls`), per-connection timeouts (`with_client_config`), and pool sizing and health checks (`with_max_size`, `with_acquire_timeout`, `with_idle_timeout`, `with_test_on_checkout`).

`Pool::status()` returns a `PoolStatus` snapshot (`size`, `available`, `max_size`), and `Pool::config()` returns `&PoolConfig`.

`PooledClient` implements `Deref<Target = Client>` and `DerefMut`, so every typed command method works directly on a checked-out connection. Broken connections are discarded on drop instead of returning to the idle queue. Callers can also inspect `is_broken()`, call `mark_broken()` to force disposal on drop, or call `detach()` to take ownership of the underlying `Client` (for example before calling `subscribe` or `psubscribe`).

## Pipelining

Send multiple commands in one network round trip:

```rust
use ember_client::{Client, Pipeline};

#[tokio::main]
async fn main() -> Result<(), ember_client::ClientError> {
    let mut client = Client::connect("127.0.0.1", 6379).await?;

    let frames = client.execute_pipeline(
        Pipeline::new()
            .set("a", "1")
            .set("b", "2")
            .get("a")
            .get("b")
            .incr("counter")
            .zadd("scores", &[(9.5, "alice"), (8.0, "bob")])
            .hset("user:1", &[("name", "alice"), ("age", "30")]),
    ).await?;

    println!("{} responses", frames.len());
    Ok(())
}
```

## Commands

### Strings

| Command | Signature | Returns |
|---------|-----------|---------|
| `get` | `get(key)` | `Option<Bytes>` |
| `set` | `set(key, value)` | `()` |
| `set_ex` | `set_ex(key, value, seconds)` | `()` |
| `set_px` | `set_px(key, value, millis)` | `()` |
| `set_nx` | `set_nx(key, value)` | `bool` |
| `set_xx` | `set_xx(key, value)` | `bool` |
| `getdel` | `getdel(key)` | `Option<Bytes>` |
| `getex` | `getex(key, option)` | `Option<Bytes>` (`option` is `Option<GetExOption>`) |
| `getrange` | `getrange(key, start, end)` | `Bytes` |
| `setrange` | `setrange(key, offset, value)` | `i64` (new length) |
| `getset` | `getset(key, value)` | `Option<Bytes>` (old value) |
| `append` | `append(key, value)` | `i64` (new length) |
| `strlen` | `strlen(key)` | `i64` |
| `incr` | `incr(key)` | `i64` |
| `decr` | `decr(key)` | `i64` |
| `incrby` | `incrby(key, delta)` | `i64` |
| `decrby` | `decrby(key, delta)` | `i64` |
| `incr_by_float` | `incr_by_float(key, delta)` | `f64` |
| `mget` | `mget(&[key, ...])` | `Vec<Option<Bytes>>` |
| `mset` | `mset(&[(key, value), ...])` | `()` |
| `msetnx` | `msetnx(&[(key, value), ...])` | `bool` (false if any key exists) |

### Keys

| Command | Signature | Returns |
|---------|-----------|---------|
| `del` | `del(&[key, ...])` | `i64` (count deleted) |
| `unlink` | `unlink(&[key, ...])` | `i64` |
| `exists` | `exists(&[key, ...])` | `i64` (count found) |
| `expire` | `expire(key, seconds)` | `bool` |
| `pexpire` | `pexpire(key, millis)` | `bool` |
| `expireat` | `expireat(key, timestamp)` | `bool` |
| `pexpireat` | `pexpireat(key, timestamp_ms)` | `bool` |
| `persist` | `persist(key)` | `bool` |
| `ttl` | `ttl(key)` | `i64` (`-2` missing, `-1` no expiry) |
| `pttl` | `pttl(key)` | `i64` |
| `expiretime` | `expiretime(key)` | `i64` (Unix seconds, `-1` or `-2` if no expiry or missing) |
| `pexpiretime` | `pexpiretime(key)` | `i64` (Unix milliseconds) |
| `key_type` | `key_type(key)` | `String` |
| `keys` | `keys(pattern)` | `Vec<Bytes>` |
| `rename` | `rename(key, newkey)` | `()` |
| `copy` | `copy(source, destination, replace)` | `bool` |
| `touch` | `touch(&[key, ...])` | `i64` |
| `randomkey` | `randomkey()` | `Option<Bytes>` |
| `memory_usage` | `memory_usage(key)` | `Option<i64>` |
| `object_encoding` | `object_encoding(key)` | `Option<String>` |
| `scan` | `scan(cursor, count, pattern)` | `ScanPage` |

### Lists

| Command | Signature | Returns |
|---------|-----------|---------|
| `lpush` | `lpush(key, &[value, ...])` | `i64` (new length) |
| `rpush` | `rpush(key, &[value, ...])` | `i64` |
| `lpop` | `lpop(key)` | `Option<Bytes>` |
| `rpop` | `rpop(key)` | `Option<Bytes>` |
| `lpop_count` | `lpop_count(key, count)` | `Vec<Bytes>` |
| `rpop_count` | `rpop_count(key, count)` | `Vec<Bytes>` |
| `lrange` | `lrange(key, start, stop)` | `Vec<Bytes>` |
| `llen` | `llen(key)` | `i64` |
| `lindex` | `lindex(key, index)` | `Option<Bytes>` |
| `lset` | `lset(key, index, value)` | `()` |
| `ltrim` | `ltrim(key, start, stop)` | `()` |
| `lrem` | `lrem(key, count, value)` | `i64` |
| `lpos` | `lpos(key, element)` | `Option<i64>` |
| `linsert` | `linsert(key, position, pivot, value)` | `i64` (`position` is `ListInsertPosition`) |
| `lmove` | `lmove(source, destination, src_dir, dst_dir)` | `Option<Bytes>` |
| `lmpop` | `lmpop(&[key, ...], direction, count)` | `Option<(String, Vec<Bytes>)>` |

### Hashes

| Command | Signature | Returns |
|---------|-----------|---------|
| `hset` | `hset(key, &[(field, value), ...])` | `i64` (new fields added) |
| `hget` | `hget(key, field)` | `Option<Bytes>` |
| `hgetall` | `hgetall(key)` | `Vec<(Bytes, Bytes)>` |
| `hmget` | `hmget(key, &[field, ...])` | `Vec<Option<Bytes>>` |
| `hdel` | `hdel(key, &[field, ...])` | `i64` |
| `hexists` | `hexists(key, field)` | `bool` |
| `hlen` | `hlen(key)` | `i64` |
| `hincrby` | `hincrby(key, field, delta)` | `i64` |
| `hincrbyfloat` | `hincrbyfloat(key, field, delta)` | `f64` |
| `hkeys` | `hkeys(key)` | `Vec<Bytes>` |
| `hvals` | `hvals(key)` | `Vec<Bytes>` |
| `hrandfield` | `hrandfield(key, count)` | `Vec<Bytes>` |
| `hrandfield_withvalues` | `hrandfield_withvalues(key, count)` | `Vec<(Bytes, Bytes)>` |
| `hscan` | `hscan(key, cursor, count, pattern)` | `HashScanPage` |

### Sets

| Command | Signature | Returns |
|---------|-----------|---------|
| `sadd` | `sadd(key, &[member, ...])` | `i64` (new members) |
| `srem` | `srem(key, &[member, ...])` | `i64` |
| `smembers` | `smembers(key)` | `Vec<Bytes>` |
| `sismember` | `sismember(key, member)` | `bool` |
| `smismember` | `smismember(key, &[member, ...])` | `Vec<bool>` |
| `scard` | `scard(key)` | `i64` |
| `spop` | `spop(key, count)` | `Vec<Bytes>` (`count` is `Option<usize>`) |
| `srandmember` | `srandmember(key, count)` | `Vec<Bytes>` (`count` is `Option<i64>`) |
| `smove` | `smove(src, dst, member)` | `bool` |
| `sunion` | `sunion(&[key, ...])` | `Vec<Bytes>` |
| `sinter` | `sinter(&[key, ...])` | `Vec<Bytes>` |
| `sdiff` | `sdiff(&[key, ...])` | `Vec<Bytes>` |
| `sunionstore` | `sunionstore(dest, &[key, ...])` | `i64` |
| `sinterstore` | `sinterstore(dest, &[key, ...])` | `i64` |
| `sdiffstore` | `sdiffstore(dest, &[key, ...])` | `i64` |
| `sintercard` | `sintercard(&[key, ...], limit)` | `i64` (`None` means no limit) |
| `sscan` | `sscan(key, cursor, count, pattern)` | `SetScanPage` |

### Sorted sets

| Command | Signature | Returns |
|---------|-----------|---------|
| `zadd` | `zadd(key, &[(score, member), ...])` | `i64` (new members) |
| `zrange` | `zrange(key, start, stop)` | `Vec<Bytes>` |
| `zrange_withscores` | `zrange_withscores(key, start, stop)` | `Vec<(Bytes, f64)>` |
| `zrevrange` | `zrevrange(key, start, stop)` | `Vec<Bytes>` |
| `zrevrange_withscores` | `zrevrange_withscores(key, start, stop)` | `Vec<(Bytes, f64)>` |
| `zrangebyscore` | `zrangebyscore(key, min, max)` | `Vec<Bytes>` |
| `zrangebyscore_withscores` | `zrangebyscore_withscores(key, min, max)` | `Vec<(Bytes, f64)>` |
| `zrevrangebyscore` | `zrevrangebyscore(key, max, min)` | `Vec<Bytes>` |
| `zrevrangebyscore_withscores` | `zrevrangebyscore_withscores(key, max, min)` | `Vec<(Bytes, f64)>` |
| `zcount` | `zcount(key, min, max)` | `i64` |
| `zincrby` | `zincrby(key, increment, member)` | `f64` |
| `zscore` | `zscore(key, member)` | `Option<f64>` |
| `zrank` | `zrank(key, member)` | `Option<i64>` |
| `zrevrank` | `zrevrank(key, member)` | `Option<i64>` |
| `zrem` | `zrem(key, &[member, ...])` | `i64` |
| `zcard` | `zcard(key)` | `i64` |
| `zpopmin` | `zpopmin(key, count)` | `Vec<(Bytes, f64)>` (`count` is `Option<usize>`) |
| `zpopmax` | `zpopmax(key, count)` | `Vec<(Bytes, f64)>` (`count` is `Option<usize>`) |
| `zmpop` | `zmpop(&[key, ...], order, count)` | `Option<(String, Vec<(Bytes, f64)>)>` |
| `zrandmember` | `zrandmember(key, count)` | `Vec<Bytes>` |
| `zrandmember_withscores` | `zrandmember_withscores(key, count)` | `Vec<(Bytes, f64)>` |
| `zscan` | `zscan(key, cursor, count, pattern)` | `ZScanPage` |

### Bitmaps

| Command | Signature | Returns |
|---------|-----------|---------|
| `getbit` | `getbit(key, offset)` | `bool` |
| `setbit` | `setbit(key, offset, value)` | `bool` (previous bit value) |
| `bitcount` | `bitcount(key, range)` | `i64` (`range` is `Option<(i64, i64, BitUnit)>`) |
| `bitpos` | `bitpos(key, bit, range)` | `i64` (position of first matching bit, or `-1`) |
| `bitop` | `bitop(op, dest, &[key, ...])` | `i64` (length of result string; `op` is `BitOp`) |

### Server, config, client, and ACL

| Command | Signature | Returns |
|---------|-----------|---------|
| `ping` | `ping()` | `()` |
| `echo` | `echo(message)` | `Bytes` |
| `dbsize` | `dbsize()` | `i64` |
| `flushdb` | `flushdb()` | `()` |
| `flushall` | `flushall()` | `()` |
| `info` | `info(section)` | `String` |
| `bgsave` | `bgsave()` | `String` |
| `bgrewriteaof` | `bgrewriteaof()` | `String` |
| `lastsave` | `lastsave()` | `i64` |
| `time` | `time()` | `(u64, u64)` |
| `acl_whoami` | `acl_whoami()` | `String` |
| `acl_list` | `acl_list()` | `Vec<String>` |
| `acl_users` | `acl_users()` | `Vec<String>` |
| `client_id` | `client_id()` | `i64` |
| `client_getname` | `client_getname()` | `Option<String>` |
| `client_setname` | `client_setname(name)` | `()` |
| `config_get` | `config_get(pattern)` | `Vec<(String, String)>` |
| `config_set` | `config_set(param, value)` | `()` |

### Slowlog

| Command | Signature | Returns |
|---------|-----------|---------|
| `slowlog_get` | `slowlog_get(count)` | `Vec<SlowlogEntry>` |
| `slowlog_len` | `slowlog_len()` | `i64` |
| `slowlog_reset` | `slowlog_reset()` | `()` |

### Pub/sub

| Command | Signature | Returns |
|---------|-----------|---------|
| `publish` | `publish(channel, message)` | `i64` (receivers) |
| `pubsub_channels` | `pubsub_channels(pattern)` | `Vec<Bytes>` |
| `pubsub_numsub` | `pubsub_numsub(&[channel, ...])` | `Vec<(Bytes, i64)>` |
| `pubsub_numpat` | `pubsub_numpat()` | `i64` |
| `subscribe` | `subscribe(&[channel, ...])` (consumes `self`) | `Subscriber` |
| `psubscribe` | `psubscribe(&[pattern, ...])` (consumes `self`) | `Subscriber` |

### Raw commands

```rust
client.send(&["COMMAND", "arg1", "arg2"]).await?;
```

## Pub/sub subscriptions

`subscribe` and `psubscribe` consume the `Client` and return a `Subscriber` handle so pub/sub frames cannot mix with regular commands on the same connection. Call `into_client` to unsubscribe from all active channels and patterns and recover the `Client`.

```rust
use ember_client::Client;

let client = Client::connect("127.0.0.1", 6379).await?;
let mut sub = client.subscribe(&["events", "alerts"]).await?;

let msg = sub.recv().await?;
println!(
    "[{}] {}",
    String::from_utf8_lossy(&msg.channel),
    String::from_utf8_lossy(&msg.data)
);

// Unsubscribe from a single channel while keeping others active
sub.unsubscribe(&["alerts"]).await?;

// Unsubscribe from all remaining channels/patterns and reclaim the Client
let mut client = sub.into_client().await?;
client.ping().await?;
```

Pattern subscriptions work the same way through `psubscribe`, with `Message::pattern` populated on each received message.

## Vector commands

Enable the `vector` Cargo feature to use vector similarity commands:

```toml
[dependencies]
ember-client = { version = "0.4.10", features = ["vector"] }
```

| Command | Signature | Returns |
|---------|-----------|---------|
| `vadd` | `vadd(key, element, vector)` | `bool` |
| `vadd_batch` | `vadd_batch(key, &[(element, vector), ...])` | `i64` |
| `vsim` | `vsim(key, query_vector, count)` | `Vec<SimResult>` |
| `vrem` | `vrem(key, element)` | `bool` |
| `vget` | `vget(key, element)` | `Option<Vec<f32>>` |
| `vcard` | `vcard(key)` | `i64` |
| `vdim` | `vdim(key)` | `i64` |
| `vinfo` | `vinfo(key)` | `Vec<(Bytes, Bytes)>` |

```rust
use ember_client::Client;

let mut client = Client::connect("127.0.0.1", 6379).await?;

// index vectors
client.vadd("embeddings", "doc-1", &[0.1, 0.9, 0.2]).await?;
client.vadd("embeddings", "doc-2", &[0.8, 0.1, 0.5]).await?;

// similarity search
let results = client.vsim("embeddings", &[0.1, 0.8, 0.3], 5).await?;
for r in results {
    println!("{}: {:.4}", String::from_utf8_lossy(&r.element), r.distance);
}
```

## Public types

### `PoolStatus`

```rust
pub struct PoolStatus {
    pub size: usize,      // live connections (in-use + idle)
    pub available: usize, // idle connections ready for reuse
    pub max_size: usize,  // configured concurrency limit
}
```

### `ScanPage`, `HashScanPage`, `SetScanPage`, `ZScanPage`

```rust
pub struct ScanPage {
    pub cursor: u64, // 0 means iteration is complete
    pub keys: Vec<Bytes>,
}

pub struct HashScanPage {
    pub cursor: u64,
    pub fields: Vec<(Bytes, Bytes)>,
}

pub struct SetScanPage {
    pub cursor: u64,
    pub members: Vec<Bytes>,
}

pub struct ZScanPage {
    pub cursor: u64,
    pub members: Vec<(Bytes, f64)>,
}
```

### `GetExOption` and `ListInsertPosition`

```rust
pub enum GetExOption {
    Ex(u64),
    Px(u64),
    ExAt(u64),
    PxAt(u64),
    Persist,
}

pub enum ListInsertPosition {
    Before,
    After,
}
```

### `SlowlogEntry`

```rust
pub struct SlowlogEntry {
    pub id: i64,
    pub timestamp: i64,
    pub duration_us: i64,
    pub command: Vec<Bytes>,
}
```

### `Message`

```rust
pub struct Message {
    pub channel: Bytes,
    pub data: Bytes,
    pub pattern: Option<Bytes>,
}
```

### `SimResult`

```rust
pub struct SimResult {
    pub element: Bytes,
    pub distance: f32,
}
```

## Pipeline builder

`Pipeline` methods mirror the async `Client` API. The builder is chainable and defers RESP3 framing until `execute_pipeline` is called (`Pipeline::with_capacity`, `len`, `is_empty`, `clear`, and `push_cmd` are also available when building batches in loops).

| Method | Notes |
|--------|-------|
| `get(key)` | |
| `set(key, value)` | |
| `set_ex(key, value, seconds)` | |
| `set_px(key, value, millis)` | |
| `set_nx(key, value)` | |
| `getdel(key)` | |
| `getset(key, value)` | |
| `append(key, value)` | |
| `strlen(key)` | |
| `incr(key)` | |
| `decr(key)` | |
| `incrby(key, delta)` | |
| `decrby(key, delta)` | |
| `incr_by_float(key, delta)` | |
| `mget(&[key, ...])` | |
| `mset(&[(key, value), ...])` | |
| `del(&[key, ...])` | |
| `unlink(&[key, ...])` | |
| `exists(&[key, ...])` | |
| `expire(key, seconds)` | |
| `pexpire(key, millis)` | |
| `ttl(key)` | |
| `pttl(key)` | |
| `persist(key)` | |
| `key_type(key)` | |
| `keys(pattern)` | |
| `rename(key, newkey)` | |
| `copy(source, destination, replace)` | |
| `touch(&[key, ...])` | |
| `lpush(key, &[value, ...])` | |
| `rpush(key, &[value, ...])` | |
| `lpop(key)` | |
| `rpop(key)` | |
| `llen(key)` | |
| `lrange(key, start, stop)` | |
| `lindex(key, index)` | |
| `ltrim(key, start, stop)` | |
| `hget(key, field)` | |
| `hgetall(key)` | |
| `hset(key, &[(field, value), ...])` | |
| `hdel(key, &[field, ...])` | |
| `hexists(key, field)` | |
| `hlen(key)` | |
| `hkeys(key)` | |
| `hvals(key)` | |
| `hincrby(key, field, delta)` | |
| `hincrbyfloat(key, field, delta)` | |
| `hmget(key, &[field, ...])` | |
| `sadd(key, &[member, ...])` | |
| `srem(key, &[member, ...])` | |
| `smembers(key)` | |
| `sismember(key, member)` | |
| `scard(key)` | |
| `smove(src, dst, member)` | |
| `zadd(key, &[(score, member), ...])` | |
| `zrem(key, &[member, ...])` | |
| `zcard(key)` | |
| `zscore(key, member)` | |
| `zrank(key, member)` | |
| `zrevrank(key, member)` | |
| `zrange(key, start, stop)` | |
| `zrevrange(key, start, stop)` | |
| `zcount(key, min, max)` | |
| `zincrby(key, increment, member)` | |
| `ping()` | |
| `echo(message)` | |
| `dbsize()` | |
| `info(section)` | |
| `lastsave()` | |
| `publish(channel, message)` | |
| `send(&[arg, ...])` | Raw escape hatch (chainable) |
| `push_cmd(&[arg, ...])` | Raw escape hatch (in-place `&mut self`) |

## Errors

`ClientError` is `#[non_exhaustive]` and has the following variants:

| Variant | Meaning |
|---------|---------|
| `Io` | TCP or TLS I/O failure |
| `Protocol` | Unexpected RESP3 frame shape |
| `Server` | Server error reply (`WRONGTYPE`, `NOAUTH`, etc.) |
| `Disconnected` | Server closed the connection or client disconnected |
| `AuthFailed` | `AUTH` rejected the credentials |
| `Timeout` | Connect, write, per-frame read, or pool acquire timed out (5s, 30s, 10s, and 5s defaults) |
| `ResponseTooLarge` | Reply exceeded the read buffer limit (64 MiB default) |
| `InvalidArgument` | Invalid command argument passed by the caller |

## TLS

TLS is enabled by default via the `tls` feature:

```toml
[dependencies]
ember-client = { version = "0.4.10", features = ["tls"] }
```

```rust
use ember_client::{Client, TlsClientConfig};

let tls = TlsClientConfig::new().prepare()?; // caches native root certs across connections
let mut client = Client::connect_tls("my-ember-host", 6381, &tls).await?;
```

## Related crates

| Crate | Description |
|-------|-------------|
| [emberkv-core](https://github.com/kacy/ember/blob/main/crates/ember-core/README.md) | Storage engine, keyspace, sharding |
| [ember-protocol](https://github.com/kacy/ember/blob/main/crates/ember-protocol/README.md) | RESP3 parsing and command dispatch |
| [ember-persistence](https://github.com/kacy/ember/blob/main/crates/ember-persistence/README.md) | AOF, snapshots, and crash recovery |
| [ember-server](https://github.com/kacy/ember/blob/main/crates/ember-server/README.md) | TCP server and connection handling |
| [ember-cluster](https://github.com/kacy/ember/blob/main/crates/ember-cluster/README.md) | Distributed coordination |
| [emberkv-cli](https://github.com/kacy/ember/blob/main/crates/ember-cli/README.md) | Interactive CLI client (REPL, `doctor`, cluster subcommands, benchmark) |
