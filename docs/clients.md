# Client integration guide

Ember supports two ways to connect:

1. Any standard Redis client (RESP3 or RESP2) on port `6379` by default, with no code changes.
2. Official Ember clients: typed gRPC SDKs for Go, Python, and TypeScript (port `6380` by default when `ember-server` is compiled with `--features grpc`), plus an async Rust RESP3 client (`ember-client`).

## Quick rules

- Reuse a shared client or connection pool; connecting per request adds handshake overhead and can exhaust ephemeral ports.
- When `--requirepass` or `--aclfile` is enabled, configure credentials on the client so it authenticates automatically on connect.
- Connect TLS clients to `--tls-port` for RESP or `--grpc-port` for gRPC (gRPC switches to TLS automatically whenever `--tls-port` is configured).
- In cluster mode, use a cluster-aware Redis client that follows `MOVED` and `ASK` redirects.

## Official Ember clients

### Rust (`ember-client`, RESP3)

`ember-client` is an async RESP3 Rust client with connection pooling (`Pool`, `PoolConfig`, `PooledClient`, `PoolStatus`), pipelining, pub/sub, TLS, and optional `vector` commands. See [crates/ember-client/README.md](../crates/ember-client/README.md) for the full API.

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
    client.set("hello", "world").await?;
    if let Some(val) = client.get("hello").await? {
        println!("{}", String::from_utf8_lossy(&val));
    }
    Ok(())
}
```

### Go (`ember-go`, gRPC)

`ember-go` implements all 130 gRPC RPCs, bidirectional streaming `Pipeline`, typed errors (`*ember.Error` with sentinel values such as `ErrWrongType`, `ErrAuth`, `ErrPermissionDenied`, and `ErrOutOfMemory`, compatible with `errors.Is`, `errors.As`, and `grpc/status.FromError`), and lock-free round-robin channel pooling via `ember.DialPool`. It requires `ember-server` built with `--features grpc` (port `6380` by default). See [clients/ember-go/README.md](../clients/ember-go/README.md) for full examples.

```bash
go get github.com/kacy/ember-go
```

```go
package main

import (
	"context"
	"fmt"
	"log"

	ember "github.com/kacy/ember-go"
)

func main() {
	client, err := ember.Dial("localhost:6380")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	if _, err := client.Set(ctx, "hello", []byte("world")); err != nil {
		log.Fatal(err)
	}
	val, err := client.Get(ctx, "hello")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(val))
}
```

Pass `ember.WithPassword("secret")`, `ember.WithUsername("alice")`, and `ember.WithTLS(&tls.Config{})` for authentication and TLS. For high-concurrency callers, `ember.DialPool("localhost:6380", 4, ...)` spreads requests across `N` independent gRPC channels.

### Python (`ember-py`, gRPC)

`ember-py` implements all 130 gRPC RPCs, bidirectional streaming `Pipeline`, typed `EmberError` subclasses (`WrongTypeError`, `AuthError`, `AclError`, `OutOfMemoryError`, `InvalidArgumentError`, `UnavailableError`, `TimeoutError`), and thread-safe round-robin channel pooling via `EmberPool`. See [clients/ember-py/README.md](../clients/ember-py/README.md) for full examples.

```bash
pip install ember-py
```

```python
from ember import EmberClient

with EmberClient("localhost:6380") as client:
    client.set("hello", b"world")
    print(client.get("hello"))  # b"world"
```

Pass `password="secret"`, `username="alice"`, and `tls=True` (or `root_certificates=...`) for authenticated or TLS-enabled servers. Use `EmberPool("localhost:6380", size=4, ...)` to fan multi-threaded traffic across multiple gRPC channels.

### TypeScript and Node.js (`emberdb`, gRPC)

`ember-ts` is published on npm as `emberdb` and implements all 130 gRPC RPCs, bidirectional streaming `Pipeline`, typed `EmberError` subclasses (`WrongTypeError`, `AuthError`, `AclError`, `OutOfMemoryError`, `InvalidArgumentError`, `UnavailableError`, `TimeoutError`), and round-robin channel pooling via `EmberPool`. See [clients/ember-ts/README.md](../clients/ember-ts/README.md) for full examples.

```bash
npm install emberdb
```

```ts
import { EmberClient } from 'emberdb';

const client = new EmberClient('localhost:6380');
await client.set('hello', 'world');
const val = await client.get('hello');
console.log(val?.toString()); // "world"
client.close();
```

Pass `{ password: 'secret', username: 'alice', tls: true }` (or `rootCerts` with a PEM `Buffer`) for auth and TLS. Use `new EmberPool('localhost:6380', { size: 4, ... })` to distribute concurrent calls across multiple gRPC channels.

## Redis clients (RESP3 and RESP2)

Any standard Redis library works against Ember's RESP port (`6379`).

### Node.js (`ioredis` and `node-redis`)

```javascript
import Redis from 'ioredis';

const client = new Redis({
  host: '127.0.0.1',
  port: 6379,
});

await client.set('hello', 'world');
console.log(await client.get('hello')); // "world"
```

```javascript
import { createClient } from 'redis';

const client = createClient({
  socket: {
    host: '127.0.0.1',
    port: 6379,
  },
});

await client.connect();
await client.set('hello', 'world');
console.log(await client.get('hello')); // "world"
```

### Python (`redis-py`)

```python
import redis

r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
r.set("hello", "world")
print(r.get("hello"))  # "world"
```

Async usage:

```python
import redis.asyncio as redis

async def main():
    r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
    await r.set("hello", "world")
    print(await r.get("hello"))
```

### Go (`go-redis`)

```go
package main

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

func main() {
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:6379",
	})

	if err := rdb.Set(ctx, "hello", "world", 0).Err(); err != nil {
		panic(err)
	}
	val, err := rdb.Get(ctx, "hello").Result()
	if err != nil {
		panic(err)
	}
	fmt.Println(val) // world
}
```

### Ruby (`redis-rb`)

```ruby
require "redis"

redis = Redis.new(host: "127.0.0.1", port: 6379)
redis.set("hello", "world")
puts redis.get("hello") # "world"
```

### Java (`Jedis`)

```java
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

JedisPool pool = new JedisPool(new JedisPoolConfig(), "127.0.0.1", 6379);

try (Jedis jedis = pool.getResource()) {
    jedis.set("hello", "world");
    System.out.println(jedis.get("hello"));
}
```

### C# (`StackExchange.Redis`)

```csharp
using StackExchange.Redis;

var mux = await ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379");
var db = mux.GetDatabase();

await db.StringSetAsync("hello", "world");
Console.WriteLine(await db.StringGetAsync("hello")); // world
```

Share one `ConnectionMultiplexer` per application; creating a new one per request stalls throughput.

## TLS

Ember serves RESP over TLS on `--tls-port`. Pick a port that does not collide with the default gRPC port (`6380` in `grpc` builds), such as `6381`, or disable gRPC with `--no-grpc`:

```bash
ember-server \
  --tls-port 6381 \
  --tls-cert-file server.crt \
  --tls-key-file server.key
```

When `--tls-port` is configured, the gRPC listener on port `6380` serves TLS automatically using the same certificate, key, and CA settings.

### `ioredis` over TLS

```javascript
import Redis from 'ioredis';
import { readFileSync } from 'fs';

const client = new Redis({
  host: '127.0.0.1',
  port: 6381,
  tls: {
    ca: readFileSync('ca.crt'),
    rejectUnauthorized: true,
  },
});
```

### `redis-py` over TLS

```python
import redis

r = redis.Redis(
    host="127.0.0.1",
    port=6381,
    ssl=True,
    ssl_ca_certs="ca.crt",
    decode_responses=True,
)
```

For mTLS, start Ember with `--tls-ca-cert-file ca.crt` (`--tls-auth-clients` defaults to `auto`, which enables client certificate verification whenever a CA file is set), then configure the client certificate and private key in your client library.

## Authentication

When `--requirepass` is set, configure the password in your client so it sends `AUTH` on connect:

```javascript
// ioredis
const client = new Redis({
  host: '127.0.0.1',
  port: 6379,
  password: 'secret',
});

// node-redis
const client = createClient({
  socket: { host: '127.0.0.1', port: 6379 },
  password: 'secret',
});
```

```python
r = redis.Redis(
    host="127.0.0.1",
    port=6379,
    password="secret",
    decode_responses=True,
)
```

```go
rdb := redis.NewClient(&redis.Options{
	Addr:     "127.0.0.1:6379",
	Password: "secret",
})
```

When using ACL users loaded via `--aclfile` (or persisted with `ACL SAVE`) or created with `ACL SETUSER`, pass both `username` and `password` in your client configuration.

## Cluster mode

In cluster mode, use a Redis client that supports cluster slot routing and follows `MOVED` and `ASK` redirects automatically, such as `ioredis` Cluster, `go-redis` `ClusterClient`, or `redis-py` `RedisCluster`.

## `redis-cli` and `ember-cli`

Standard `redis-cli` connects directly to Ember:

```bash
redis-cli -h 127.0.0.1 -p 6379
redis-cli -h 127.0.0.1 -p 6379 -a secret
redis-cli -h 127.0.0.1 -p 6381 --tls --cacert ca.crt
```

`ember-cli` adds dynamic `COMMAND_TABLE`-driven tab completion, syntax highlighting, inline help, `doctor` health checks, cluster subcommands, and a built-in benchmark tool:

```bash
ember-cli
ember-cli -a secret
ember-cli doctor
ember-cli -p 6381 --tls --tls-ca-cert ca.crt PING
ember-cli cluster info
ember-cli cluster nodes
```

## Troubleshooting

If a client connects but commands fail, check these four items first:

1. Wrong port: plaintext RESP (`6379`), gRPC (`6380`), and TLS RESP (`--tls-port`, such as `6381`) listen on separate ports.
2. Auth mismatch: `NOAUTH` means the server requires `AUTH` and the client sent no credentials.
3. Cluster-unaware client: `MOVED` replies mean the client needs cluster mode enabled.
4. Certificate trust errors: common when testing TLS with self-signed certificates.

See [troubleshooting.md](troubleshooting.md) and [migration-from-redis.md](migration-from-redis.md) for more detail.
