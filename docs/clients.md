# client integration guide

ember supports two client paths:

1. **any standard Redis client (RESP3/RESP2)** on port `6379` by default, with no code changes required.
2. **official ember clients**: typed gRPC SDKs for Go, Python, and TypeScript (port `6380` by default when `ember-server` is compiled with `--features grpc`), plus an async Rust RESP3 client (`ember-client`).

## quick rules

- reuse a shared client or connection pool rather than connecting per request
- when `--requirepass` or `--aclfile` is enabled, configure credentials on the client so it authenticates automatically
- connect TLS clients to `--tls-port` (for RESP) or `--grpc-port` (for gRPC, which switches to TLS automatically when `--tls-port` is configured)
- in cluster mode, use a cluster-aware Redis client that handles `MOVED` and `ASK` redirects

## official ember clients

### rust (`ember-client`, RESP3)

`ember-client` is an async RESP3 Rust client with connection pooling (`Pool`), pipelining, pub/sub, TLS, and optional `vector` commands. see [crates/ember-client/README.md](../crates/ember-client/README.md) for the full API.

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

### go (`ember-go`, gRPC)

see [clients/ember-go/README.md](../clients/ember-go/README.md). implements all 130 gRPC RPCs including bidirectional streaming `Pipeline`; requires `ember-server` built with `--features grpc` (listens on port `6380` by default).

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
	if err := client.Set(ctx, "hello", []byte("world")); err != nil {
		log.Fatal(err)
	}
	val, err := client.Get(ctx, "hello")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(val))
}
```

for authentication and TLS, pass `ember.WithPassword("secret")`, `ember.WithUsername("alice")`, and `ember.WithTLS(&tls.Config{})`.

### python (`ember-py`, gRPC)

see [clients/ember-py/README.md](../clients/ember-py/README.md). implements all 130 gRPC RPCs including bidirectional streaming `Pipeline`.

```bash
pip install ember-py
```

```python
from ember import EmberClient

with EmberClient("localhost:6380") as client:
    client.set("hello", b"world")
    print(client.get("hello"))  # b"world"
```

pass `password="secret"`, `username="alice"`, and `tls=True` (or `root_certificates=...`) for authenticated or TLS-enabled servers.

### typescript / node.js (`emberdb`, gRPC)

see [clients/ember-ts/README.md](../clients/ember-ts/README.md). implements all 130 gRPC RPCs including bidirectional streaming `Pipeline`; the npm package is published as `emberdb`.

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

pass `{ password: 'secret', username: 'alice', tls: true }` (or `rootCerts` with a PEM `Buffer`) for auth and TLS.

## redis clients (RESP3 / RESP2)

any standard Redis library works against ember's RESP port (`6379`).

### node.js (`ioredis` and `node-redis`)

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

### python (`redis-py`)

```python
import redis

r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
r.set("hello", "world")
print(r.get("hello"))  # "world"
```

async usage:

```python
import redis.asyncio as redis

async def main():
    r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
    await r.set("hello", "world")
    print(await r.get("hello"))
```

### go (`go-redis`)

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

### ruby (`redis-rb`)

```ruby
require "redis"

redis = Redis.new(host: "127.0.0.1", port: 6379)
redis.set("hello", "world")
puts redis.get("hello") # "world"
```

### java (`jedis`)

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

### c# (`StackExchange.Redis`)

```csharp
using StackExchange.Redis;

var mux = await ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379");
var db = mux.GetDatabase();

await db.StringSetAsync("hello", "world");
Console.WriteLine(await db.StringGetAsync("hello")); // world
```

keep one shared `ConnectionMultiplexer` per application rather than creating one per request.

## tls

ember serves RESP over TLS on `--tls-port`. choose a port that does not collide with the default gRPC port (`6380` in `grpc` builds), such as `6381` (or disable gRPC with `--no-grpc`):

```bash
ember-server \
  --tls-port 6381 \
  --tls-cert-file server.crt \
  --tls-key-file server.key
```

when `--tls-port` is set, the gRPC listener on port `6380` automatically serves TLS using the same certificate, key, and CA settings.

### ioredis over tls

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

### redis-py over tls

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

for mTLS, start ember with `--tls-ca-cert-file ca.crt` (`--tls-auth-clients` defaults to `auto`, which enables client certificate verification whenever a CA file is set), then configure the client certificate and key in your client library.

## authentication

when `--requirepass` is set, configure the password in your client so it sends `AUTH` on connect:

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

when using ACL users loaded via `--aclfile` (or persisted with `ACL SAVE`) or created with `ACL SETUSER`, pass both `username` and `password` in your client config.

## cluster mode

in cluster mode, use a Redis client that supports cluster slot routing and follows `MOVED` and `ASK` redirects automatically (`ioredis` Cluster, `go-redis` ClusterClient, `redis-py` RedisCluster, etc.).

## redis-cli and ember-cli

standard `redis-cli` works directly against ember:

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

## troubleshooting

if a client connects but commands fail, check these first:

1. wrong port: plaintext RESP (`6379`), gRPC (`6380`), and TLS RESP (`--tls-port`, e.g. `6381`) use separate ports
2. auth mismatch: `NOAUTH` means the server requires `AUTH` and the client did not send credentials
3. cluster-unaware client: `MOVED` replies mean the client needs cluster mode enabled
4. certificate trust issues: common when testing TLS with self-signed certificates

see [troubleshooting.md](troubleshooting.md) and [migration-from-redis.md](migration-from-redis.md) for more detail.
