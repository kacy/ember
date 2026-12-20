# ember-go

Go gRPC client for the [ember](https://github.com/kacy/ember) cache server.

## installation

```bash
go get github.com/kacy/ember-go
```

## quickstart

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

	client.Set(ctx, "greeting", []byte("hello world"))
	value, _ := client.Get(ctx, "greeting")
	fmt.Println(string(value)) // hello world
}
```

## authentication

Use `WithPassword` to authenticate on every request:

```go
client, err := ember.Dial("localhost:6380", ember.WithPassword("secret"))
```

The password is sent as gRPC metadata (`authorization` header) on each RPC call. To log in as an ACL user, add `ember.WithUsername("alice")`.

## tls

A server with `tls-port` set serves gRPC over TLS only. Use `WithTLS` with a `*tls.Config` (a nil `RootCAs` trusts the system CAs):

```go
client, err := ember.Dial("localhost:6380", ember.WithTLS(&tls.Config{}))
```

## API reference

### strings

```go
Get(ctx, key) ([]byte, error)
Set(ctx, key, value, ...SetOption) (bool, error)
Getset(ctx, key, value) ([]byte, error)
Msetnx(ctx, pairs) (bool, error)         // pairs: map[string][]byte
Incr(ctx, key) (int64, error)
IncrBy(ctx, key, delta) (int64, error)
Decr(ctx, key) (int64, error)
```

Set options: `WithEX(seconds)`, `WithPX(millis)`, `WithNX()`, `WithXX()`.

### keys

```go
Del(ctx, keys...) (int64, error)
Unlink(ctx, keys...) (int64, error)
Exists(ctx, keys...) (int64, error)
Expire(ctx, key, seconds) (bool, error)
TTL(ctx, key) (int64, error)
Expiretime(ctx, key) (int64, error)
Pexpiretime(ctx, key) (int64, error)
Expireat(ctx, key, timestamp) (bool, error)
Pexpireat(ctx, key, timestampMs) (bool, error)
```

### bitmaps

```go
Getbit(ctx, key, offset) (int64, error)
Setbit(ctx, key, offset, value) (int64, error)
Bitcount(ctx, key, start, end, unit, hasRange) (int64, error)
Bitpos(ctx, key, bit, start, end, unit, hasRange) (int64, error)
Bitop(ctx, op, dest, keys) (int64, error) // op: "AND", "OR", "XOR", or "NOT"
```

### lists

```go
LPush(ctx, key, values...) (int64, error)
RPush(ctx, key, values...) (int64, error)
LPop(ctx, key) ([]byte, error)
RPop(ctx, key) ([]byte, error)
LRange(ctx, key, start, stop) ([][]byte, error)
LLen(ctx, key) (int64, error)
Lmpop(ctx, left, count, keys...) (*LmpopResult, error)
```

### hashes

```go
HSet(ctx, key, fields) (int64, error)    // fields: map[string][]byte
HGet(ctx, key, field) ([]byte, error)
HGetAll(ctx, key) (map[string][]byte, error)
HDel(ctx, key, fields...) (int64, error)
Hrandfield(ctx, key, count, withValues) ([][]byte, error)
```

### sets

```go
SAdd(ctx, key, members...) (int64, error)
SMembers(ctx, key) ([]string, error)
SCard(ctx, key) (int64, error)
Smove(ctx, source, destination, member) (bool, error)
Sintercard(ctx, limit, keys...) (int64, error)
```

### sorted sets

```go
ZAdd(ctx, key, members...) (int64, error) // members: ScoreMember{Member, Score}
ZRange(ctx, key, start, stop, withScores) ([]ScoreMember, error)
Zmpop(ctx, min, count, keys...) (*ZmpopResult, error)
Zrandmember(ctx, key, count, withScores) ([][]byte, error)
```

### vectors

```go
VAdd(ctx, key, element, vector, ...VAddOption) (bool, error)
VSim(ctx, key, query, count, ...VSimOption) ([]VSimResult, error)
```

Vector options: `WithMetric(metric)`, `WithConnectivity(m)`, `WithEfConstruction(ef)`.
Query options: `WithEfSearch(ef)`.

Vectors are passed as `[]float32` over gRPC without string parsing overhead.

### pub/sub

```go
Publish(ctx, channel, message) (int64, error)
Subscribe(ctx, channels, patterns) (*Subscription, error)
PubSubChannels(ctx, pattern) ([]string, error)
PubSubNumSub(ctx, channels...) (map[string]int64, error)
```

Read events from `sub.C` and check `sub.Err()` after `sub.C` closes (`nil` on clean EOF or context cancellation):

```go
sub, err := client.Subscribe(ctx, []string{"news"}, nil)
if err != nil {
	log.Fatal(err)
}
for evt := range sub.C {
	fmt.Printf("%s: %s\n", evt.Channel, evt.Data)
}
if err := sub.Err(); err != nil {
	log.Printf("stream error: %v", err)
}
```

### server

```go
Ping(ctx) (string, error)
Echo(ctx, message) (string, error)
FlushDB(ctx) error
DBSize(ctx) (int64, error)
BgSave(ctx) (string, error)
BgRewriteAof(ctx) (string, error)
```

### slowlog

```go
SlowLogGet(ctx, count) ([]SlowLogEntry, error)
SlowLogLen(ctx) (int64, error)
SlowLogReset(ctx) error
```

## context and error handling

Every method takes a `context.Context` as its first argument for timeouts and cancellation:

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

value, err := client.Get(ctx, "key")
if err != nil {
	log.Printf("get failed: %v", err)
}
```

Errors are standard gRPC status errors; use `google.golang.org/grpc/status` to inspect error codes.

## connection details

The gRPC server runs on port **6380** by default (separate from the RESP3 port 6379). Connections use plaintext by default; enable TLS with `WithTLS`.

## development

Regenerate protobuf stubs after changing `proto/ember/v1/ember.proto` (requires `protoc`, `protoc-gen-go`, and `protoc-gen-go-grpc`):

```bash
make proto-gen
```

Run tests:

```bash
make test
```
