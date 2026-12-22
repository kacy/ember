# ember-go

Go gRPC client for [Ember](https://github.com/kacy/ember), implementing all 130 RPCs in `proto/ember/v1/ember.proto` along with the bidirectional streaming `Pipeline`.

## Installation

```bash
go get github.com/kacy/ember-go
```

## Quick start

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

	if _, err := client.Set(ctx, "greeting", []byte("hello world")); err != nil {
		log.Fatal(err)
	}
	value, err := client.Get(ctx, "greeting")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(value)) // hello world
}
```

## Pipelining

Batch multiple commands over one bidirectional gRPC `Pipeline` stream using typed command handles:

```go
pipe := client.Pipeline()
setCmd := pipe.Set("greeting", []byte("hello"))
getCmd := pipe.Get("greeting")
incrCmd := pipe.Incr("visits")

if err := pipe.Exec(ctx); err != nil {
	log.Fatal(err)
}
fmt.Println(setCmd.Val(), string(getCmd.Val()), incrCmd.Val())
```

Call `pipe.Do(&pb.PipelineRequest{...})` to queue any raw `PipelineRequest`. Per-command server failures (such as `WRONGTYPE`) are stored as `*PipelineError` on the failing command handle while other handles in the batch still receive their results. `*PipelineError` also supports `errors.Is` for `ErrWrongType`, `ErrOutOfMemory`, and `ErrInvalidArgument`.

## Authentication

Pass `WithPassword` to authenticate on every request:

```go
client, err := ember.Dial("localhost:6380", ember.WithPassword("secret"))
```

The password is sent in the gRPC `authorization` metadata header on each call. To authenticate as an ACL user, add `ember.WithUsername("alice")`.

## TLS

When a server has `tls-port` set, gRPC listens over TLS only. Pass `WithTLS` with a `*tls.Config` (a `nil` `RootCAs` trusts the system CA bundle):

```go
client, err := ember.Dial("localhost:6380", ember.WithTLS(&tls.Config{}))
```

## Typed errors

RPC errors are wrapped in `*ember.Error` with sentinel classification (`ErrWrongType`, `ErrAuth`, `ErrPermissionDenied`, `ErrOutOfMemory`, `ErrInvalidArgument`, `ErrUnavailable`, `ErrTimeout`) and stay compatible with `google.golang.org/grpc/status.FromError`:

```go
_, err := client.LPush(ctx, "string-key", []byte("val"))
switch {
case errors.Is(err, ember.ErrWrongType):
	// key holds a different data type
case errors.Is(err, ember.ErrOutOfMemory):
	// server hit maxmemory
case errors.Is(err, ember.ErrAuth), errors.Is(err, ember.ErrPermissionDenied):
	// authentication or ACL rejection
}

var emberErr *ember.Error
if errors.As(err, &emberErr) {
	fmt.Println(emberErr.Code, emberErr.Message)
}
```

## Connection pooling

Use `DialPool` to spread concurrent calls across `N` independent gRPC channels with lock-free atomic round-robin selection:

```go
pool, err := ember.DialPool("localhost:6380", 4, ember.WithPassword("secret"))
if err != nil {
	log.Fatal(err)
}
defer pool.Close()

val, err := pool.Client().Get(ctx, "greeting")
```

`pool.Client()` returns the next `*Client` in round-robin order, `pool.Len()` returns the number of channels, and `pool.Close()` closes every channel in the pool.

## API reference

All 130 gRPC RPCs are grouped by command category across `strings.go`, `keys.go`, `lists.go`, `hashes.go`, `sets.go`, `zsets.go`, `vectors.go`, `pubsub.go`, `server.go`, and `pipeline.go`.

### Strings and bitmaps

```go
Get(ctx, key) ([]byte, error)
Set(ctx, key, value, ...SetOption) (bool, error) // WithEX, WithPX, WithNX, WithXX
MGet(ctx, keys...) ([][]byte, error)
MSet(ctx, pairs) error
Getset(ctx, key, value) ([]byte, error)
Msetnx(ctx, pairs) (bool, error)
Incr(ctx, key) (int64, error)
IncrBy(ctx, key, delta) (int64, error)
Decr(ctx, key) (int64, error)
DecrBy(ctx, key, delta) (int64, error)
IncrByFloat(ctx, key, delta) (float64, error)
Append(ctx, key, value) (int64, error)
Strlen(ctx, key) (int64, error)
GetDel(ctx, key) ([]byte, error)
GetEx(ctx, key, ...GetExOption) ([]byte, error)  // WithGetExEX, WithGetExPX, WithGetExPersist
GetRange(ctx, key, start, end) ([]byte, error)
SetRange(ctx, key, offset, value) (int64, error)
Getbit(ctx, key, offset) (int64, error)
Setbit(ctx, key, offset, value) (int64, error)
Bitcount(ctx, key, start, end, unit, hasRange) (int64, error)
Bitpos(ctx, key, bit, start, end, unit, hasRange) (int64, error)
Bitop(ctx, op, dest, keys) (int64, error)
```

### Keys

```go
Del(ctx, keys...) (int64, error)
Unlink(ctx, keys...) (int64, error)
Exists(ctx, keys...) (int64, error)
Expire(ctx, key, seconds) (bool, error)
PExpire(ctx, key, millis) (bool, error)
Persist(ctx, key) (bool, error)
TTL(ctx, key) (int64, error)
PTTL(ctx, key) (int64, error)
Expiretime(ctx, key) (int64, error)
Pexpiretime(ctx, key) (int64, error)
Expireat(ctx, key, timestamp) (bool, error)
Pexpireat(ctx, key, timestampMs) (bool, error)
Type(ctx, key) (string, error)
Keys(ctx, pattern) ([]string, error)
Rename(ctx, key, newKey) error
Scan(ctx, cursor, ...ScanOption) (*ScanPage, error) // WithScanPattern, WithScanCount
Copy(ctx, source, destination, replace) (bool, error)
RandomKey(ctx) (*string, error)
Touch(ctx, keys...) (int64, error)
```

### Lists

```go
LPush(ctx, key, values...) (int64, error)
RPush(ctx, key, values...) (int64, error)
LPop(ctx, key) ([]byte, error)
RPop(ctx, key) ([]byte, error)
LRange(ctx, key, start, stop) ([][]byte, error)
LLen(ctx, key) (int64, error)
LIndex(ctx, key, index) ([]byte, error)
LSet(ctx, key, index, value) error
LTrim(ctx, key, start, stop) error
LInsert(ctx, key, before, pivot, value) (int64, error)
LRem(ctx, key, count, value) (int64, error)
LPos(ctx, key, value, count) (*int64, error)
LMove(ctx, source, destination, srcLeft, dstLeft) ([]byte, error)
Lmpop(ctx, left, count, keys...) (*LmpopResult, error)
```

### Hashes

```go
HSet(ctx, key, fields) (int64, error)
HGet(ctx, key, field) ([]byte, error)
HGetAll(ctx, key) (map[string][]byte, error)
HDel(ctx, key, fields...) (int64, error)
HExists(ctx, key, field) (bool, error)
HLen(ctx, key) (int64, error)
HIncrBy(ctx, key, field, delta) (int64, error)
HKeys(ctx, key) ([]string, error)
HVals(ctx, key) ([][]byte, error)
HMGet(ctx, key, fields...) ([][]byte, error)
HScan(ctx, key, cursor, ...ScanOption) (*HScanPage, error)
Hrandfield(ctx, key, count, withValues) ([][]byte, error)
```

### Sets

```go
SAdd(ctx, key, members...) (int64, error)
SRem(ctx, key, members...) (int64, error)
SMembers(ctx, key) ([]string, error)
SIsMember(ctx, key, member) (bool, error)
SCard(ctx, key) (int64, error)
SUnion(ctx, keys...) ([]string, error)
SInter(ctx, keys...) ([]string, error)
SDiff(ctx, keys...) ([]string, error)
SUnionStore(ctx, destination, keys...) (int64, error)
SInterStore(ctx, destination, keys...) (int64, error)
SDiffStore(ctx, destination, keys...) (int64, error)
SRandMember(ctx, key, count) ([]string, error)
SPop(ctx, key, count) ([]string, error)
SMisMember(ctx, key, members...) ([]bool, error)
SScan(ctx, key, cursor, ...ScanOption) (*SScanPage, error)
Smove(ctx, source, destination, member) (bool, error)
Sintercard(ctx, limit, keys...) (int64, error)
```

### Sorted sets

```go
ZAdd(ctx, key, members...) (int64, error)
ZAddWithOptions(ctx, key, members, ...ZAddOption) (int64, error)
ZRem(ctx, key, members...) (int64, error)
ZScore(ctx, key, member) (*float64, error)
ZRank(ctx, key, member) (*int64, error)
ZRevRank(ctx, key, member) (*int64, error)
ZCard(ctx, key) (int64, error)
ZRange(ctx, key, start, stop, withScores) ([]ScoreMember, error)
ZRevRange(ctx, key, start, stop, withScores) ([]ScoreMember, error)
ZCount(ctx, key, min, max) (int64, error)
ZIncrBy(ctx, key, delta, member) (float64, error)
ZRangeByScore(ctx, key, min, max, ...ZRangeByScoreOption) ([]ScoreMember, error)
ZRevRangeByScore(ctx, key, max, min, ...ZRangeByScoreOption) ([]ScoreMember, error)
ZPopMin(ctx, key, count) ([]ScoreMember, error)
ZPopMax(ctx, key, count) ([]ScoreMember, error)
ZDiff(ctx, withScores, keys...) ([]ScoreMember, error)
ZInter(ctx, withScores, keys...) ([]ScoreMember, error)
ZUnion(ctx, withScores, keys...) ([]ScoreMember, error)
ZScan(ctx, key, cursor, ...ScanOption) (*ZScanPage, error)
Zmpop(ctx, min, count, keys...) (*ZmpopResult, error)
Zrandmember(ctx, key, count, withScores) ([][]byte, error)
```

### Vectors

```go
VAdd(ctx, key, element, vector, ...VAddOption) (bool, error)
VAddBatch(ctx, key, entries, ...VAddOption) (int64, error)
VSim(ctx, key, query, count, ...VSimOption) ([]VSimResult, error)
VRem(ctx, key, element) (bool, error)
VGet(ctx, key, element) (*VGetResult, error)
VCard(ctx, key) (int64, error)
VDim(ctx, key) (int64, error)
VInfo(ctx, key) (*VInfoResult, error)
```

Vector index options: `WithMetric`, `WithQuantization`, `WithConnectivity`, `WithEfConstruction`. Query option: `WithEfSearch`.

### Pub/sub

```go
Publish(ctx, channel, message) (int64, error)
Subscribe(ctx, channels, patterns) (*Subscription, error)
PubSubChannels(ctx, pattern) ([]string, error)
PubSubNumSub(ctx, channels...) (map[string]int64, error)
PubSubNumPat(ctx) (int64, error)
```

### Server and slowlog

```go
Ping(ctx) (string, error)
PingMessage(ctx, message) (string, error)
Echo(ctx, message) (string, error)
FlushDB(ctx) error
FlushDBAsync(ctx) error
DBSize(ctx) (int64, error)
Info(ctx, section) (string, error)
BgSave(ctx) (string, error)
BgRewriteAof(ctx) (string, error)
Time(ctx) (ServerTime, error)
LastSave(ctx) (int64, error)
SlowLogGet(ctx, count) ([]SlowLogEntry, error)
SlowLogLen(ctx) (int64, error)
SlowLogReset(ctx) error
```

## Development

Run unit tests:

```bash
go test -v -race ./...
```

Run live-server integration tests against a running `ember-server --grpc-port 6380`:

```bash
EMBER_TEST_ADDR=127.0.0.1:6380 go test -v -race ./...
```

Regenerate protobuf stubs after editing `proto/ember/v1/ember.proto`:

```bash
make proto-gen
```
