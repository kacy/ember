# emberdb

TypeScript gRPC client for [Ember](https://github.com/kacy/ember). The client covers all 130 RPCs in `proto/ember/v1/ember.proto`, connects on port `6380` by default, returns binary values as `Buffer`, exposes pub/sub streams as `AsyncIterable`, and supports bidirectional streaming `Pipeline`.

## Installation

```bash
npm install emberdb
```

## Quick start

```ts
import { EmberClient } from 'emberdb';

const client = new EmberClient('localhost:6380');

await client.set('greeting', 'hello');
const val = await client.get('greeting');
console.log(val?.toString()); // "hello"

await client.set('counter', '0');
await client.incr('counter');
console.log(await client.get('counter')); // <Buffer 31> ("1")

client.close();
```

## Pipelining

Batch multiple commands over one bidirectional gRPC `Pipeline` stream:

```ts
const [setOk, val, count] = await client
  .pipeline()
  .set('greeting', 'hello')
  .get('greeting')
  .incr('visits')
  .exec();
```

Call `.raw({ copy: { source: 'a', destination: 'b', replace: true } })` to queue any raw `PipelineRequest` command. Pass `exec({ throwOnError: false })` to receive `PipelineError` instances inline instead of rejecting on the first failed command.

## Authentication

```ts
const client = new EmberClient('localhost:6380', { password: 'secret' });
```

The password is sent in the `authorization` gRPC metadata header on every call. Pass `username` as well to authenticate as an ACL user.

## TLS

When a server has `tls-port` set, gRPC listens over TLS only. Set `tls: true` to trust the system CAs, or pass `rootCerts` with a PEM buffer for a custom CA:

```ts
import { readFileSync } from 'node:fs';

const client = new EmberClient('localhost:6380', { rootCerts: readFileSync('ca.crt') });
```

## Typed errors

gRPC errors are wrapped in `EmberError` subclasses (`WrongTypeError`, `AuthError`, `AclError`, `OutOfMemoryError`, `InvalidArgumentError`, `UnavailableError`, `TimeoutError`), preserving `kind`, `grpcCode`, `details`, and `cause`:

```ts
import { AclError, AuthError, EmberError, OutOfMemoryError, WrongTypeError } from 'emberdb';

try {
  await client.lPush('string-key', 'val');
} catch (err) {
  if (err instanceof WrongTypeError) {
    console.error('wrong key type:', err.details);
  } else if (err instanceof AuthError || err instanceof AclError || err instanceof OutOfMemoryError) {
    console.error('server rejected request:', err.kind, err.grpcCode);
  } else if (err instanceof EmberError) {
    console.error('ember error:', err.kind, err.details);
  }
}
```

## Connection pooling

Use `EmberPool` to distribute concurrent calls across `N` independent gRPC channels in round-robin order (default `size: 4`):

```ts
import { EmberPool } from 'emberdb';

const pool = new EmberPool('localhost:6380', { size: 4, password: 'secret' });
try {
  await pool.client().set('greeting', 'hello');
  const val = await pool.client().get('greeting');
  console.log(val?.toString());
} finally {
  pool.close();
}
```

`pool.size` returns the number of underlying channels, and `pool.close()` closes all of them.

## API reference

All unary methods return `Promise<T>` and reject with an `EmberError` on gRPC failures. Option and result types are exported from `emberdb` (see [src/types.ts](src/types.ts) for full definitions).

### Strings

| Method | Args | Returns |
|--------|------|---------|
| `get(key)` | `key: string` | `Buffer \| null` |
| `set(key, value, opts?)` | `key`, `value: Buffer \| string`, `SetOptions` | `boolean` |
| `del(...keys)` | `...string` | `number` |
| `mGet(keys)` | `string[]` | `(Buffer \| null)[]` |
| `mSet(entries)` | `Record<string, Buffer \| string>` | `void` |
| `getset(key, value)` | `key`, `value: Buffer \| string` | `Buffer \| null` |
| `msetnx(pairs)` | `Array<{ key: string; value: Buffer \| string }>` | `boolean` |
| `incr(key)` | `key: string` | `number` |
| `incrBy(key, delta)` | `key`, `delta: number` | `number` |
| `decrBy(key, delta)` | `key`, `delta: number` | `number` |
| `decr(key)` | `key: string` | `number` |
| `incrByFloat(key, delta)` | `key`, `delta: number` | `number` |
| `append(key, value)` | `key`, `value: Buffer \| string` | `number` |
| `strlen(key)` | `key: string` | `number` |
| `getDel(key)` | `key: string` | `Buffer \| null` |
| `getEx(key, opts?)` | `key`, `GetExOptions` | `Buffer \| null` |
| `getRange(key, start, end)` | `key`, `start`, `end: number` | `Buffer` |
| `setRange(key, offset, value)` | `key`, `offset: number`, `value: Buffer \| string` | `number` |

### Keys

| Method | Args | Returns |
|--------|------|---------|
| `exists(...keys)` | `...string` | `number` |
| `expire(key, seconds)` | `key`, `seconds: number` | `boolean` |
| `pExpire(key, ms)` | `key`, `ms: number` | `boolean` |
| `expireat(key, timestamp)` | `key`, `timestamp: number` (Unix seconds) | `boolean` |
| `pexpireat(key, timestampMs)` | `key`, `timestampMs: number` (Unix ms) | `boolean` |
| `persist(key)` | `key: string` | `boolean` |
| `ttl(key)` | `key: string` | `number` |
| `pTtl(key)` | `key: string` | `number` |
| `expiretime(key)` | `key: string` | `number` |
| `pexpiretime(key)` | `key: string` | `number` |
| `type(key)` | `key: string` | `string` |
| `keys(pattern)` | `pattern: string` | `string[]` |
| `rename(key, newKey)` | `key`, `newKey: string` | `void` |
| `scan(cursor, opts?)` | `cursor: number`, `ScanOptions` | `ScanPage` |
| `copy(src, dst, replace?)` | `src`, `dst: string`, `replace?: boolean` | `boolean` |
| `randomKey()` | (none) | `string \| null` |
| `touch(...keys)` | `...string` | `number` |
| `unlink(...keys)` | `...string` | `number` |

### Bitmaps

| Method | Args | Returns |
|--------|------|---------|
| `getbit(key, offset)` | `key: string`, `offset: number` | `number` |
| `setbit(key, offset, value)` | `key: string`, `offset: number`, `value: 0 \| 1` | `number` |
| `bitcount(key, range?)` | `key: string`, `BitRange` (`{ start, end, unit? }`) | `number` |
| `bitpos(key, bit, range?)` | `key: string`, `bit: 0 \| 1`, `BitRange` | `number` |
| `bitop(op, dest, keys)` | `op: 'AND' \| 'OR' \| 'XOR' \| 'NOT'`, `dest: string`, `keys: string[]` | `number` |

### Lists

| Method | Args | Returns |
|--------|------|---------|
| `lPush(key, ...values)` | `key`, `...Buffer \| string` | `number` |
| `rPush(key, ...values)` | `key`, `...Buffer \| string` | `number` |
| `lPop(key)` | `key: string` | `Buffer \| null` |
| `rPop(key)` | `key: string` | `Buffer \| null` |
| `lRange(key, start, stop)` | `key`, `start`, `stop: number` | `Buffer[]` |
| `lLen(key)` | `key: string` | `number` |
| `lIndex(key, index)` | `key`, `index: number` | `Buffer \| null` |
| `lSet(key, index, value)` | `key`, `index: number`, `value: Buffer \| string` | `void` |
| `lTrim(key, start, stop)` | `key`, `start`, `stop: number` | `void` |
| `lInsert(key, before, pivot, value)` | `key`, `before: boolean`, `pivot`, `value: Buffer \| string` | `number` |
| `lRem(key, count, value)` | `key`, `count: number`, `value: Buffer \| string` | `number` |
| `lPos(key, value, count?)` | `key`, `value: Buffer \| string`, `count?: number` | `number \| null` |
| `lMove(src, dst, srcLeft, dstLeft)` | `src`, `dst: string`, `srcLeft`, `dstLeft: boolean` | `Buffer \| null` |
| `lmpop(keys, left, count?)` | `keys: string[]`, `left: boolean`, `count?: number` | `{ key: string; elements: Buffer[] } \| null` |

### Hashes

| Method | Args | Returns |
|--------|------|---------|
| `hSet(key, fields)` | `key`, `Record<string, Buffer \| string>` | `number` |
| `hGet(key, field)` | `key`, `field: string` | `Buffer \| null` |
| `hGetAll(key)` | `key: string` | `Record<string, Buffer>` |
| `hDel(key, ...fields)` | `key`, `...string` | `number` |
| `hExists(key, field)` | `key`, `field: string` | `boolean` |
| `hLen(key)` | `key: string` | `number` |
| `hKeys(key)` | `key: string` | `string[]` |
| `hVals(key)` | `key: string` | `Buffer[]` |
| `hmGet(key, fields)` | `key`, `string[]` | `(Buffer \| null)[]` |
| `hIncrBy(key, field, delta)` | `key`, `field: string`, `delta: number` | `number` |
| `hScan(key, cursor, opts?)` | `key`, `cursor: number`, `ScanOptions` | `HScanPage` |
| `hrandfield(key, count?, withValues?)` | `key`, `count?: number`, `withValues?: boolean` | `Buffer[]` |

### Sets

| Method | Args | Returns |
|--------|------|---------|
| `sAdd(key, ...members)` | `key`, `...string` | `number` |
| `sRem(key, ...members)` | `key`, `...string` | `number` |
| `sMembers(key)` | `key: string` | `string[]` |
| `sIsMember(key, member)` | `key`, `member: string` | `boolean` |
| `sCard(key)` | `key: string` | `number` |
| `sUnion(...keys)` | `...string` | `string[]` |
| `sInter(...keys)` | `...string` | `string[]` |
| `sDiff(...keys)` | `...string` | `string[]` |
| `sUnionStore(dst, ...keys)` | `dst: string`, `...string` | `number` |
| `sInterStore(dst, ...keys)` | `dst: string`, `...string` | `number` |
| `sDiffStore(dst, ...keys)` | `dst: string`, `...string` | `number` |
| `sRandMember(key, count)` | `key`, `count: number` | `string[]` |
| `sPop(key, count)` | `key`, `count: number` | `string[]` |
| `sMisMember(key, ...members)` | `key`, `...string` | `boolean[]` |
| `sScan(key, cursor, opts?)` | `key`, `cursor: number`, `ScanOptions` | `SScanPage` |
| `smove(source, destination, member)` | `source`, `destination`, `member: string` | `boolean` |
| `sintercard(keys, limit?)` | `keys: string[]`, `limit?: number` | `number` |

### Sorted sets

| Method | Args | Returns |
|--------|------|---------|
| `zAdd(key, members, opts?)` | `key`, `ScoreMember[]`, `ZAddOptions` | `number` |
| `zRem(key, ...members)` | `key`, `...string` | `number` |
| `zScore(key, member)` | `key`, `member: string` | `number \| null` |
| `zRank(key, member)` | `key`, `member: string` | `number \| null` |
| `zRevRank(key, member)` | `key`, `member: string` | `number \| null` |
| `zCard(key)` | `key: string` | `number` |
| `zRange(key, start, stop, withScores?)` | `key`, `start`, `stop: number`, `withScores?: boolean` | `ScoreMember[]` |
| `zRevRange(key, start, stop, withScores?)` | `key`, `start`, `stop: number`, `withScores?: boolean` | `ScoreMember[]` |
| `zCount(key, min, max)` | `key`, `min`, `max: string` | `number` |
| `zIncrBy(key, delta, member)` | `key`, `delta: number`, `member: string` | `number` |
| `zRangeByScore(key, min, max, opts?)` | `key`, `min`, `max: string`, `ZRangeByScoreOptions` | `ScoreMember[]` |
| `zRevRangeByScore(key, max, min, opts?)` | `key`, `max`, `min: string`, `ZRangeByScoreOptions` | `ScoreMember[]` |
| `zPopMin(key, count?)` | `key`, `count?: number` | `ScoreMember[]` |
| `zPopMax(key, count?)` | `key`, `count?: number` | `ScoreMember[]` |
| `zDiff(keys, withScores?)` | `string[]`, `withScores?: boolean` | `ScoreMember[]` |
| `zInter(keys, withScores?)` | `string[]`, `withScores?: boolean` | `ScoreMember[]` |
| `zUnion(keys, withScores?)` | `string[]`, `withScores?: boolean` | `ScoreMember[]` |
| `zScan(key, cursor, opts?)` | `key`, `cursor: number`, `ScanOptions` | `ZScanPage` |
| `zmpop(keys, min, count?)` | `keys: string[]`, `min: boolean`, `count?: number` | `{ key: string; members: ScoreMember[] } \| null` |
| `zrandmember(key, count?, withScores?)` | `key`, `count?: number`, `withScores?: boolean` | `Buffer[]` |

### Vectors

Vector commands require a server built with the `vector` feature. `VAddBatchOptions` is an alias for `VAddOptions`.

| Method | Args | Returns |
|--------|------|---------|
| `vAdd(key, element, vector, opts?)` | `key`, `element: string`, `number[]`, `VAddOptions` | `boolean` |
| `vAddBatch(key, entries, opts?)` | `key`, `VAddBatchEntry[]`, `VAddOptions` | `number` |
| `vSim(key, query, count, opts?)` | `key`, `number[]`, `count: number`, `VSimOptions` | `VSimResult[]` |
| `vRem(key, element)` | `key`, `element: string` | `boolean` |
| `vGet(key, element)` | `key`, `element: string` | `VGetResult` |
| `vCard(key)` | `key: string` | `number` |
| `vDim(key)` | `key: string` | `number` |
| `vInfo(key)` | `key: string` | `VInfoResult` |

### Pub/sub

```ts
await client.publish('news', 'breaking story');

for await (const evt of client.subscribe(['news', 'alerts'])) {
  console.log(evt.kind, evt.channel, evt.data?.toString());
  if (shouldStop) break; // cancels the underlying stream
}

for await (const evt of client.subscribe([], ['user:*'])) {
  console.log(`pattern match: ${evt.pattern}, channel: ${evt.channel}`);
}
```

| Method | Args | Returns |
|--------|------|---------|
| `publish(channel, message)` | `channel: string`, `message: Buffer \| string` | `number` |
| `subscribe(channels, patterns?)` | `string[]`, `string[]` | `AsyncIterable<SubscribeEvent>` |
| `pubSubChannels(pattern?)` | `pattern?: string` | `string[]` |
| `pubSubNumSub(...channels)` | `...string` | `Map<string, number>` |
| `pubSubNumPat()` | (none) | `number` |

### Server

| Method | Args | Returns |
|--------|------|---------|
| `ping(message?)` | `message?: string` | `string` |
| `echo(message)` | `message: string` | `string` |
| `flushDb(async?)` | `async?: boolean` | `void` |
| `dbSize()` | (none) | `number` |
| `info(section?)` | `section?: string` | `string` |
| `bgSave()` | (none) | `string` |
| `bgRewriteAof()` | (none) | `string` |
| `time()` | (none) | `TimeResult` |
| `lastSave()` | (none) | `number` |

### Slowlog

| Method | Args | Returns |
|--------|------|---------|
| `slowLogGet(count?)` | `count?: number` | `SlowLogEntry[]` |
| `slowLogLen()` | (none) | `number` |
| `slowLogReset()` | (none) | `void` |

## Testing

Run unit tests:

```bash
npm test
```

Run live-server integration tests against a running `ember-server --grpc-port 6380`:

```bash
EMBER_TEST_ADDR=127.0.0.1:6380 npm test
```

## Examples

### Scan

```ts
let cursor = 0;
do {
  const page = await client.scan(cursor, { pattern: 'user:*', count: 100 });
  cursor = page.cursor;
  for (const key of page.keys) {
    console.log(key);
  }
} while (cursor !== 0);
```

### Leaderboard

```ts
await client.zAdd('scores', [
  { member: 'alice', score: 9500 },
  { member: 'bob',   score: 8200 },
  { member: 'carol', score: 9800 },
]);

const top = await client.zRange('scores', 0, 2, true);
top.forEach(({ member, score }) => console.log(member, score));

const rank = await client.zRevRank('scores', 'carol'); // 0
```

## Connection details

- Default address: `localhost:6380`.
- Transport: plaintext gRPC by default, or TLS via `tls: true` or `rootCerts`.
- The proto definition is bundled in `proto/ember/v1/ember.proto` and loaded dynamically through `@grpc/proto-loader`.
