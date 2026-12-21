import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import path from 'path';

import { wrapGrpcError } from './errors';
import { Pipeline } from './pipeline';
import type {
  BitRange,
  ClientOptions,
  GetExOptions,
  HScanPage,
  ScanOptions,
  ScanPage,
  ScoreMember,
  SetOptions,
  SlowLogEntry,
  SScanPage,
  SubscribeEvent,
  TimeResult,
  VAddBatchEntry,
  VAddBatchOptions,
  VAddOptions,
  VGetResult,
  VInfoResult,
  VSimOptions,
  VSimResult,
  ZAddOptions,
  ZRangeByScoreOptions,
  ZScanPage,
} from './types';

let _stubCtor: grpc.ServiceClientConstructor | undefined;

function loadStub(): grpc.ServiceClientConstructor {
  if (_stubCtor) return _stubCtor;

  const protoPath = path.join(__dirname, '../proto/ember/v1/ember.proto');
  const pkgDef = protoLoader.loadSync(protoPath, {
    keepCase: false,
    longs: Number,
    enums: String,
    defaults: true,
    oneofs: true,
  });

  const pkg = grpc.loadPackageDefinition(pkgDef) as any;
  _stubCtor = pkg.ember.v1.EmberCache as grpc.ServiceClientConstructor;
  return _stubCtor;
}

export function toBuffer(value: Buffer | string): Buffer {
  return Buffer.isBuffer(value) ? value : Buffer.from(value);
}

function fieldValuesToRecord(fields: Array<{ field: string; value: Buffer }>): Record<string, Buffer> {
  const result: Record<string, Buffer> = {};
  for (const fv of fields) {
    result[fv.field] = fv.value;
  }
  return result;
}

function applyBitRange(req: Record<string, unknown>, range?: BitRange): void {
  if (!range) return;
  req.hasRange = true;
  req.start = range.start;
  req.end = range.end;
  req.unit = range.unit ?? 'BYTE';
}

function applyVAddOptions(req: Record<string, unknown>, opts: VAddOptions): void {
  if (opts.metric) req.metric = opts.metric;
  if (opts.quantization) req.quantization = opts.quantization;
  if (opts.connectivity != null) req.connectivity = opts.connectivity;
  if (opts.efConstruction != null) req.efConstruction = opts.efConstruction;
}

/**
 * gRPC client for the ember cache server.
 *
 * All methods return Promises and reject on gRPC errors. Pub/sub streaming is
 * exposed as an `AsyncIterable` for `for await` consumption.
 */
export class EmberClient {
  private readonly stub: InstanceType<grpc.ServiceClientConstructor>;
  private readonly meta: grpc.Metadata;

  /**
   * @param address - `host:port` of the ember server. defaults to `localhost:6380`.
   * @param options - optional auth and TLS configuration.
   */
  constructor(address = 'localhost:6380', options: ClientOptions = {}) {
    const Ctor = loadStub();
    const credentials =
      options.tls || options.rootCerts
        ? grpc.credentials.createSsl(options.rootCerts ?? null)
        : grpc.credentials.createInsecure();
    this.stub = options.channelOptions
      ? new Ctor(address, credentials, options.channelOptions)
      : new Ctor(address, credentials);
    this.meta = new grpc.Metadata();
    if (options.password) {
      if (options.username) {
        this.meta.set('username', options.username);
      }
      this.meta.set('authorization', options.password);
    }
  }

  /** Closes the underlying gRPC connection. */
  close(): void {
    this.stub.close();
  }

  /** Creates a bidirectional streaming pipeline for batching commands. */
  pipeline(): Pipeline {
    return new Pipeline(() => (this.stub as any).pipeline(this.meta));
  }

  private call<T>(method: string, req: object): Promise<T> {
    return new Promise((resolve, reject) => {
      (this.stub as any)[method](req, this.meta, (err: Error | null, res: T) => {
        if (err) reject(wrapGrpcError(err));
        else resolve(res);
      });
    });
  }

  // strings

  /** Returns the value for `key`, or `null` if it does not exist. */
  async get(key: string): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('get', { key });
    return res.value ?? null;
  }

  /**
   * Stores a key-value pair. Returns `true` if the key was set, or `false` if
   * an `nx`/`xx` condition was not met.
   */
  async set(key: string, value: Buffer | string, opts: SetOptions = {}): Promise<boolean> {
    const req: Record<string, unknown> = { key, value: toBuffer(value) };
    if (opts.ex) req.expireSeconds = opts.ex;
    if (opts.px) req.expireMillis = opts.px;
    if (opts.nx) req.nx = true;
    if (opts.xx) req.xx = true;
    const res = await this.call<{ ok: boolean }>('set', req);
    return res.ok;
  }

  /** Removes one or more keys. Returns the number of keys deleted. */
  async del(...keys: string[]): Promise<number> {
    const res = await this.call<{ deleted: number }>('del', { keys });
    return res.deleted;
  }

  /** Returns values for multiple keys; missing keys are `null`. */
  async mGet(keys: string[]): Promise<(Buffer | null)[]> {
    const res = await this.call<{ values: Array<{ value?: Buffer }> }>('mGet', { keys });
    return res.values.map(v => v.value ?? null);
  }

  /** Sets multiple key-value pairs atomically. */
  async mSet(entries: Record<string, Buffer | string>): Promise<void> {
    const pairs = Object.entries(entries).map(([key, value]) => ({
      key,
      value: toBuffer(value),
    }));
    await this.call('mSet', { pairs });
  }

  /** Atomically sets `key` to `value` and returns the previous value, or `null`. */
  async getset(key: string, value: Buffer | string): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('getset', {
      key,
      value: toBuffer(value),
    });
    return res.value ?? null;
  }

  /** Sets multiple keys only if none exist. Returns `true` if all keys were set. */
  async msetnx(pairs: Array<{ key: string; value: Buffer | string }>): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('msetnx', {
      pairs: pairs.map(p => ({ key: p.key, value: toBuffer(p.value) })),
    });
    return res.value;
  }

  /** Increments `key` by 1 (initializing to 0 if absent) and returns the new value. */
  async incr(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('incr', { key });
    return res.value;
  }

  /** Increments `key` by `delta` and returns the new value. */
  async incrBy(key: string, delta: number): Promise<number> {
    const res = await this.call<{ value: number }>('incrBy', { key, delta });
    return res.value;
  }

  /** Decrements `key` by `delta` and returns the new value. */
  async decrBy(key: string, delta: number): Promise<number> {
    const res = await this.call<{ value: number }>('decrBy', { key, delta });
    return res.value;
  }

  /** Decrements `key` by 1 and returns the new value. */
  async decr(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('decr', { key });
    return res.value;
  }

  /** Increments `key` by a floating-point `delta` and returns the new value. */
  async incrByFloat(key: string, delta: number): Promise<number> {
    const res = await this.call<{ value: string }>('incrByFloat', { key, delta });
    return parseFloat(res.value);
  }

  /** Appends `value` to the string at `key`. Returns the new byte length. */
  async append(key: string, value: Buffer | string): Promise<number> {
    const res = await this.call<{ value: number }>('append', {
      key,
      value: toBuffer(value),
    });
    return res.value;
  }

  /** Returns the byte length of the string at `key`, or `0` if absent. */
  async strlen(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('strlen', { key });
    return res.value;
  }

  /** Atomically gets and deletes `key`, or returns `null` if absent. */
  async getDel(key: string): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('getDel', { key });
    return res.value ?? null;
  }

  /** Gets `key` and optionally updates or clears its expiry in the same round-trip. */
  async getEx(key: string, opts: GetExOptions = {}): Promise<Buffer | null> {
    const req: Record<string, unknown> = { key };
    if (opts.ex) req.expireSeconds = opts.ex;
    if (opts.px) req.expireMillis = opts.px;
    if (opts.persist) req.persist = true;
    const res = await this.call<{ value?: Buffer }>('getEx', req);
    return res.value ?? null;
  }

  /** Returns the byte substring `[start, end]` of `key`. Negative indices count from the end. */
  async getRange(key: string, start: number, end: number): Promise<Buffer> {
    const res = await this.call<{ value?: Buffer }>('getRange', { key, start, end });
    return res.value ?? Buffer.alloc(0);
  }

  /** Overwrites bytes of `key` starting at `offset`. Returns the new byte length. */
  async setRange(key: string, offset: number, value: Buffer | string): Promise<number> {
    const res = await this.call<{ value: number }>('setRange', {
      key,
      offset,
      value: toBuffer(value),
    });
    return res.value;
  }

  // keys

  /** Returns how many of the given keys exist (duplicates are counted each time). */
  async exists(...keys: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('exists', { keys });
    return res.value;
  }

  /** Sets a timeout on `key` in seconds. Returns `true` if the timeout was set. */
  async expire(key: string, seconds: number): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('expire', { key, seconds });
    return res.value;
  }

  /** Sets a timeout on `key` in milliseconds. Returns `true` if the timeout was set. */
  async pExpire(key: string, milliseconds: number): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('pExpire', { key, milliseconds });
    return res.value;
  }

  /** Sets the expiry of `key` to an absolute unix timestamp (seconds). */
  async expireat(key: string, timestamp: number): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('expireat', { key, timestamp });
    return res.value;
  }

  /** Sets the expiry of `key` to an absolute unix timestamp (milliseconds). */
  async pexpireat(key: string, timestampMs: number): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('pexpireat', { key, timestampMs });
    return res.value;
  }

  /** Removes the expiry from `key`. Returns `true` if an expiry was removed. */
  async persist(key: string): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('persist', { key });
    return res.value;
  }

  /** Returns remaining TTL in seconds (`-1` if persistent, `-2` if missing). */
  async ttl(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('ttl', { key });
    return res.value;
  }

  /** Returns remaining TTL in milliseconds (`-1` if persistent, `-2` if missing). */
  async pTtl(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('pTtl', { key });
    return res.value;
  }

  /** Returns absolute unix expiry timestamp in seconds (`-1` if persistent, `-2` if missing). */
  async expiretime(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('expiretime', { key });
    return res.value;
  }

  /** Returns absolute unix expiry timestamp in milliseconds (`-1` if persistent, `-2` if missing). */
  async pexpiretime(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('pexpiretime', { key });
    return res.value;
  }

  /** Returns the stored type (`"string"`, `"list"`, `"set"`, `"zset"`, `"hash"`, or `"none"`). */
  async type(key: string): Promise<string> {
    const res = await this.call<{ typeName: string }>('type', { key });
    return res.typeName;
  }

  /** Returns all keys matching a glob `pattern`. Prefer `scan` on large datasets. */
  async keys(pattern: string): Promise<string[]> {
    const res = await this.call<{ keys: string[] }>('keys', { pattern });
    return res.keys;
  }

  /** Renames `key` to `newKey`. Rejects if `key` does not exist. */
  async rename(key: string, newKey: string): Promise<void> {
    await this.call('rename', { key, newKey });
  }

  /** Iterates over the keyspace one page at a time; complete when `cursor === 0`. */
  async scan(cursor: number, opts: ScanOptions = {}): Promise<ScanPage> {
    const req: Record<string, unknown> = { cursor, count: opts.count ?? 0 };
    if (opts.pattern != null) req.pattern = opts.pattern;
    const res = await this.call<{ cursor: number; keys: string[] }>('scan', req);
    return { cursor: res.cursor, keys: res.keys };
  }

  /** Copies `source` to `destination`. Pass `replace = true` to overwrite an existing key. */
  async copy(source: string, destination: string, replace = false): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('copy', { source, destination, replace });
    return res.value;
  }

  /** Returns a random key from the keyspace, or `null` if the database is empty. */
  async randomKey(): Promise<string | null> {
    const res = await this.call<{ value?: Buffer }>('randomKey', {});
    return res.value ? res.value.toString() : null;
  }

  /** Updates the last-access time for the given keys. Returns how many exist. */
  async touch(...keys: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('touch', { keys });
    return res.value;
  }

  /** Removes keys asynchronously (background deallocation). Returns the number removed. */
  async unlink(...keys: string[]): Promise<number> {
    const res = await this.call<{ deleted: number }>('unlink', { keys });
    return res.deleted;
  }

  // bitmaps

  /** Returns the bit at `offset` in the string stored at `key`. */
  async getbit(key: string, offset: number): Promise<number> {
    const res = await this.call<{ value: number }>('getbit', { key, offset });
    return res.value;
  }

  /** Sets or clears the bit at `offset`. Returns the original bit value. */
  async setbit(key: string, offset: number, value: 0 | 1): Promise<number> {
    const res = await this.call<{ value: number }>('setbit', { key, offset, value });
    return res.value;
  }

  /** Counts set bits in `key`, optionally restricted to `range`. */
  async bitcount(key: string, range?: BitRange): Promise<number> {
    const req: Record<string, unknown> = { key };
    applyBitRange(req, range);
    const res = await this.call<{ value: number }>('bitcount', req);
    return res.value;
  }

  /** Finds the first set (`bit = 1`) or clear (`bit = 0`) bit in `key`, optionally within `range`. */
  async bitpos(key: string, bit: 0 | 1, range?: BitRange): Promise<number> {
    const req: Record<string, unknown> = { key, bit };
    applyBitRange(req, range);
    const res = await this.call<{ value: number }>('bitpos', req);
    return res.value;
  }

  /** Applies a bitwise operation (`AND`, `OR`, `XOR`, `NOT`) across `keys` and stores at `dest`. */
  async bitop(op: 'AND' | 'OR' | 'XOR' | 'NOT', dest: string, keys: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('bitop', { op, dest, keys });
    return res.value;
  }

  // lists

  /** Prepends one or more values to a list. Returns the new list length. */
  async lPush(key: string, ...values: (Buffer | string)[]): Promise<number> {
    const res = await this.call<{ value: number }>('lPush', {
      key,
      values: values.map(toBuffer),
    });
    return res.value;
  }

  /** Appends one or more values to a list. Returns the new list length. */
  async rPush(key: string, ...values: (Buffer | string)[]): Promise<number> {
    const res = await this.call<{ value: number }>('rPush', {
      key,
      values: values.map(toBuffer),
    });
    return res.value;
  }

  /** Removes and returns the first element of a list, or `null` if empty. */
  async lPop(key: string): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('lPop', { key });
    return res.value ?? null;
  }

  /** Removes and returns the last element of a list, or `null` if empty. */
  async rPop(key: string): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('rPop', { key });
    return res.value ?? null;
  }

  /** Returns elements in `[start, stop]`. Negative indices count from the tail. */
  async lRange(key: string, start: number, stop: number): Promise<Buffer[]> {
    const res = await this.call<{ values: Buffer[] }>('lRange', { key, start, stop });
    return res.values;
  }

  /** Returns the number of elements in a list. */
  async lLen(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('lLen', { key });
    return res.value;
  }

  /** Returns the element at `index`, or `null` if out of range. */
  async lIndex(key: string, index: number): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('lIndex', { key, index });
    return res.value ?? null;
  }

  /** Sets the element at `index` to `value`. Rejects if out of range. */
  async lSet(key: string, index: number, value: Buffer | string): Promise<void> {
    await this.call('lSet', { key, index, value: toBuffer(value) });
  }

  /** Trims the list to elements in `[start, stop]`. */
  async lTrim(key: string, start: number, stop: number): Promise<void> {
    await this.call('lTrim', { key, start, stop });
  }

  /**
   * Inserts `value` before or after the first occurrence of `pivot`.
   * Returns the new length, or `-1` if `pivot` was not found.
   */
  async lInsert(
    key: string,
    before: boolean,
    pivot: Buffer | string,
    value: Buffer | string,
  ): Promise<number> {
    const res = await this.call<{ value: number }>('lInsert', {
      key,
      before,
      pivot: toBuffer(pivot),
      value: toBuffer(value),
    });
    return res.value;
  }

  /**
   * Removes occurrences of `value` (`count > 0` from head, `count < 0` from tail, `0` all).
   * Returns the number of elements removed.
   */
  async lRem(key: string, count: number, value: Buffer | string): Promise<number> {
    const res = await this.call<{ value: number }>('lRem', {
      key,
      count,
      value: toBuffer(value),
    });
    return res.value;
  }

  /**
   * Returns the index of the first occurrence of `value` in the list, or `null`
   * if not found. The optional `count` is forwarded in the RPC request, though
   * this RPC returns a single index (or `null`).
   */
  async lPos(key: string, value: Buffer | string, count?: number): Promise<number | null> {
    const req: Record<string, unknown> = { key, value: toBuffer(value) };
    if (count != null) req.count = count;
    const res = await this.call<{ value?: number }>('lPos', req);
    return res.value ?? null;
  }

  /**
   * Atomically pops from `source` (`srcLeft` = head) and pushes to `destination`
   * (`dstLeft` = head). Returns the moved element, or `null` if `source` is empty.
   */
  async lMove(
    source: string,
    destination: string,
    srcLeft: boolean,
    dstLeft: boolean,
  ): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('lMove', {
      source,
      destination,
      srcLeft,
      dstLeft,
    });
    return res.value ?? null;
  }

  /**
   * Pops up to `count` elements from the first non-empty list in `keys`
   * (`left = true` from head, `false` from tail). Returns `null` if all are empty.
   */
  async lmpop(
    keys: string[],
    left: boolean,
    count = 1,
  ): Promise<{ key: string; elements: Buffer[] } | null> {
    const res = await this.call<{ found: boolean; key: string; elements: Buffer[] }>('lmpop', {
      keys,
      left,
      count,
    });
    if (!res.found) return null;
    return { key: res.key, elements: res.elements };
  }

  // hashes

  /** Sets one or more fields in a hash. Returns the number of new fields added. */
  async hSet(key: string, fields: Record<string, Buffer | string>): Promise<number> {
    const fieldValues = Object.entries(fields).map(([field, value]) => ({
      field,
      value: toBuffer(value),
    }));
    const res = await this.call<{ value: number }>('hSet', { key, fields: fieldValues });
    return res.value;
  }

  /** Returns the value of `field` in a hash, or `null` if absent. */
  async hGet(key: string, field: string): Promise<Buffer | null> {
    const res = await this.call<{ value?: Buffer }>('hGet', { key, field });
    return res.value ?? null;
  }

  /** Returns all fields and values in a hash. */
  async hGetAll(key: string): Promise<Record<string, Buffer>> {
    const res = await this.call<{ fields: Array<{ field: string; value: Buffer }> }>(
      'hGetAll',
      { key },
    );
    return fieldValuesToRecord(res.fields);
  }

  /** Removes fields from a hash. Returns the number deleted. */
  async hDel(key: string, ...fields: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('hDel', { key, fields });
    return res.value;
  }

  /** Returns `true` if `field` exists in the hash. */
  async hExists(key: string, field: string): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('hExists', { key, field });
    return res.value;
  }

  /** Returns the number of fields in a hash. */
  async hLen(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('hLen', { key });
    return res.value;
  }

  /** Returns all field names in a hash. */
  async hKeys(key: string): Promise<string[]> {
    const res = await this.call<{ keys: string[] }>('hKeys', { key });
    return res.keys;
  }

  /** Returns all field values in a hash. */
  async hVals(key: string): Promise<Buffer[]> {
    const res = await this.call<{ values: Buffer[] }>('hVals', { key });
    return res.values;
  }

  /** Returns values for `fields` in a hash; missing fields are `null`. */
  async hmGet(key: string, fields: string[]): Promise<(Buffer | null)[]> {
    const res = await this.call<{ values: Array<{ value?: Buffer }> }>('hmGet', { key, fields });
    return res.values.map(v => v.value ?? null);
  }

  /** Increments the integer value of a hash field by `delta`. */
  async hIncrBy(key: string, field: string, delta: number): Promise<number> {
    const res = await this.call<{ value: number }>('hIncrBy', { key, field, delta });
    return res.value;
  }

  /** Iterates over fields in a hash; complete when `cursor === 0`. */
  async hScan(key: string, cursor: number, opts: ScanOptions = {}): Promise<HScanPage> {
    const req: Record<string, unknown> = { key, cursor, count: opts.count ?? 0 };
    if (opts.pattern != null) req.pattern = opts.pattern;
    const res = await this.call<{
      cursor: number;
      fields: Array<{ field: string; value: Buffer }>;
    }>('hScan', req);
    return { cursor: res.cursor, fields: fieldValuesToRecord(res.fields) };
  }

  /**
   * Returns random field(s) from the hash at `key`.
   * `count === undefined` returns a single field; `withValues = true` interleaves values.
   */
  async hrandfield(key: string, count?: number, withValues = false): Promise<Buffer[]> {
    const req: Record<string, unknown> = { key, withValues };
    if (count != null) {
      req.hasCount = true;
      req.count = count;
    }
    const res = await this.call<{ values: Buffer[] }>('hrandfield', req);
    return res.values ?? [];
  }

  // sets

  /** Adds members to a set. Returns the number of new members added. */
  async sAdd(key: string, ...members: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('sAdd', { key, members });
    return res.value;
  }

  /** Removes members from a set. Returns the number removed. */
  async sRem(key: string, ...members: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('sRem', { key, members });
    return res.value;
  }

  /** Returns all members of a set. */
  async sMembers(key: string): Promise<string[]> {
    const res = await this.call<{ keys: string[] }>('sMembers', { key });
    return res.keys;
  }

  /** Returns `true` if `member` belongs to the set. */
  async sIsMember(key: string, member: string): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('sIsMember', { key, member });
    return res.value;
  }

  /** Returns the number of members in a set. */
  async sCard(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('sCard', { key });
    return res.value;
  }

  /** Returns the union of the given sets. */
  async sUnion(...keys: string[]): Promise<string[]> {
    const res = await this.call<{ keys: string[] }>('sUnion', { keys });
    return res.keys;
  }

  /** Returns the intersection of the given sets. */
  async sInter(...keys: string[]): Promise<string[]> {
    const res = await this.call<{ keys: string[] }>('sInter', { keys });
    return res.keys;
  }

  /** Returns members in the first set that are not in any subsequent set. */
  async sDiff(...keys: string[]): Promise<string[]> {
    const res = await this.call<{ keys: string[] }>('sDiff', { keys });
    return res.keys;
  }

  /** Stores the union of `keys` at `destination`. Returns the number of elements stored. */
  async sUnionStore(destination: string, ...keys: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('sUnionStore', { destination, keys });
    return res.value;
  }

  /** Stores the intersection of `keys` at `destination`. Returns the number of elements stored. */
  async sInterStore(destination: string, ...keys: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('sInterStore', { destination, keys });
    return res.value;
  }

  /** Stores the difference of `keys` at `destination`. Returns the number of elements stored. */
  async sDiffStore(destination: string, ...keys: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('sDiffStore', { destination, keys });
    return res.value;
  }

  /** Returns `count` random members (`count > 0` unique, `count < 0` allows repeats). */
  async sRandMember(key: string, count: number): Promise<string[]> {
    const res = await this.call<{ values: Buffer[] }>('sRandMember', { key, count });
    return res.values.map(v => v.toString());
  }

  /** Removes and returns `count` random members from a set. */
  async sPop(key: string, count: number): Promise<string[]> {
    const res = await this.call<{ values: Buffer[] }>('sPop', { key, count });
    return res.values.map(v => v.toString());
  }

  /** Returns a boolean for each member indicating membership in the set. */
  async sMisMember(key: string, ...members: string[]): Promise<boolean[]> {
    const res = await this.call<{ values: boolean[] }>('sMisMember', { key, members });
    return res.values;
  }

  /** Iterates over members of a set; complete when `cursor === 0`. */
  async sScan(key: string, cursor: number, opts: ScanOptions = {}): Promise<SScanPage> {
    const req: Record<string, unknown> = { key, cursor, count: opts.count ?? 0 };
    if (opts.pattern != null) req.pattern = opts.pattern;
    const res = await this.call<{ cursor: number; members: string[] }>('sScan', req);
    return { cursor: res.cursor, members: res.members };
  }

  /** Atomically moves `member` from `source` to `destination`. */
  async smove(source: string, destination: string, member: string): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('smove', { source, destination, member });
    return res.value;
  }

  /** Returns the cardinality of the intersection of `keys` (`limit = 0` means unlimited). */
  async sintercard(keys: string[], limit = 0): Promise<number> {
    const res = await this.call<{ value: number }>('sintercard', { keys, limit });
    return res.value;
  }

  // sorted sets

  /** Adds members to a sorted set. Returns the number added (or changed if `ch: true`). */
  async zAdd(key: string, members: ScoreMember[], opts: ZAddOptions = {}): Promise<number> {
    const req: Record<string, unknown> = { key, members };
    if (opts.nx) req.nx = true;
    if (opts.xx) req.xx = true;
    if (opts.gt) req.gt = true;
    if (opts.lt) req.lt = true;
    if (opts.ch) req.ch = true;
    const res = await this.call<{ value: number }>('zAdd', req);
    return res.value;
  }

  /** Removes members from a sorted set. Returns the number removed. */
  async zRem(key: string, ...members: string[]): Promise<number> {
    const res = await this.call<{ value: number }>('zRem', { key, members });
    return res.value;
  }

  /** Returns the score of `member`, or `null` if absent. */
  async zScore(key: string, member: string): Promise<number | null> {
    const res = await this.call<{ value?: number }>('zScore', { key, member });
    return res.value ?? null;
  }

  /** Returns the 0-based ascending rank of `member`, or `null` if absent. */
  async zRank(key: string, member: string): Promise<number | null> {
    const res = await this.call<{ value?: number }>('zRank', { key, member });
    return res.value ?? null;
  }

  /** Returns the 0-based descending rank of `member` (0 = highest score), or `null` if absent. */
  async zRevRank(key: string, member: string): Promise<number | null> {
    const res = await this.call<{ value?: number }>('zRevRank', { key, member });
    return res.value ?? null;
  }

  /** Returns the number of members in a sorted set. */
  async zCard(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('zCard', { key });
    return res.value;
  }

  /** Returns members by rank in ascending order. */
  async zRange(key: string, start: number, stop: number, withScores = false): Promise<ScoreMember[]> {
    const res = await this.call<{ members: ScoreMember[] }>('zRange', {
      key,
      start,
      stop,
      withScores,
    });
    return res.members;
  }

  /** Returns members by rank in descending order. */
  async zRevRange(key: string, start: number, stop: number, withScores = false): Promise<ScoreMember[]> {
    const res = await this.call<{ members: ScoreMember[] }>('zRevRange', {
      key,
      start,
      stop,
      withScores,
    });
    return res.members;
  }

  /** Counts members with scores in `[min, max]` (supports `"-inf"`, `"+inf"`, `"(5"`). */
  async zCount(key: string, min: string, max: string): Promise<number> {
    const res = await this.call<{ value: number }>('zCount', { key, min, max });
    return res.value;
  }

  /** Increments the score of `member` by `delta` and returns the new score. */
  async zIncrBy(key: string, delta: number, member: string): Promise<number> {
    const res = await this.call<{ value: string }>('zIncrBy', { key, delta, member });
    return parseFloat(res.value);
  }

  /** Returns members with scores in `[min, max]` in ascending order. */
  async zRangeByScore(
    key: string,
    min: string,
    max: string,
    opts: ZRangeByScoreOptions = {},
  ): Promise<ScoreMember[]> {
    const req: Record<string, unknown> = { key, min, max, withScores: opts.withScores ?? false };
    if (opts.offset != null) req.offset = opts.offset;
    if (opts.count != null) req.count = opts.count;
    const res = await this.call<{ members: ScoreMember[] }>('zRangeByScore', req);
    return res.members;
  }

  /** Returns members with scores in `[min, max]` in descending order (`max` before `min`). */
  async zRevRangeByScore(
    key: string,
    max: string,
    min: string,
    opts: ZRangeByScoreOptions = {},
  ): Promise<ScoreMember[]> {
    const req: Record<string, unknown> = { key, max, min, withScores: opts.withScores ?? false };
    if (opts.offset != null) req.offset = opts.offset;
    if (opts.count != null) req.count = opts.count;
    const res = await this.call<{ members: ScoreMember[] }>('zRevRangeByScore', req);
    return res.members;
  }

  /** Removes and returns up to `count` members with the lowest scores. */
  async zPopMin(key: string, count = 1): Promise<ScoreMember[]> {
    const res = await this.call<{ members: ScoreMember[] }>('zPopMin', { key, count });
    return res.members;
  }

  /** Removes and returns up to `count` members with the highest scores. */
  async zPopMax(key: string, count = 1): Promise<ScoreMember[]> {
    const res = await this.call<{ members: ScoreMember[] }>('zPopMax', { key, count });
    return res.members;
  }

  /** Returns members in the first sorted set not present in any subsequent set. */
  async zDiff(keys: string[], withScores = false): Promise<ScoreMember[]> {
    const res = await this.call<{ members: ScoreMember[] }>('zDiff', { keys, withScores });
    return res.members;
  }

  /** Returns the intersection of the given sorted sets. */
  async zInter(keys: string[], withScores = false): Promise<ScoreMember[]> {
    const res = await this.call<{ members: ScoreMember[] }>('zInter', { keys, withScores });
    return res.members;
  }

  /** Returns the union of the given sorted sets. */
  async zUnion(keys: string[], withScores = false): Promise<ScoreMember[]> {
    const res = await this.call<{ members: ScoreMember[] }>('zUnion', { keys, withScores });
    return res.members;
  }

  /** Iterates over members of a sorted set; complete when `cursor === 0`. */
  async zScan(key: string, cursor: number, opts: ScanOptions = {}): Promise<ZScanPage> {
    const req: Record<string, unknown> = { key, cursor, count: opts.count ?? 0 };
    if (opts.pattern != null) req.pattern = opts.pattern;
    const res = await this.call<{ cursor: number; members: ScoreMember[] }>('zScan', req);
    return { cursor: res.cursor, members: res.members };
  }

  /**
   * Pops up to `count` elements from the first non-empty sorted set in `keys`
   * (`min = true` lowest scores, `false` highest). Returns `null` if all are empty.
   */
  async zmpop(
    keys: string[],
    min: boolean,
    count = 1,
  ): Promise<{ key: string; members: ScoreMember[] } | null> {
    const res = await this.call<{ found: boolean; key: string; members: ScoreMember[] }>('zmpop', {
      keys,
      min,
      count,
    });
    if (!res.found) return null;
    return { key: res.key, members: res.members };
  }

  /**
   * Returns random member(s) from the sorted set at `key`.
   * `count === undefined` returns a single member; `withScores = true` interleaves scores.
   */
  async zrandmember(key: string, count?: number, withScores = false): Promise<Buffer[]> {
    const req: Record<string, unknown> = { key, withScores };
    if (count != null) {
      req.hasCount = true;
      req.count = count;
    }
    const res = await this.call<{ values: Buffer[] }>('zrandmember', req);
    return res.values ?? [];
  }

  // vectors (requires server built with the `vector` feature)

  /** Adds a vector to a vector set. Returns `true` if the element was newly added. */
  async vAdd(
    key: string,
    element: string,
    vector: number[],
    opts: VAddOptions = {},
  ): Promise<boolean> {
    const req: Record<string, unknown> = { key, element, vector };
    applyVAddOptions(req, opts);
    const res = await this.call<{ value: boolean }>('vAdd', req);
    return res.value;
  }

  /** Adds multiple vectors to a vector set in one call. Returns the count added. */
  async vAddBatch(
    key: string,
    entries: VAddBatchEntry[],
    opts: VAddBatchOptions = {},
  ): Promise<number> {
    const req: Record<string, unknown> = { key, entries };
    applyVAddOptions(req, opts);
    const res = await this.call<{ value: number }>('vAddBatch', req);
    return res.value;
  }

  /** Searches for the `count` nearest neighbors to `query`, closest first. */
  async vSim(
    key: string,
    query: number[],
    count: number,
    opts: VSimOptions = {},
  ): Promise<VSimResult[]> {
    const req: Record<string, unknown> = { key, query, count };
    if (opts.efSearch != null) req.efSearch = opts.efSearch;
    const res = await this.call<{ results: VSimResult[] }>('vSim', req);
    return res.results;
  }

  /** Removes an element from a vector set. Returns `true` if removed. */
  async vRem(key: string, element: string): Promise<boolean> {
    const res = await this.call<{ value: boolean }>('vRem', { key, element });
    return res.value;
  }

  /** Returns the stored vector for `element` (`exists: false` if absent). */
  async vGet(key: string, element: string): Promise<VGetResult> {
    const res = await this.call<{ exists?: boolean; vector: number[] }>('vGet', { key, element });
    return { exists: res.exists ?? false, vector: res.vector ?? [] };
  }

  /** Returns the number of elements in a vector set. */
  async vCard(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('vCard', { key });
    return res.value;
  }

  /** Returns the dimensionality of vectors in the set. */
  async vDim(key: string): Promise<number> {
    const res = await this.call<{ value: number }>('vDim', { key });
    return res.value;
  }

  /** Returns metadata about a vector set (metric, quantization, dimensions, etc.). */
  async vInfo(key: string): Promise<VInfoResult> {
    const res = await this.call<{
      exists: boolean;
      info: Array<{ field: string; value: Buffer }>;
    }>('vInfo', { key });
    const info: Record<string, string> = {};
    for (const fv of res.info) {
      info[fv.field] = fv.value.toString();
    }
    return { exists: res.exists, info };
  }

  // pub/sub

  /** Publishes `message` to `channel`. Returns the number of subscribers that received it. */
  async publish(channel: string, message: Buffer | string): Promise<number> {
    const res = await this.call<{ value: number }>('publish', {
      channel,
      message: toBuffer(message),
    });
    return res.value;
  }

  /**
   * Subscribes to exact `channels` and/or glob `patterns`. Yields events until
   * the stream ends or the caller breaks out of the loop (which cancels the RPC).
   */
  async *subscribe(channels: string[], patterns: string[] = []): AsyncIterable<SubscribeEvent> {
    const call = (this.stub as any).subscribe(
      { channels, patterns },
      this.meta,
    ) as grpc.ClientReadableStream<{
      kind: string;
      channel: string;
      data?: Buffer;
      pattern?: string;
    }>;

    let ended = false;
    try {
      for await (const evt of call) {
        yield {
          kind: evt.kind,
          channel: evt.channel,
          data: evt.data ?? null,
          pattern: evt.pattern,
        };
      }
      ended = true;
    } catch (err) {
      throw wrapGrpcError(err);
    } finally {
      if (!ended) call.cancel();
    }
  }

  /** Returns active channel names, optionally filtered by a glob `pattern`. */
  async pubSubChannels(pattern?: string): Promise<string[]> {
    const req: Record<string, unknown> = {};
    if (pattern != null) req.pattern = pattern;
    const res = await this.call<{ keys: string[] }>('pubSubChannels', req);
    return res.keys;
  }

  /** Returns a map of channel name to subscriber count. */
  async pubSubNumSub(...channels: string[]): Promise<Map<string, number>> {
    const res = await this.call<{ counts: Array<{ channel: string; count: number }> }>(
      'pubSubNumSub',
      { channels },
    );
    const result = new Map<string, number>();
    for (const c of res.counts) {
      result.set(c.channel, c.count);
    }
    return result;
  }

  /** Returns the number of active pattern subscriptions across all clients. */
  async pubSubNumPat(): Promise<number> {
    const res = await this.call<{ value: number }>('pubSubNumPat', {});
    return res.value;
  }

  // server

  /** Sends a PING. Returns `"PONG"` by default, or echoes `message` if provided. */
  async ping(message?: string): Promise<string> {
    const req: Record<string, unknown> = {};
    if (message != null) req.message = message;
    const res = await this.call<{ message: string }>('ping', req);
    return res.message;
  }

  /** Echoes `message` back from the server. */
  async echo(message: string): Promise<string> {
    const res = await this.call<{ message: string }>('echo', { message });
    return res.message;
  }

  /** Removes all keys from the active database. Pass `true` for a background flush. */
  async flushDb(async_ = false): Promise<void> {
    await this.call('flushDb', { async: async_ });
  }

  /** Returns the total number of keys across all shards. */
  async dbSize(): Promise<number> {
    const res = await this.call<{ value: number }>('dbSize', {});
    return res.value;
  }

  /** Returns server statistics as a multi-line string, optionally filtered by `section`. */
  async info(section?: string): Promise<string> {
    const req: Record<string, unknown> = {};
    if (section != null) req.section = section;
    const res = await this.call<{ info: string }>('info', req);
    return res.info;
  }

  /** Triggers an asynchronous snapshot to disk and returns the server's status message. */
  async bgSave(): Promise<string> {
    const res = await this.call<{ status: string }>('bgSave', {});
    return res.status;
  }

  /** Triggers an asynchronous AOF rewrite and returns the server's status message. */
  async bgRewriteAof(): Promise<string> {
    const res = await this.call<{ status: string }>('bgRewriteAof', {});
    return res.status;
  }

  /** Returns the current server time. */
  async time(): Promise<TimeResult> {
    const res = await this.call<{ seconds: number; microseconds: number }>('time', {});
    return { seconds: res.seconds, microseconds: res.microseconds };
  }

  /** Returns the Unix timestamp of the last successful BGSAVE. */
  async lastSave(): Promise<number> {
    const res = await this.call<{ value: number }>('lastSave', {});
    return res.value;
  }

  // slowlog

  /** Returns entries from the slow log, optionally capped at `count`. */
  async slowLogGet(count?: number): Promise<SlowLogEntry[]> {
    const req: Record<string, unknown> = {};
    if (count != null) req.count = count;
    const res = await this.call<{
      entries: Array<{
        id: number;
        timestampUnix: number;
        durationMicros: number;
        command: string;
      }>;
    }>('slowLogGet', req);
    return res.entries.map(e => ({
      id: e.id,
      timestamp: e.timestampUnix,
      durationMicros: e.durationMicros,
      command: e.command,
    }));
  }

  /** Returns the number of entries in the slow log. */
  async slowLogLen(): Promise<number> {
    const res = await this.call<{ value: number }>('slowLogLen', {});
    return res.value;
  }

  /** Clears all entries from the slow log. */
  async slowLogReset(): Promise<void> {
    await this.call('slowLogReset', {});
  }
}
