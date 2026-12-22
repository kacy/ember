import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import path from 'path';

import { wrapGrpcError } from './errors';
import { Pipeline } from './pipeline';
import {
  applyBitRange,
  applyVAddOptions,
  buildHSetReq,
  buildMSetReq,
  buildPingReq,
  buildRandCountReq,
  buildRangeByScoreReq,
  buildScanReq,
  buildSetReq,
  buildVAddReq,
  buildVSimReq,
  buildZAddReq,
  fieldValuesToRecord,
  toBuffer,
} from './proto';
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
  SubscribeOptions,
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

export { toBuffer } from './proto';

interface EmberPackage {
  ember: { v1: { EmberCache: grpc.ServiceClientConstructor } };
}

type UnaryRpc<T> = (
  req: object,
  meta: grpc.Metadata,
  cb: (err: grpc.ServiceError | null, res: T) => void,
) => void;

type UnaryRpcWithOpts<T> = (
  req: object,
  meta: grpc.Metadata,
  options: grpc.CallOptions,
  cb: (err: grpc.ServiceError | null, res: T) => void,
) => void;

interface EmberStub extends grpc.Client {
  pipeline(
    meta: grpc.Metadata,
    options?: grpc.CallOptions,
  ): grpc.ClientDuplexStream<Record<string, unknown>, any>;
  subscribe(
    req: { channels: string[]; patterns: string[] },
    meta: grpc.Metadata,
    options?: grpc.CallOptions,
  ): grpc.ClientReadableStream<{
    kind: string;
    channel: string;
    data?: Buffer;
    pattern?: string;
  }>;
  [method: string]: unknown;
}

function validateTimeoutMs(timeoutMs: number | undefined): number | undefined {
  if (timeoutMs === undefined) return undefined;
  if (typeof timeoutMs !== 'number' || !Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    throw new RangeError(`timeoutMs must be a positive finite number, got ${timeoutMs}`);
  }
  return timeoutMs;
}

function deadlineCallOptions(timeoutMs: number | undefined): grpc.CallOptions | undefined {
  if (timeoutMs === undefined) return undefined;
  return { deadline: new Date(Date.now() + timeoutMs) };
}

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

  const pkg = grpc.loadPackageDefinition(pkgDef) as unknown as EmberPackage;
  _stubCtor = pkg.ember.v1.EmberCache;
  return _stubCtor;
}

/**
 * gRPC client for the ember cache server.
 *
 * All methods return Promises and reject on gRPC errors. Pub/sub streaming is
 * exposed as an `AsyncIterable` for `for await` consumption.
 */
export class EmberClient {
  private readonly stub: EmberStub;
  private readonly meta: grpc.Metadata;
  private readonly timeoutMs: number | undefined;
  private readonly ownsStub: boolean = true;

  /**
   * @param address - `host:port` of the ember server. Defaults to `localhost:6380`.
   * @param options - Optional auth, TLS/mTLS, and timeout configuration.
   */
  constructor(address = 'localhost:6380', options: ClientOptions = {}) {
    const hasClientCert = options.clientCert != null;
    const hasClientKey = options.clientKey != null;
    if (hasClientCert !== hasClientKey) {
      throw new Error('clientCert and clientKey must both be provided');
    }
    this.timeoutMs = validateTimeoutMs(options.timeoutMs);

    const Ctor = loadStub();
    const useTls = Boolean(options.tls || options.rootCerts || hasClientCert);
    const credentials = useTls
      ? grpc.credentials.createSsl(
          options.rootCerts ?? null,
          options.clientKey ?? null,
          options.clientCert ?? null,
        )
      : grpc.credentials.createInsecure();
    this.stub = (
      options.channelOptions
        ? new Ctor(address, credentials, options.channelOptions)
        : new Ctor(address, credentials)
    ) as unknown as EmberStub;
    this.meta = new grpc.Metadata();
    if (options.username) {
      this.meta.set('username', options.username);
    }
    if (options.password) {
      this.meta.set('authorization', options.password);
    }
  }

  /** Closes the underlying gRPC connection. */
  close(): void {
    if (this.ownsStub) {
      this.stub.close();
    }
  }

  /**
   * Returns a lightweight view sharing the same underlying gRPC channel with a
   * per-call timeout override (in milliseconds). Pass `undefined` to disable
   * the default timeout for a call. Closing the returned view is a no-op.
   */
  withTimeout(timeoutMs: number | undefined): EmberClient {
    const validated = validateTimeoutMs(timeoutMs);
    const view = Object.create(EmberClient.prototype) as EmberClient;
    Object.assign(view, {
      stub: this.stub,
      meta: this.meta,
      timeoutMs: validated,
      ownsStub: false,
    });
    return view;
  }

  /** Creates a bidirectional streaming pipeline for batching commands. */
  pipeline(): Pipeline {
    return new Pipeline((callOpts?: grpc.CallOptions) => {
      const effectiveOpts = callOpts ?? deadlineCallOptions(this.timeoutMs);
      return effectiveOpts
        ? this.stub.pipeline(this.meta, effectiveOpts)
        : this.stub.pipeline(this.meta);
    });
  }

  private call<T>(method: string, req: object): Promise<T> {
    const callOpts = deadlineCallOptions(this.timeoutMs);
    return new Promise((resolve, reject) => {
      const cb = (err: grpc.ServiceError | null, res: T) => {
        if (err) reject(wrapGrpcError(err));
        else resolve(res);
      };
      if (callOpts) {
        const rpc = this.stub[method] as UnaryRpcWithOpts<T>;
        rpc.call(this.stub, req, this.meta, callOpts, cb);
      } else {
        const rpc = this.stub[method] as UnaryRpc<T>;
        rpc.call(this.stub, req, this.meta, cb);
      }
    });
  }

  private async callValue<T>(method: string, req: object): Promise<T> {
    return (await this.call<{ value: T }>(method, req)).value;
  }

  private async callOptional<T>(method: string, req: object): Promise<T | null> {
    return (await this.call<{ value?: T }>(method, req)).value ?? null;
  }

  private async callKeys(method: string, req: object): Promise<string[]> {
    return (await this.call<{ keys: string[] }>(method, req)).keys;
  }

  private async callMembers(method: string, req: object): Promise<ScoreMember[]> {
    return (await this.call<{ members: ScoreMember[] }>(method, req)).members;
  }

  // strings

  /** Returns the value for `key`, or `null` if it does not exist. */
  async get(key: string): Promise<Buffer | null> {
    return this.callOptional<Buffer>('get', { key });
  }

  /**
   * Stores a key-value pair. Returns `true` if the key was set, or `false` if
   * an `nx`/`xx` condition was not met.
   */
  async set(key: string, value: Buffer | string, opts: SetOptions = {}): Promise<boolean> {
    return (await this.call<{ ok: boolean }>('set', buildSetReq(key, value, opts))).ok;
  }

  /** Removes one or more keys. Returns the number of keys deleted. */
  async del(...keys: string[]): Promise<number> {
    return (await this.call<{ deleted: number }>('del', { keys })).deleted;
  }

  /** Returns values for multiple keys; missing keys are `null`. */
  async mGet(keys: string[]): Promise<(Buffer | null)[]> {
    const res = await this.call<{ values: Array<{ value?: Buffer }> }>('mGet', { keys });
    return res.values.map(v => v.value ?? null);
  }

  /** Sets multiple key-value pairs atomically. */
  async mSet(entries: Record<string, Buffer | string>): Promise<void> {
    await this.call('mSet', buildMSetReq(entries));
  }

  /** Atomically sets `key` to `value` and returns the previous value, or `null`. */
  async getset(key: string, value: Buffer | string): Promise<Buffer | null> {
    return this.callOptional<Buffer>('getset', { key, value: toBuffer(value) });
  }

  /** Sets multiple keys only if none exist. Returns `true` if all keys were set. */
  async msetnx(pairs: Array<{ key: string; value: Buffer | string }>): Promise<boolean> {
    return this.callValue<boolean>('msetnx', {
      pairs: pairs.map(p => ({ key: p.key, value: toBuffer(p.value) })),
    });
  }

  /** Increments `key` by 1 (initializing to 0 if absent) and returns the new value. */
  async incr(key: string): Promise<number> {
    return this.callValue<number>('incr', { key });
  }

  /** Increments `key` by `delta` and returns the new value. */
  async incrBy(key: string, delta: number): Promise<number> {
    return this.callValue<number>('incrBy', { key, delta });
  }

  /** Decrements `key` by `delta` and returns the new value. */
  async decrBy(key: string, delta: number): Promise<number> {
    return this.callValue<number>('decrBy', { key, delta });
  }

  /** Decrements `key` by 1 and returns the new value. */
  async decr(key: string): Promise<number> {
    return this.callValue<number>('decr', { key });
  }

  /** Increments `key` by a floating-point `delta` and returns the new value. */
  async incrByFloat(key: string, delta: number): Promise<number> {
    return parseFloat(await this.callValue<string>('incrByFloat', { key, delta }));
  }

  /** Appends `value` to the string at `key`. Returns the new byte length. */
  async append(key: string, value: Buffer | string): Promise<number> {
    return this.callValue<number>('append', { key, value: toBuffer(value) });
  }

  /** Returns the byte length of the string at `key`, or `0` if absent. */
  async strlen(key: string): Promise<number> {
    return this.callValue<number>('strlen', { key });
  }

  /** Atomically gets and deletes `key`, or returns `null` if absent. */
  async getDel(key: string): Promise<Buffer | null> {
    return this.callOptional<Buffer>('getDel', { key });
  }

  /** Gets `key` and optionally updates or clears its expiry in the same round-trip. */
  async getEx(key: string, opts: GetExOptions = {}): Promise<Buffer | null> {
    const req: Record<string, unknown> = { key };
    if (opts.ex != null) req.expireSeconds = opts.ex;
    if (opts.px != null) req.expireMillis = opts.px;
    if (opts.persist) req.persist = true;
    return this.callOptional<Buffer>('getEx', req);
  }

  /** Returns the byte substring `[start, end]` of `key`. Negative indices count from the end. */
  async getRange(key: string, start: number, end: number): Promise<Buffer> {
    return (await this.callOptional<Buffer>('getRange', { key, start, end })) ?? Buffer.alloc(0);
  }

  /** Overwrites bytes of `key` starting at `offset`. Returns the new byte length. */
  async setRange(key: string, offset: number, value: Buffer | string): Promise<number> {
    return this.callValue<number>('setRange', { key, offset, value: toBuffer(value) });
  }

  // keys

  /** Returns how many of the given keys exist (duplicates are counted each time). */
  async exists(...keys: string[]): Promise<number> {
    return this.callValue<number>('exists', { keys });
  }

  /** Sets a timeout on `key` in seconds. Returns `true` if the timeout was set. */
  async expire(key: string, seconds: number): Promise<boolean> {
    return this.callValue<boolean>('expire', { key, seconds });
  }

  /** Sets a timeout on `key` in milliseconds. Returns `true` if the timeout was set. */
  async pExpire(key: string, milliseconds: number): Promise<boolean> {
    return this.callValue<boolean>('pExpire', { key, milliseconds });
  }

  /** Sets the expiry of `key` to an absolute unix timestamp (seconds). */
  async expireat(key: string, timestamp: number): Promise<boolean> {
    return this.callValue<boolean>('expireat', { key, timestamp });
  }

  /** Sets the expiry of `key` to an absolute unix timestamp (milliseconds). */
  async pexpireat(key: string, timestampMs: number): Promise<boolean> {
    return this.callValue<boolean>('pexpireat', { key, timestampMs });
  }

  /** Removes the expiry from `key`. Returns `true` if an expiry was removed. */
  async persist(key: string): Promise<boolean> {
    return this.callValue<boolean>('persist', { key });
  }

  /** Returns remaining TTL in seconds (`-1` if persistent, `-2` if missing). */
  async ttl(key: string): Promise<number> {
    return this.callValue<number>('ttl', { key });
  }

  /** Returns remaining TTL in milliseconds (`-1` if persistent, `-2` if missing). */
  async pTtl(key: string): Promise<number> {
    return this.callValue<number>('pTtl', { key });
  }

  /** Returns absolute unix expiry timestamp in seconds (`-1` if persistent, `-2` if missing). */
  async expiretime(key: string): Promise<number> {
    return this.callValue<number>('expiretime', { key });
  }

  /** Returns absolute unix expiry timestamp in milliseconds (`-1` if persistent, `-2` if missing). */
  async pexpiretime(key: string): Promise<number> {
    return this.callValue<number>('pexpiretime', { key });
  }

  /** Returns the stored type (`"string"`, `"list"`, `"set"`, `"zset"`, `"hash"`, or `"none"`). */
  async type(key: string): Promise<string> {
    return (await this.call<{ typeName: string }>('type', { key })).typeName;
  }

  /** Returns all keys matching a glob `pattern`. Prefer `scan` on large datasets. */
  async keys(pattern: string): Promise<string[]> {
    return this.callKeys('keys', { pattern });
  }

  /** Renames `key` to `newKey`. Rejects if `key` does not exist. */
  async rename(key: string, newKey: string): Promise<void> {
    await this.call('rename', { key, newKey });
  }

  /** Iterates over the keyspace one page at a time; complete when `cursor === 0`. */
  async scan(cursor: number, opts: ScanOptions = {}): Promise<ScanPage> {
    const res = await this.call<{ cursor: number; keys: string[] }>('scan', buildScanReq(cursor, opts));
    return { cursor: res.cursor, keys: res.keys };
  }

  /** Copies `source` to `destination`. Pass `replace = true` to overwrite an existing key. */
  async copy(source: string, destination: string, replace = false): Promise<boolean> {
    return this.callValue<boolean>('copy', { source, destination, replace });
  }

  /** Returns a random key from the keyspace, or `null` if the database is empty. */
  async randomKey(): Promise<string | null> {
    const raw = await this.callOptional<Buffer>('randomKey', {});
    return raw != null ? raw.toString() : null;
  }

  /** Updates the last-access time for the given keys. Returns how many exist. */
  async touch(...keys: string[]): Promise<number> {
    return this.callValue<number>('touch', { keys });
  }

  /** Removes keys asynchronously (background deallocation). Returns the number removed. */
  async unlink(...keys: string[]): Promise<number> {
    return (await this.call<{ deleted: number }>('unlink', { keys })).deleted;
  }

  // bitmaps

  /** Returns the bit at `offset` in the string stored at `key`. */
  async getbit(key: string, offset: number): Promise<number> {
    return this.callValue<number>('getbit', { key, offset });
  }

  /** Sets or clears the bit at `offset`. Returns the original bit value. */
  async setbit(key: string, offset: number, value: 0 | 1): Promise<number> {
    return this.callValue<number>('setbit', { key, offset, value });
  }

  /** Counts set bits in `key`, optionally restricted to `range`. */
  async bitcount(key: string, range?: BitRange): Promise<number> {
    const req: Record<string, unknown> = { key };
    applyBitRange(req, range);
    return this.callValue<number>('bitcount', req);
  }

  /** Finds the first set (`bit = 1`) or clear (`bit = 0`) bit in `key`, optionally within `range`. */
  async bitpos(key: string, bit: 0 | 1, range?: BitRange): Promise<number> {
    const req: Record<string, unknown> = { key, bit };
    applyBitRange(req, range);
    return this.callValue<number>('bitpos', req);
  }

  /** Applies a bitwise operation (`AND`, `OR`, `XOR`, `NOT`) across `keys` and stores at `dest`. */
  async bitop(op: 'AND' | 'OR' | 'XOR' | 'NOT', dest: string, keys: string[]): Promise<number> {
    return this.callValue<number>('bitop', { op, dest, keys });
  }

  // lists

  /** Prepends one or more values to a list. Returns the new list length. */
  async lPush(key: string, ...values: (Buffer | string)[]): Promise<number> {
    return this.callValue<number>('lPush', { key, values: values.map(toBuffer) });
  }

  /** Appends one or more values to a list. Returns the new list length. */
  async rPush(key: string, ...values: (Buffer | string)[]): Promise<number> {
    return this.callValue<number>('rPush', { key, values: values.map(toBuffer) });
  }

  /** Removes and returns the first element of a list, or `null` if empty. */
  async lPop(key: string): Promise<Buffer | null> {
    return this.callOptional<Buffer>('lPop', { key });
  }

  /** Removes and returns the last element of a list, or `null` if empty. */
  async rPop(key: string): Promise<Buffer | null> {
    return this.callOptional<Buffer>('rPop', { key });
  }

  /** Returns elements in `[start, stop]`. Negative indices count from the tail. */
  async lRange(key: string, start: number, stop: number): Promise<Buffer[]> {
    return (await this.call<{ values: Buffer[] }>('lRange', { key, start, stop })).values;
  }

  /** Returns the number of elements in a list. */
  async lLen(key: string): Promise<number> {
    return this.callValue<number>('lLen', { key });
  }

  /** Returns the element at `index`, or `null` if out of range. */
  async lIndex(key: string, index: number): Promise<Buffer | null> {
    return this.callOptional<Buffer>('lIndex', { key, index });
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
    return this.callValue<number>('lInsert', {
      key,
      before,
      pivot: toBuffer(pivot),
      value: toBuffer(value),
    });
  }

  /**
   * Removes occurrences of `value` (`count > 0` from head, `count < 0` from tail, `0` all).
   * Returns the number of elements removed.
   */
  async lRem(key: string, count: number, value: Buffer | string): Promise<number> {
    return this.callValue<number>('lRem', { key, count, value: toBuffer(value) });
  }

  /**
   * Returns the index of the first occurrence of `value` in the list, or `null`
   * if not found. The optional `count` is forwarded in the RPC request, though
   * this RPC returns a single index (or `null`).
   */
  async lPos(key: string, value: Buffer | string, count?: number): Promise<number | null> {
    const req: Record<string, unknown> = { key, value: toBuffer(value) };
    if (count != null) req.count = count;
    return this.callOptional<number>('lPos', req);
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
    return this.callOptional<Buffer>('lMove', { source, destination, srcLeft, dstLeft });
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
    return res.found ? { key: res.key, elements: res.elements } : null;
  }

  // hashes

  /** Sets one or more fields in a hash. Returns the number of new fields added. */
  async hSet(key: string, fields: Record<string, Buffer | string>): Promise<number> {
    return this.callValue<number>('hSet', buildHSetReq(key, fields));
  }

  /** Returns the value of `field` in a hash, or `null` if absent. */
  async hGet(key: string, field: string): Promise<Buffer | null> {
    return this.callOptional<Buffer>('hGet', { key, field });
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
    return this.callValue<number>('hDel', { key, fields });
  }

  /** Returns `true` if `field` exists in the hash. */
  async hExists(key: string, field: string): Promise<boolean> {
    return this.callValue<boolean>('hExists', { key, field });
  }

  /** Returns the number of fields in a hash. */
  async hLen(key: string): Promise<number> {
    return this.callValue<number>('hLen', { key });
  }

  /** Returns all field names in a hash. */
  async hKeys(key: string): Promise<string[]> {
    return this.callKeys('hKeys', { key });
  }

  /** Returns all field values in a hash. */
  async hVals(key: string): Promise<Buffer[]> {
    return (await this.call<{ values: Buffer[] }>('hVals', { key })).values;
  }

  /** Returns values for `fields` in a hash; missing fields are `null`. */
  async hmGet(key: string, fields: string[]): Promise<(Buffer | null)[]> {
    const res = await this.call<{ values: Array<{ value?: Buffer }> }>('hmGet', { key, fields });
    return res.values.map(v => v.value ?? null);
  }

  /** Increments the integer value of a hash field by `delta`. */
  async hIncrBy(key: string, field: string, delta: number): Promise<number> {
    return this.callValue<number>('hIncrBy', { key, field, delta });
  }

  /** Iterates over fields in a hash; complete when `cursor === 0`. */
  async hScan(key: string, cursor: number, opts: ScanOptions = {}): Promise<HScanPage> {
    const res = await this.call<{
      cursor: number;
      fields: Array<{ field: string; value: Buffer }>;
    }>('hScan', buildScanReq(cursor, opts, key));
    return { cursor: res.cursor, fields: fieldValuesToRecord(res.fields) };
  }

  /**
   * Returns random field(s) from the hash at `key`.
   * `count === undefined` returns a single field; `withValues = true` interleaves values.
   */
  async hrandfield(key: string, count?: number, withValues = false): Promise<Buffer[]> {
    const req = buildRandCountReq(key, { withValues }, count);
    const res = await this.call<{ values?: Buffer[] }>('hrandfield', req);
    return res.values ?? [];
  }

  // sets

  /** Adds members to a set. Returns the number of new members added. */
  async sAdd(key: string, ...members: string[]): Promise<number> {
    return this.callValue<number>('sAdd', { key, members });
  }

  /** Removes members from a set. Returns the number removed. */
  async sRem(key: string, ...members: string[]): Promise<number> {
    return this.callValue<number>('sRem', { key, members });
  }

  /** Returns all members of a set. */
  async sMembers(key: string): Promise<string[]> {
    return this.callKeys('sMembers', { key });
  }

  /** Returns `true` if `member` belongs to the set. */
  async sIsMember(key: string, member: string): Promise<boolean> {
    return this.callValue<boolean>('sIsMember', { key, member });
  }

  /** Returns the number of members in a set. */
  async sCard(key: string): Promise<number> {
    return this.callValue<number>('sCard', { key });
  }

  /** Returns the union of the given sets. */
  async sUnion(...keys: string[]): Promise<string[]> {
    return this.callKeys('sUnion', { keys });
  }

  /** Returns the intersection of the given sets. */
  async sInter(...keys: string[]): Promise<string[]> {
    return this.callKeys('sInter', { keys });
  }

  /** Returns members in the first set that are not in any subsequent set. */
  async sDiff(...keys: string[]): Promise<string[]> {
    return this.callKeys('sDiff', { keys });
  }

  /** Stores the union of `keys` at `destination`. Returns the number of elements stored. */
  async sUnionStore(destination: string, ...keys: string[]): Promise<number> {
    return this.callValue<number>('sUnionStore', { destination, keys });
  }

  /** Stores the intersection of `keys` at `destination`. Returns the number of elements stored. */
  async sInterStore(destination: string, ...keys: string[]): Promise<number> {
    return this.callValue<number>('sInterStore', { destination, keys });
  }

  /** Stores the difference of `keys` at `destination`. Returns the number of elements stored. */
  async sDiffStore(destination: string, ...keys: string[]): Promise<number> {
    return this.callValue<number>('sDiffStore', { destination, keys });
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
    return (await this.call<{ values: boolean[] }>('sMisMember', { key, members })).values;
  }

  /** Iterates over members of a set; complete when `cursor === 0`. */
  async sScan(key: string, cursor: number, opts: ScanOptions = {}): Promise<SScanPage> {
    const res = await this.call<{ cursor: number; members: string[] }>(
      'sScan',
      buildScanReq(cursor, opts, key),
    );
    return { cursor: res.cursor, members: res.members };
  }

  /** Atomically moves `member` from `source` to `destination`. */
  async smove(source: string, destination: string, member: string): Promise<boolean> {
    return this.callValue<boolean>('smove', { source, destination, member });
  }

  /** Returns the cardinality of the intersection of `keys` (`limit = 0` means unlimited). */
  async sintercard(keys: string[], limit = 0): Promise<number> {
    return this.callValue<number>('sintercard', { keys, limit });
  }

  // sorted sets

  /** Adds members to a sorted set. Returns the number added (or changed if `ch: true`). */
  async zAdd(key: string, members: ScoreMember[], opts: ZAddOptions = {}): Promise<number> {
    return this.callValue<number>('zAdd', buildZAddReq(key, members, opts));
  }

  /** Removes members from a sorted set. Returns the number removed. */
  async zRem(key: string, ...members: string[]): Promise<number> {
    return this.callValue<number>('zRem', { key, members });
  }

  /** Returns the score of `member`, or `null` if absent. */
  async zScore(key: string, member: string): Promise<number | null> {
    return this.callOptional<number>('zScore', { key, member });
  }

  /** Returns the 0-based ascending rank of `member`, or `null` if absent. */
  async zRank(key: string, member: string): Promise<number | null> {
    return this.callOptional<number>('zRank', { key, member });
  }

  /** Returns the 0-based descending rank of `member` (0 = highest score), or `null` if absent. */
  async zRevRank(key: string, member: string): Promise<number | null> {
    return this.callOptional<number>('zRevRank', { key, member });
  }

  /** Returns the number of members in a sorted set. */
  async zCard(key: string): Promise<number> {
    return this.callValue<number>('zCard', { key });
  }

  /** Returns members by rank in ascending order. */
  async zRange(key: string, start: number, stop: number, withScores = false): Promise<ScoreMember[]> {
    return this.callMembers('zRange', { key, start, stop, withScores });
  }

  /** Returns members by rank in descending order. */
  async zRevRange(key: string, start: number, stop: number, withScores = false): Promise<ScoreMember[]> {
    return this.callMembers('zRevRange', { key, start, stop, withScores });
  }

  /** Counts members with scores in `[min, max]` (supports `"-inf"`, `"+inf"`, `"(5"`). */
  async zCount(key: string, min: string, max: string): Promise<number> {
    return this.callValue<number>('zCount', { key, min, max });
  }

  /** Increments the score of `member` by `delta` and returns the new score. */
  async zIncrBy(key: string, delta: number, member: string): Promise<number> {
    return parseFloat(await this.callValue<string>('zIncrBy', { key, delta, member }));
  }

  /** Returns members with scores in `[min, max]` in ascending order. */
  async zRangeByScore(
    key: string,
    min: string,
    max: string,
    opts: ZRangeByScoreOptions = {},
  ): Promise<ScoreMember[]> {
    return this.callMembers('zRangeByScore', buildRangeByScoreReq(key, min, max, opts));
  }

  /** Returns members with scores in `[min, max]` in descending order (`max` before `min`). */
  async zRevRangeByScore(
    key: string,
    max: string,
    min: string,
    opts: ZRangeByScoreOptions = {},
  ): Promise<ScoreMember[]> {
    return this.callMembers('zRevRangeByScore', buildRangeByScoreReq(key, min, max, opts));
  }

  /** Removes and returns up to `count` members with the lowest scores. */
  async zPopMin(key: string, count = 1): Promise<ScoreMember[]> {
    return this.callMembers('zPopMin', { key, count });
  }

  /** Removes and returns up to `count` members with the highest scores. */
  async zPopMax(key: string, count = 1): Promise<ScoreMember[]> {
    return this.callMembers('zPopMax', { key, count });
  }

  /** Returns members in the first sorted set not present in any subsequent set. */
  async zDiff(keys: string[], withScores = false): Promise<ScoreMember[]> {
    return this.callMembers('zDiff', { keys, withScores });
  }

  /** Returns the intersection of the given sorted sets. */
  async zInter(keys: string[], withScores = false): Promise<ScoreMember[]> {
    return this.callMembers('zInter', { keys, withScores });
  }

  /** Returns the union of the given sorted sets. */
  async zUnion(keys: string[], withScores = false): Promise<ScoreMember[]> {
    return this.callMembers('zUnion', { keys, withScores });
  }

  /** Iterates over members of a sorted set; complete when `cursor === 0`. */
  async zScan(key: string, cursor: number, opts: ScanOptions = {}): Promise<ZScanPage> {
    const res = await this.call<{ cursor: number; members: ScoreMember[] }>(
      'zScan',
      buildScanReq(cursor, opts, key),
    );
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
    return res.found ? { key: res.key, members: res.members } : null;
  }

  /**
   * Returns random member(s) from the sorted set at `key`.
   * `count === undefined` returns a single member; `withScores = true` interleaves scores.
   */
  async zrandmember(key: string, count?: number, withScores = false): Promise<Buffer[]> {
    const req = buildRandCountReq(key, { withScores }, count);
    const res = await this.call<{ values?: Buffer[] }>('zrandmember', req);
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
    return this.callValue<boolean>('vAdd', buildVAddReq(key, element, vector, opts));
  }

  /** Adds multiple vectors to a vector set in one call. Returns the count added. */
  async vAddBatch(
    key: string,
    entries: VAddBatchEntry[],
    opts: VAddBatchOptions = {},
  ): Promise<number> {
    const req: Record<string, unknown> = { key, entries };
    applyVAddOptions(req, opts);
    return this.callValue<number>('vAddBatch', req);
  }

  /** Searches for the `count` nearest neighbors to `query`, closest first. */
  async vSim(
    key: string,
    query: number[],
    count: number,
    opts: VSimOptions = {},
  ): Promise<VSimResult[]> {
    return (await this.call<{ results: VSimResult[] }>('vSim', buildVSimReq(key, query, count, opts))).results;
  }

  /** Removes an element from a vector set. Returns `true` if removed. */
  async vRem(key: string, element: string): Promise<boolean> {
    return this.callValue<boolean>('vRem', { key, element });
  }

  /** Returns the stored vector for `element` (`exists: false` if absent). */
  async vGet(key: string, element: string): Promise<VGetResult> {
    const res = await this.call<{ exists?: boolean; vector?: number[] }>('vGet', { key, element });
    return { exists: res.exists ?? false, vector: res.vector ?? [] };
  }

  /** Returns the number of elements in a vector set. */
  async vCard(key: string): Promise<number> {
    return this.callValue<number>('vCard', { key });
  }

  /** Returns the dimensionality of vectors in the set. */
  async vDim(key: string): Promise<number> {
    return this.callValue<number>('vDim', { key });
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
    return this.callValue<number>('publish', { channel, message: toBuffer(message) });
  }

  /**
   * Subscribes to exact `channels` and/or glob `patterns`. Yields events until
   * the stream ends or the caller breaks out of the loop (which cancels the RPC).
   *
   * Long-lived subscriptions do not inherit the client's default `timeoutMs`;
   * pass `opts.timeoutMs` explicitly to bound the stream lifetime.
   */
  async *subscribe(
    channels: string[],
    patterns: string[] = [],
    opts: SubscribeOptions = {},
  ): AsyncIterable<SubscribeEvent> {
    const callOpts = deadlineCallOptions(validateTimeoutMs(opts.timeoutMs));
    const call = callOpts
      ? this.stub.subscribe({ channels, patterns }, this.meta, callOpts)
      : this.stub.subscribe({ channels, patterns }, this.meta);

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
    return this.callKeys('pubSubChannels', req);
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
    return this.callValue<number>('pubSubNumPat', {});
  }

  // server

  /** Sends a PING. Returns `"PONG"` by default, or echoes `message` if provided. */
  async ping(message?: string): Promise<string> {
    return (await this.call<{ message: string }>('ping', buildPingReq(message))).message;
  }

  /** Echoes `message` back from the server. */
  async echo(message: string): Promise<string> {
    return (await this.call<{ message: string }>('echo', { message })).message;
  }

  /** Removes all keys from the active database. Pass `true` for a background flush. */
  async flushDb(async_ = false): Promise<void> {
    await this.call('flushDb', { async: async_ });
  }

  /** Returns the total number of keys across all shards. */
  async dbSize(): Promise<number> {
    return this.callValue<number>('dbSize', {});
  }

  /** Returns server statistics as a multi-line string, optionally filtered by `section`. */
  async info(section?: string): Promise<string> {
    const req: Record<string, unknown> = {};
    if (section != null) req.section = section;
    return (await this.call<{ info: string }>('info', req)).info;
  }

  /** Triggers an asynchronous snapshot to disk and returns the server's status message. */
  async bgSave(): Promise<string> {
    return (await this.call<{ status: string }>('bgSave', {})).status;
  }

  /** Triggers an asynchronous AOF rewrite and returns the server's status message. */
  async bgRewriteAof(): Promise<string> {
    return (await this.call<{ status: string }>('bgRewriteAof', {})).status;
  }

  /** Returns the current server time. */
  async time(): Promise<TimeResult> {
    const res = await this.call<{ seconds: number; microseconds: number }>('time', {});
    return { seconds: res.seconds, microseconds: res.microseconds };
  }

  /** Returns the Unix timestamp of the last successful BGSAVE. */
  async lastSave(): Promise<number> {
    return this.callValue<number>('lastSave', {});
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
    return this.callValue<number>('slowLogLen', {});
  }

  /** Clears all entries from the slow log. */
  async slowLogReset(): Promise<void> {
    await this.call('slowLogReset', {});
  }
}
