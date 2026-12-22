import * as grpc from '@grpc/grpc-js';

import { EmberError, wrapGrpcError } from './errors';
import {
  buildHSetReq,
  buildMSetReq,
  buildPingReq,
  buildSetReq,
  buildVAddReq,
  buildVSimReq,
  buildZAddReq,
  fieldValuesToRecord,
  toBuffer,
} from './proto';
import type {
  PipelineExecOptions,
  ScoreMember,
  SetOptions,
  VAddOptions,
  VSimOptions,
  VSimResult,
  ZAddOptions,
} from './types';

function pipelineKindToGrpcCode(kind: string): number | undefined {
  switch (kind) {
    case 'ERROR_KIND_WRONG_TYPE':
      return grpc.status.FAILED_PRECONDITION;
    case 'ERROR_KIND_OUT_OF_MEMORY':
      return grpc.status.RESOURCE_EXHAUSTED;
    case 'ERROR_KIND_INVALID_ARGUMENT':
      return grpc.status.INVALID_ARGUMENT;
    case 'ERROR_KIND_INTERNAL':
      return grpc.status.INTERNAL;
    default:
      return undefined;
  }
}

/**
 * Application-level error returned for a single command inside a pipeline batch
 * (e.g. `ERROR_KIND_WRONG_TYPE` or `ERROR_KIND_INVALID_ARGUMENT`).
 */
export class PipelineError extends EmberError {
  constructor(message: string, kind = 'ERROR_KIND_UNSPECIFIED') {
    super(message, {
      kind,
      grpcCode: pipelineKindToGrpcCode(kind),
      details: message,
    });
  }
}

interface RawPipelineResponse {
  id: number;
  result?: string;
  error?: { message: string; kind: string };
  [key: string]: unknown;
}

interface PipelineEntry {
  command: Record<string, unknown>;
  decode: (resp: RawPipelineResponse) => unknown;
}

type StreamOpener = (
  callOpts?: grpc.CallOptions,
) => grpc.ClientDuplexStream<Record<string, unknown>, RawPipelineResponse>;

function expectField<T>(resp: RawPipelineResponse, field: string): T {
  const active = resp.result;
  if (active != null && active !== field) {
    throw new Error(`ember pipeline: expected '${field}' response, got '${active}'`);
  }
  const value = resp[field];
  if (value === undefined) {
    throw new Error(`ember pipeline: missing '${field}' field in response`);
  }
  return value as T;
}

const decodeInt = (resp: RawPipelineResponse): number =>
  expectField<{ value: number }>(resp, 'intVal').value;

const decodeBool = (resp: RawPipelineResponse): boolean =>
  expectField<{ value: boolean }>(resp, 'boolVal').value;

const decodeGet = (resp: RawPipelineResponse): Buffer | null =>
  expectField<{ value?: Buffer }>(resp, 'get').value ?? null;

const decodeDel = (resp: RawPipelineResponse): number =>
  expectField<{ deleted: number }>(resp, 'del').deleted;

const decodeTtl = (resp: RawPipelineResponse): number =>
  expectField<{ value: number }>(resp, 'ttl').value;

/**
 * Batches multiple commands over a single bidirectional gRPC `Pipeline` stream.
 *
 * ```ts
 * const results = await client
 *   .pipeline()
 *   .set('k1', 'v1')
 *   .get('k1')
 *   .incr('counter')
 *   .exec();
 * ```
 */
export class Pipeline {
  private readonly openStream: StreamOpener;
  private entries: PipelineEntry[] = [];

  constructor(openStream: StreamOpener) {
    this.openStream = openStream;
  }

  /** Number of commands currently queued in this pipeline. */
  get length(): number {
    return this.entries.length;
  }

  /** Discards all queued commands without executing them. */
  reset(): this {
    this.entries = [];
    return this;
  }

  private queue(command: Record<string, unknown>, decode: (resp: RawPipelineResponse) => unknown): this {
    this.entries.push({ command, decode });
    return this;
  }

  /**
   * Queues any raw `PipelineRequest` command oneof object (e.g.
   * `{ copy: { source: 'a', destination: 'b', replace: true } }`) and returns
   * the raw decoded `PipelineResponse` message in the results array.
   */
  raw(command: Record<string, unknown>): this {
    return this.queue(command, resp => resp);
  }

  /**
   * Sends all queued commands over a single bidirectional `Pipeline` stream and
   * resolves with decoded results in submission order.
   *
   * By default (`throwOnError: true`), rejects with the first `PipelineError`
   * after draining the stream. Pass `{ throwOnError: false }` to receive
   * `PipelineError` instances inline in the returned array.
   */
  exec(opts: PipelineExecOptions = {}): Promise<unknown[]> {
    let callOpts: grpc.CallOptions | undefined;
    if (opts.timeoutMs !== undefined) {
      if (
        typeof opts.timeoutMs !== 'number' ||
        !Number.isFinite(opts.timeoutMs) ||
        opts.timeoutMs <= 0
      ) {
        return Promise.reject(
          new RangeError(`timeoutMs must be a positive finite number, got ${opts.timeoutMs}`),
        );
      }
      callOpts = { deadline: new Date(Date.now() + opts.timeoutMs) };
    }

    const entries = this.entries;
    this.entries = [];
    if (entries.length === 0) {
      return Promise.resolve([]);
    }

    const throwOnError = opts.throwOnError ?? true;
    let stream: grpc.ClientDuplexStream<Record<string, unknown>, RawPipelineResponse>;
    try {
      stream = this.openStream(callOpts);
    } catch (err) {
      return Promise.reject(wrapGrpcError(err));
    }

    return new Promise<unknown[]>((resolve, reject) => {
      const results = new Array<unknown>(entries.length);
      const seen = new Array<boolean>(entries.length).fill(false);
      let firstError: PipelineError | null = null;
      let settled = false;

      const fail = (err: Error) => {
        if (settled) return;
        settled = true;
        if (typeof stream.cancel === 'function') {
          stream.cancel();
        }
        reject(err);
      };

      stream.on('data', (resp: RawPipelineResponse) => {
        if (settled) return;
        const id = resp.id;
        if (!Number.isInteger(id) || id < 1 || id > entries.length) {
          fail(new Error(`ember pipeline: unexpected response id ${id}`));
          return;
        }
        const idx = id - 1;
        seen[idx] = true;

        if (resp.result === 'error' || (resp.result === undefined && resp.error != null)) {
          const err = new PipelineError(
            resp.error?.message ?? 'pipeline command failed',
            resp.error?.kind ?? 'ERROR_KIND_UNSPECIFIED',
          );
          results[idx] = err;
          if (!firstError) firstError = err;
          return;
        }

        try {
          results[idx] = entries[idx].decode(resp);
        } catch (err) {
          fail(err instanceof Error ? err : new Error(String(err)));
        }
      });

      stream.on('error', (err: Error) => {
        if (settled) return;
        settled = true;
        reject(wrapGrpcError(err));
      });

      stream.on('end', () => {
        if (settled) return;
        for (let i = 0; i < seen.length; i++) {
          if (!seen[i]) {
            settled = true;
            reject(new Error(`ember pipeline: missing response for command ${i + 1}`));
            return;
          }
        }
        settled = true;
        if (throwOnError && firstError) {
          reject(firstError);
        } else {
          resolve(results);
        }
      });

      // Write with backpressure awareness so large batches do not deadlock.
      let writeIdx = 0;
      const pumpWrites = () => {
        try {
          while (!settled && writeIdx < entries.length) {
            const payload = { ...entries[writeIdx].command, id: writeIdx + 1 };
            writeIdx++;
            if (!stream.write(payload)) {
              stream.once('drain', pumpWrites);
              return;
            }
          }
          if (!settled) {
            stream.end();
          }
        } catch (err) {
          fail(wrapGrpcError(err));
        }
      };
      pumpWrites();
    });
  }

  // strings

  get(key: string): this {
    return this.queue({ get: { key } }, decodeGet);
  }

  set(key: string, value: Buffer | string, opts: SetOptions = {}): this {
    return this.queue({ set: buildSetReq(key, value, opts) }, resp => expectField<{ ok: boolean }>(resp, 'set').ok);
  }

  mGet(keys: string[]): this {
    return this.queue({ mget: { keys } }, resp =>
      expectField<{ values: Array<{ value?: Buffer }> }>(resp, 'mget').values.map(v => v.value ?? null),
    );
  }

  mSet(entries: Record<string, Buffer | string>): this {
    return this.queue({ mset: buildMSetReq(entries) }, resp => {
      expectField(resp, 'mset');
      return undefined;
    });
  }

  incr(key: string): this {
    return this.queue({ incr: { key } }, decodeInt);
  }

  incrBy(key: string, delta: number): this {
    return this.queue({ incrBy: { key, delta } }, decodeInt);
  }

  decr(key: string): this {
    return this.queue({ decr: { key } }, decodeInt);
  }

  decrBy(key: string, delta: number): this {
    return this.queue({ decrBy: { key, delta } }, decodeInt);
  }

  incrByFloat(key: string, delta: number): this {
    return this.queue({ incrByFloat: { key, delta } }, resp =>
      parseFloat(expectField<{ value: string }>(resp, 'floatVal').value),
    );
  }

  append(key: string, value: Buffer | string): this {
    return this.queue({ append: { key, value: toBuffer(value) } }, decodeInt);
  }

  strlen(key: string): this {
    return this.queue({ strlen: { key } }, decodeInt);
  }

  // keys

  del(...keys: string[]): this {
    return this.queue({ del: { keys } }, decodeDel);
  }

  unlink(...keys: string[]): this {
    return this.queue({ unlink: { keys } }, decodeDel);
  }

  exists(...keys: string[]): this {
    return this.queue({ exists: { keys } }, decodeInt);
  }

  expire(key: string, seconds: number): this {
    return this.queue({ expire: { key, seconds } }, decodeBool);
  }

  pExpire(key: string, milliseconds: number): this {
    return this.queue({ pexpire: { key, milliseconds } }, decodeBool);
  }

  persist(key: string): this {
    return this.queue({ persist: { key } }, decodeBool);
  }

  ttl(key: string): this {
    return this.queue({ ttl: { key } }, decodeTtl);
  }

  pTtl(key: string): this {
    return this.queue({ pttl: { key } }, decodeTtl);
  }

  type(key: string): this {
    return this.queue({ type: { key } }, resp => expectField<{ typeName: string }>(resp, 'type').typeName);
  }

  // lists

  lPush(key: string, ...values: (Buffer | string)[]): this {
    return this.queue({ lpush: { key, values: values.map(toBuffer) } }, decodeInt);
  }

  rPush(key: string, ...values: (Buffer | string)[]): this {
    return this.queue({ rpush: { key, values: values.map(toBuffer) } }, decodeInt);
  }

  lPop(key: string): this {
    return this.queue({ lpop: { key } }, decodeGet);
  }

  rPop(key: string): this {
    return this.queue({ rpop: { key } }, decodeGet);
  }

  lRange(key: string, start: number, stop: number): this {
    return this.queue({ lrange: { key, start, stop } }, resp =>
      expectField<{ values: Buffer[] }>(resp, 'array').values,
    );
  }

  lLen(key: string): this {
    return this.queue({ llen: { key } }, decodeInt);
  }

  // hashes

  hSet(key: string, fields: Record<string, Buffer | string>): this {
    return this.queue({ hset: buildHSetReq(key, fields) }, decodeInt);
  }

  hGet(key: string, field: string): this {
    return this.queue({ hget: { key, field } }, decodeGet);
  }

  hGetAll(key: string): this {
    return this.queue({ hgetall: { key } }, resp =>
      fieldValuesToRecord(expectField<{ fields: Array<{ field: string; value: Buffer }> }>(resp, 'hash').fields),
    );
  }

  hDel(key: string, ...fields: string[]): this {
    return this.queue({ hdel: { key, fields } }, decodeInt);
  }

  hIncrBy(key: string, field: string, delta: number): this {
    return this.queue({ hincrBy: { key, field, delta } }, decodeInt);
  }

  // sets

  sAdd(key: string, ...members: string[]): this {
    return this.queue({ sadd: { key, members } }, decodeInt);
  }

  sRem(key: string, ...members: string[]): this {
    return this.queue({ srem: { key, members } }, decodeInt);
  }

  sMembers(key: string): this {
    return this.queue({ smembers: { key } }, resp => expectField<{ keys: string[] }>(resp, 'keys').keys);
  }

  sIsMember(key: string, member: string): this {
    return this.queue({ sismember: { key, member } }, decodeBool);
  }

  sCard(key: string): this {
    return this.queue({ scard: { key } }, decodeInt);
  }

  // sorted sets

  zAdd(key: string, members: ScoreMember[], opts: ZAddOptions = {}): this {
    return this.queue({ zadd: buildZAddReq(key, members, opts) }, decodeInt);
  }

  zRem(key: string, ...members: string[]): this {
    return this.queue({ zrem: { key, members } }, decodeInt);
  }

  zScore(key: string, member: string): this {
    return this.queue({ zscore: { key, member } }, resp =>
      expectField<{ value?: number }>(resp, 'optionalFloat').value ?? null,
    );
  }

  zRank(key: string, member: string): this {
    return this.queue({ zrank: { key, member } }, resp =>
      expectField<{ value?: number }>(resp, 'optionalInt').value ?? null,
    );
  }

  zCard(key: string): this {
    return this.queue({ zcard: { key } }, decodeInt);
  }

  zRange(key: string, start: number, stop: number, withScores = false): this {
    return this.queue({ zrange: { key, start, stop, withScores } }, resp =>
      expectField<{ members: ScoreMember[] }>(resp, 'zrange').members,
    );
  }

  // vectors

  vAdd(key: string, element: string, vector: number[], opts: VAddOptions = {}): this {
    return this.queue({ vadd: buildVAddReq(key, element, vector, opts) }, decodeBool);
  }

  vSim(key: string, query: number[], count: number, opts: VSimOptions = {}): this {
    return this.queue({ vsim: buildVSimReq(key, query, count, opts) }, resp =>
      expectField<{ results: VSimResult[] }>(resp, 'vsim').results,
    );
  }

  // pub/sub & server

  publish(channel: string, message: Buffer | string): this {
    return this.queue({ publish: { channel, message: toBuffer(message) } }, decodeInt);
  }

  ping(message?: string): this {
    return this.queue({ ping: buildPingReq(message) }, resp =>
      expectField<{ message: string }>(resp, 'ping').message,
    );
  }

  echo(message: string): this {
    return this.queue({ echo: { message } }, resp => expectField<{ message: string }>(resp, 'echo').message);
  }

  dbSize(): this {
    return this.queue({ dbsize: {} }, decodeInt);
  }
}
