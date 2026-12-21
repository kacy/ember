import * as grpc from '@grpc/grpc-js';

import { EmberError, wrapGrpcError } from './errors';
import type {
  PipelineExecOptions,
  ScoreMember,
  SetOptions,
  VAddOptions,
  VSimOptions,
  VSimResult,
  ZAddOptions,
} from './types';

function toBuffer(value: Buffer | string): Buffer {
  return Buffer.isBuffer(value) ? value : Buffer.from(value);
}

function fieldValuesToRecord(fields: Array<{ field: string; value: Buffer }>): Record<string, Buffer> {
  const result: Record<string, Buffer> = {};
  for (const fv of fields) {
    result[fv.field] = fv.value;
  }
  return result;
}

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
    this.name = 'PipelineError';
  }
}

interface RawPipelineResponse {
  id: number;
  result?: string;
  error?: { message: string; kind: string };
  [key: string]: any;
}

interface PipelineEntry {
  command: Record<string, unknown>;
  decode: (resp: RawPipelineResponse) => unknown;
}

type StreamOpener = () => grpc.ClientDuplexStream<Record<string, unknown>, RawPipelineResponse>;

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
    const entries = this.entries;
    this.entries = [];
    if (entries.length === 0) {
      return Promise.resolve([]);
    }

    const throwOnError = opts.throwOnError ?? true;
    let stream: grpc.ClientDuplexStream<Record<string, unknown>, RawPipelineResponse>;
    try {
      stream = this.openStream();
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
        while (!settled && writeIdx < entries.length) {
          const payload = { id: writeIdx + 1, ...entries[writeIdx].command };
          writeIdx++;
          if (!stream.write(payload)) {
            stream.once('drain', pumpWrites);
            return;
          }
        }
        if (!settled) {
          stream.end();
        }
      };
      pumpWrites();
    });
  }

  // strings

  get(key: string): this {
    return this.queue({ get: { key } }, resp => expectField<{ value?: Buffer }>(resp, 'get').value ?? null);
  }

  set(key: string, value: Buffer | string, opts: SetOptions = {}): this {
    const req: Record<string, unknown> = { key, value: toBuffer(value) };
    if (opts.ex) req.expireSeconds = opts.ex;
    if (opts.px) req.expireMillis = opts.px;
    if (opts.nx) req.nx = true;
    if (opts.xx) req.xx = true;
    return this.queue({ set: req }, resp => expectField<{ ok: boolean }>(resp, 'set').ok);
  }

  mGet(keys: string[]): this {
    return this.queue({ mget: { keys } }, resp =>
      expectField<{ values: Array<{ value?: Buffer }> }>(resp, 'mget').values.map(v => v.value ?? null),
    );
  }

  mSet(entries: Record<string, Buffer | string>): this {
    const pairs = Object.entries(entries).map(([key, value]) => ({
      key,
      value: toBuffer(value),
    }));
    return this.queue({ mset: { pairs } }, resp => {
      expectField(resp, 'mset');
      return undefined;
    });
  }

  incr(key: string): this {
    return this.queue({ incr: { key } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  incrBy(key: string, delta: number): this {
    return this.queue({ incrBy: { key, delta } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  decr(key: string): this {
    return this.queue({ decr: { key } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  decrBy(key: string, delta: number): this {
    return this.queue({ decrBy: { key, delta } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  incrByFloat(key: string, delta: number): this {
    return this.queue({ incrByFloat: { key, delta } }, resp =>
      parseFloat(expectField<{ value: string }>(resp, 'floatVal').value),
    );
  }

  append(key: string, value: Buffer | string): this {
    return this.queue({ append: { key, value: toBuffer(value) } }, resp =>
      expectField<{ value: number }>(resp, 'intVal').value,
    );
  }

  strlen(key: string): this {
    return this.queue({ strlen: { key } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  // keys

  del(...keys: string[]): this {
    return this.queue({ del: { keys } }, resp => expectField<{ deleted: number }>(resp, 'del').deleted);
  }

  unlink(...keys: string[]): this {
    return this.queue({ unlink: { keys } }, resp => expectField<{ deleted: number }>(resp, 'del').deleted);
  }

  exists(...keys: string[]): this {
    return this.queue({ exists: { keys } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  expire(key: string, seconds: number): this {
    return this.queue({ expire: { key, seconds } }, resp => expectField<{ value: boolean }>(resp, 'boolVal').value);
  }

  pExpire(key: string, milliseconds: number): this {
    return this.queue({ pexpire: { key, milliseconds } }, resp =>
      expectField<{ value: boolean }>(resp, 'boolVal').value,
    );
  }

  persist(key: string): this {
    return this.queue({ persist: { key } }, resp => expectField<{ value: boolean }>(resp, 'boolVal').value);
  }

  ttl(key: string): this {
    return this.queue({ ttl: { key } }, resp => expectField<{ value: number }>(resp, 'ttl').value);
  }

  pTtl(key: string): this {
    return this.queue({ pttl: { key } }, resp => expectField<{ value: number }>(resp, 'ttl').value);
  }

  type(key: string): this {
    return this.queue({ type: { key } }, resp => expectField<{ typeName: string }>(resp, 'type').typeName);
  }

  // lists

  lPush(key: string, ...values: (Buffer | string)[]): this {
    return this.queue({ lpush: { key, values: values.map(toBuffer) } }, resp =>
      expectField<{ value: number }>(resp, 'intVal').value,
    );
  }

  rPush(key: string, ...values: (Buffer | string)[]): this {
    return this.queue({ rpush: { key, values: values.map(toBuffer) } }, resp =>
      expectField<{ value: number }>(resp, 'intVal').value,
    );
  }

  lPop(key: string): this {
    return this.queue({ lpop: { key } }, resp => expectField<{ value?: Buffer }>(resp, 'get').value ?? null);
  }

  rPop(key: string): this {
    return this.queue({ rpop: { key } }, resp => expectField<{ value?: Buffer }>(resp, 'get').value ?? null);
  }

  lRange(key: string, start: number, stop: number): this {
    return this.queue({ lrange: { key, start, stop } }, resp =>
      expectField<{ values: Buffer[] }>(resp, 'array').values,
    );
  }

  lLen(key: string): this {
    return this.queue({ llen: { key } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  // hashes

  hSet(key: string, fields: Record<string, Buffer | string>): this {
    const fieldValues = Object.entries(fields).map(([field, value]) => ({
      field,
      value: toBuffer(value),
    }));
    return this.queue({ hset: { key, fields: fieldValues } }, resp =>
      expectField<{ value: number }>(resp, 'intVal').value,
    );
  }

  hGet(key: string, field: string): this {
    return this.queue({ hget: { key, field } }, resp => expectField<{ value?: Buffer }>(resp, 'get').value ?? null);
  }

  hGetAll(key: string): this {
    return this.queue({ hgetall: { key } }, resp =>
      fieldValuesToRecord(expectField<{ fields: Array<{ field: string; value: Buffer }> }>(resp, 'hash').fields),
    );
  }

  hDel(key: string, ...fields: string[]): this {
    return this.queue({ hdel: { key, fields } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  hIncrBy(key: string, field: string, delta: number): this {
    return this.queue({ hincrBy: { key, field, delta } }, resp =>
      expectField<{ value: number }>(resp, 'intVal').value,
    );
  }

  // sets

  sAdd(key: string, ...members: string[]): this {
    return this.queue({ sadd: { key, members } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  sRem(key: string, ...members: string[]): this {
    return this.queue({ srem: { key, members } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  sMembers(key: string): this {
    return this.queue({ smembers: { key } }, resp => expectField<{ keys: string[] }>(resp, 'keys').keys);
  }

  sIsMember(key: string, member: string): this {
    return this.queue({ sismember: { key, member } }, resp => expectField<{ value: boolean }>(resp, 'boolVal').value);
  }

  sCard(key: string): this {
    return this.queue({ scard: { key } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  // sorted sets

  zAdd(key: string, members: ScoreMember[], opts: ZAddOptions = {}): this {
    const req: Record<string, unknown> = { key, members };
    if (opts.nx) req.nx = true;
    if (opts.xx) req.xx = true;
    if (opts.gt) req.gt = true;
    if (opts.lt) req.lt = true;
    if (opts.ch) req.ch = true;
    return this.queue({ zadd: req }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  zRem(key: string, ...members: string[]): this {
    return this.queue({ zrem: { key, members } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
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
    return this.queue({ zcard: { key } }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }

  zRange(key: string, start: number, stop: number, withScores = false): this {
    return this.queue({ zrange: { key, start, stop, withScores } }, resp =>
      expectField<{ members: ScoreMember[] }>(resp, 'zrange').members,
    );
  }

  // vectors

  vAdd(key: string, element: string, vector: number[], opts: VAddOptions = {}): this {
    const req: Record<string, unknown> = { key, element, vector };
    if (opts.metric) req.metric = opts.metric;
    if (opts.quantization) req.quantization = opts.quantization;
    if (opts.connectivity != null) req.connectivity = opts.connectivity;
    if (opts.efConstruction != null) req.efConstruction = opts.efConstruction;
    return this.queue({ vadd: req }, resp => expectField<{ value: boolean }>(resp, 'boolVal').value);
  }

  vSim(key: string, query: number[], count: number, opts: VSimOptions = {}): this {
    const req: Record<string, unknown> = { key, query, count };
    if (opts.efSearch != null) req.efSearch = opts.efSearch;
    return this.queue({ vsim: req }, resp => expectField<{ results: VSimResult[] }>(resp, 'vsim').results);
  }

  // pub/sub & server

  publish(channel: string, message: Buffer | string): this {
    return this.queue({ publish: { channel, message: toBuffer(message) } }, resp =>
      expectField<{ value: number }>(resp, 'intVal').value,
    );
  }

  ping(message?: string): this {
    const req: Record<string, unknown> = {};
    if (message != null) req.message = message;
    return this.queue({ ping: req }, resp => expectField<{ message: string }>(resp, 'ping').message);
  }

  echo(message: string): this {
    return this.queue({ echo: { message } }, resp => expectField<{ message: string }>(resp, 'echo').message);
  }

  dbSize(): this {
    return this.queue({ dbsize: {} }, resp => expectField<{ value: number }>(resp, 'intVal').value);
  }
}
