'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { PassThrough } = require('node:stream');

const { EmberClient, EmberError, PipelineError, UnavailableError } = require('../dist');
const { toBuffer } = require('../dist/client');

function createMockedClient(options = {}, handlers = {}) {
  const client = new EmberClient('localhost:0', options);
  const calls = [];
  let closed = false;

  const mockStub = new Proxy(
    {
      close() {
        closed = true;
      },
    },
    {
      get(target, prop) {
        if (prop in target) return target[prop];
        return (req, meta, cb) => {
          calls.push({ method: prop, req, meta });
          const handler = handlers[prop];
          if (typeof cb === 'function') {
            if (!handler) {
              cb(new Error(`unhandled mock rpc: ${String(prop)}`));
              return;
            }
            try {
              const res = handler(req, meta);
              cb(null, res);
            } catch (err) {
              cb(err);
            }
            return;
          }
          if (!handler) {
            throw new Error(`unhandled mock stream rpc: ${String(prop)}`);
          }
          return handler(req, meta);
        };
      },
    },
  );

  // Swap the real stub out cleanly before any RPC is invoked.
  client.close();
  client.stub = mockStub;

  return {
    client,
    calls,
    isClosed: () => closed,
  };
}

test('toBuffer converts strings and preserves Buffer instances', () => {
  const fromStr = toBuffer('hello');
  assert.ok(Buffer.isBuffer(fromStr));
  assert.equal(fromStr.toString(), 'hello');

  const raw = Buffer.from([0xde, 0xad, 0xbe, 0xef]);
  assert.strictEqual(toBuffer(raw), raw);
});

test('constructor configures auth metadata and close delegates to stub', async () => {
  const noAuth = createMockedClient({}, { ping: () => ({ message: 'PONG' }) });
  assert.equal(await noAuth.client.ping(), 'PONG');
  assert.deepEqual(noAuth.calls[0].meta.getMap(), {});
  noAuth.client.close();
  assert.equal(noAuth.isClosed(), true);

  const passOnly = createMockedClient(
    { password: 'secret' },
    { ping: () => ({ message: 'PONG' }) },
  );
  await passOnly.client.ping();
  assert.deepEqual(passOnly.calls[0].meta.getMap(), { authorization: 'secret' });

  const acl = createMockedClient(
    { username: 'alice', password: 'secret' },
    { ping: () => ({ message: 'PONG' }) },
  );
  await acl.client.ping();
  assert.deepEqual(acl.calls[0].meta.getMap(), {
    username: 'alice',
    authorization: 'secret',
  });

  const userWithoutPass = createMockedClient(
    { username: 'alice' },
    { ping: () => ({ message: 'PONG' }) },
  );
  await userWithoutPass.client.ping();
  assert.deepEqual(userWithoutPass.calls[0].meta.getMap(), {});
});

test('constructor accepts tls option without throwing', () => {
  const client = new EmberClient('localhost:0', { tls: true });
  client.close();
});

test('set and get handle Buffer conversion, options, and missing keys', async () => {
  const { client, calls } = createMockedClient(
    {},
    {
      set: () => ({ ok: true }),
      get: req => (req.key === 'present' ? { value: Buffer.from('val') } : {}),
    },
  );

  const ok = await client.set('k', 'hello', { ex: 30, nx: true });
  assert.equal(ok, true);
  assert.deepEqual(calls[0].req, {
    key: 'k',
    value: Buffer.from('hello'),
    expireSeconds: 30,
    nx: true,
  });

  assert.deepEqual(await client.get('present'), Buffer.from('val'));
  assert.equal(await client.get('missing'), null);
});

test('bitcount and bitpos share range mapping with BYTE default', async () => {
  const { client, calls } = createMockedClient(
    {},
    {
      bitcount: () => ({ value: 5 }),
      bitpos: () => ({ value: 3 }),
    },
  );

  assert.equal(await client.bitcount('bm'), 5);
  assert.deepEqual(calls[0].req, { key: 'bm' });

  assert.equal(await client.bitcount('bm', { start: 0, end: 1 }), 5);
  assert.deepEqual(calls[1].req, {
    key: 'bm',
    hasRange: true,
    start: 0,
    end: 1,
    unit: 'BYTE',
  });

  assert.equal(await client.bitpos('bm', 1, { start: 8, end: 15, unit: 'BIT' }), 3);
  assert.deepEqual(calls[2].req, {
    key: 'bm',
    bit: 1,
    hasRange: true,
    start: 8,
    end: 15,
    unit: 'BIT',
  });
});

test('hGetAll and hScan convert FieldValue arrays to records', async () => {
  const { client, calls } = createMockedClient(
    {},
    {
      hGetAll: () => ({
        fields: [
          { field: 'a', value: Buffer.from('1') },
          { field: 'b', value: Buffer.from('2') },
        ],
      }),
      hScan: () => ({
        cursor: 42,
        fields: [{ field: 'k', value: Buffer.from('v') }],
      }),
    },
  );

  assert.deepEqual(await client.hGetAll('h'), {
    a: Buffer.from('1'),
    b: Buffer.from('2'),
  });

  const page = await client.hScan('h', 0, { pattern: 'k*', count: 10 });
  assert.deepEqual(calls[1].req, { key: 'h', cursor: 0, count: 10, pattern: 'k*' });
  assert.deepEqual(page, { cursor: 42, fields: { k: Buffer.from('v') } });
});

test('sorted sets, vectors, slowlog, and pop helpers map requests and responses', async () => {
  const { client, calls } = createMockedClient(
    {},
    {
      zAdd: () => ({ value: 2 }),
      zRange: () => ({
        members: [
          { member: 'a', score: 1 },
          { member: 'b', score: 2 },
        ],
      }),
      zmpop: req =>
        req.keys[0] === 'empty'
          ? { found: false, key: '', members: [] }
          : { found: true, key: 'z', members: [{ member: 'a', score: 1 }] },
      lmpop: () => ({ found: false, key: '', elements: [] }),
      hrandfield: () => ({ values: [Buffer.from('f1')] }),
      vAdd: () => ({ value: true }),
      vAddBatch: () => ({ value: 2 }),
      vSim: () => ({ results: [{ element: 'doc1', distance: 0.125 }] }),
      vInfo: () => ({
        exists: true,
        info: [{ field: 'dim', value: Buffer.from('3') }],
      }),
      slowLogGet: () => ({
        entries: [{ id: 7, timestampUnix: 1700000000, durationMicros: 250, command: 'GET k' }],
      }),
      pubSubNumSub: () => ({
        counts: [{ channel: 'news', count: 3 }],
      }),
    },
  );

  assert.equal(
    await client.zAdd('z', [{ member: 'a', score: 1 }], { nx: true, ch: true }),
    2,
  );
  assert.deepEqual(calls[0].req, {
    key: 'z',
    members: [{ member: 'a', score: 1 }],
    nx: true,
    ch: true,
  });

  assert.deepEqual(await client.zRange('z', 0, -1, true), [
    { member: 'a', score: 1 },
    { member: 'b', score: 2 },
  ]);
  assert.equal(await client.zmpop(['empty'], true), null);
  assert.deepEqual(await client.zmpop(['z'], true, 1), {
    key: 'z',
    members: [{ member: 'a', score: 1 }],
  });
  assert.equal(await client.lmpop(['l'], true), null);

  await client.hrandfield('h', 2, true);
  assert.deepEqual(calls[5].req, { key: 'h', withValues: true, hasCount: true, count: 2 });

  const vOpts = {
    metric: 'VECTOR_METRIC_EUCLIDEAN',
    quantization: 'VECTOR_QUANTIZATION_F16',
    connectivity: 32,
    efConstruction: 128,
  };
  assert.equal(await client.vAdd('v', 'e1', [1, 2], vOpts), true);
  assert.equal(
    await client.vAddBatch('v', [{ element: 'e2', vector: [3, 4] }], vOpts),
    2,
  );
  assert.equal(calls[6].req.metric, 'VECTOR_METRIC_EUCLIDEAN');
  assert.equal(calls[7].req.efConstruction, 128);

  assert.deepEqual(await client.vSim('v', [1, 2], 5, { efSearch: 64 }), [
    { element: 'doc1', distance: 0.125 },
  ]);
  assert.deepEqual(await client.vInfo('v'), { exists: true, info: { dim: '3' } });
  assert.deepEqual(await client.slowLogGet(10), [
    { id: 7, timestamp: 1700000000, durationMicros: 250, command: 'GET k' },
  ]);
  assert.deepEqual(await client.pubSubNumSub('news'), new Map([['news', 3]]));
});

test('unary RPC errors reject the returned promise with typed EmberError', async () => {
  const boom = Object.assign(new Error('UNAVAILABLE'), { code: 14 });
  const { client } = createMockedClient(
    {},
    {
      get: () => {
        throw boom;
      },
    },
  );

  await assert.rejects(
    () => client.get('k'),
    err =>
      err instanceof UnavailableError &&
      err instanceof EmberError &&
      err.grpcCode === 14 &&
      err.cause === boom,
  );
});

test('subscribe streams events cleanly and cancels on early break', async () => {
  let cancelled = false;
  const stream = new PassThrough({ objectMode: true });
  stream.cancel = () => {
    cancelled = true;
    stream.destroy();
  };

  const { client, calls } = createMockedClient(
    { password: 'pw' },
    { subscribe: () => stream },
  );

  stream.write({ kind: 'message', channel: 'news', data: Buffer.from('one') });
  stream.write({ kind: 'pmessage', channel: 'u:1', data: Buffer.from('two'), pattern: 'u:*' });
  stream.write({ kind: 'message', channel: 'news', data: Buffer.from('three') });

  const received = [];
  for await (const evt of client.subscribe(['news'], ['u:*'])) {
    received.push(evt);
    if (received.length === 2) break;
  }

  assert.equal(cancelled, true);
  assert.deepEqual(calls[0].req, { channels: ['news'], patterns: ['u:*'] });
  assert.deepEqual(calls[0].meta.getMap(), { authorization: 'pw' });
  assert.deepEqual(received, [
    { kind: 'message', channel: 'news', data: Buffer.from('one'), pattern: undefined },
    { kind: 'pmessage', channel: 'u:1', data: Buffer.from('two'), pattern: 'u:*' },
  ]);
});

test('subscribe completes without cancel on clean EOF and cancels on stream error', async () => {
  let eofCancelled = false;
  const eofStream = new PassThrough({ objectMode: true });
  eofStream.cancel = () => {
    eofCancelled = true;
  };
  eofStream.end({ kind: 'message', channel: 'ch' });

  const eofClient = createMockedClient({}, { subscribe: () => eofStream }).client;
  const events = [];
  for await (const evt of eofClient.subscribe(['ch'])) {
    events.push(evt);
  }
  assert.equal(eofCancelled, false);
  assert.deepEqual(events, [
    { kind: 'message', channel: 'ch', data: null, pattern: undefined },
  ]);

  let errCancelled = false;
  const errStream = new PassThrough({ objectMode: true });
  errStream.cancel = () => {
    errCancelled = true;
  };
  const errClient = createMockedClient({}, { subscribe: () => errStream }).client;

  const streamErr = new Error('stream reset');
  setImmediate(() => errStream.destroy(streamErr));

  await assert.rejects(async () => {
    for await (const _evt of errClient.subscribe(['ch'])) {
      // wait for error
    }
  }, err => err === streamErr);
  assert.equal(errCancelled, true);
});

test('pipeline empty exec is a no-op', async () => {
  let opened = false;
  const { client } = createMockedClient(
    {},
    {
      pipeline: () => {
        opened = true;
        return new PassThrough({ objectMode: true });
      },
    },
  );

  const res = await client.pipeline().exec();
  assert.deepEqual(res, []);
  assert.equal(opened, false);
});

test('pipeline batches commands, propagates auth metadata, and supports raw passthrough', async () => {
  const { Duplex } = require('node:stream');
  const sent = [];

  const { client, calls } = createMockedClient(
    { password: 'pw' },
    {
      pipeline: () => {
        const duplex = new Duplex({
          objectMode: true,
          write(chunk, _enc, cb) {
            sent.push(chunk);
            cb();
          },
          final(cb) {
            this.push({ id: 1, result: 'set', set: { ok: true } });
            this.push({ id: 2, result: 'get', get: { value: Buffer.from('v1') } });
            this.push({ id: 3, result: 'intVal', intVal: { value: 5 } });
            this.push({ id: 4, result: 'del', del: { deleted: 1 } });
            this.push({ id: 5, result: 'boolVal', boolVal: { value: true } });
            this.push(null);
            cb();
          },
          read() {},
        });
        duplex.cancel = () => {};
        return duplex;
      },
    },
  );

  const pipe = client
    .pipeline()
    .set('k', 'v1', { ex: 30 })
    .get('k')
    .incrBy('cnt', 5)
    .del('k')
    .raw({ copy: { source: 'a', destination: 'b', replace: true } });

  assert.equal(pipe.length, 5);
  const results = await pipe.exec();
  assert.equal(pipe.length, 0);

  // calls[0] has meta passed as the first arg for client-stream / bidi-stream RPCs
  assert.equal(calls.length, 1);
  assert.deepEqual(
    sent.map(r => r.id),
    [1, 2, 3, 4, 5],
  );
  assert.equal(results[0], true);
  assert.deepEqual(results[1], Buffer.from('v1'));
  assert.equal(results[2], 5);
  assert.equal(results[3], 1);
  assert.equal(results[4].boolVal.value, true);
});

test('pipeline handles per-command errors in throw and inline modes and out-of-order ids', async () => {
  const { Duplex } = require('node:stream');
  const makeDuplex = () => {
    const duplex = new Duplex({
      objectMode: true,
      write(_chunk, _enc, cb) {
        cb();
      },
      final(cb) {
        this.push({
          id: 2,
          result: 'error',
          error: { kind: 'ERROR_KIND_WRONG_TYPE', message: 'WRONGTYPE' },
        });
        this.push({ id: 1, result: 'get', get: { value: Buffer.from('ok') } });
        this.push(null);
        cb();
      },
      read() {},
    });
    duplex.cancel = () => {};
    return duplex;
  };

  const { client } = createMockedClient({}, { pipeline: makeDuplex });

  await assert.rejects(
    () => client.pipeline().get('k').lPush('k', 'bad').exec(),
    err => err instanceof PipelineError && err.kind === 'ERROR_KIND_WRONG_TYPE',
  );

  const inline = await client
    .pipeline()
    .get('k')
    .lPush('k', 'bad')
    .exec({ throwOnError: false });
  assert.deepEqual(inline[0], Buffer.from('ok'));
  assert.ok(inline[1] instanceof PipelineError);
  assert.equal(inline[1].kind, 'ERROR_KIND_WRONG_TYPE');
});

test('pipeline rejects cleanly and cancels stream when stream.write throws synchronously or after drain', async () => {
  const { EventEmitter } = require('node:events');

  // Synchronous throw on first write.
  let syncCancelled = false;
  const syncBoom = Object.assign(new Error('write boom'), { code: 14 });
  const syncClient = createMockedClient(
    {},
    {
      pipeline: () => {
        const fake = new EventEmitter();
        fake.write = () => {
          throw syncBoom;
        };
        fake.end = () => {};
        fake.cancel = () => {
          syncCancelled = true;
        };
        return fake;
      },
    },
  ).client;

  await assert.rejects(
    () => syncClient.pipeline().ping().exec(),
    err => err instanceof UnavailableError && err.cause === syncBoom,
  );
  assert.equal(syncCancelled, true);

  // Throw inside async 'drain' resumption after backpressure.
  let drainCancelled = false;
  const drainBoom = new Error('write failed after drain');
  const drainClient = createMockedClient(
    {},
    {
      pipeline: () => {
        const fake = new EventEmitter();
        let calls = 0;
        fake.write = () => {
          calls++;
          if (calls === 1) {
            setImmediate(() => fake.emit('drain'));
            return false;
          }
          throw drainBoom;
        };
        fake.end = () => {};
        fake.cancel = () => {
          drainCancelled = true;
        };
        return fake;
      },
    },
  ).client;

  await assert.rejects(
    () => drainClient.pipeline().ping().ping().exec(),
    err => err === drainBoom,
  );
  assert.equal(drainCancelled, true);
});
