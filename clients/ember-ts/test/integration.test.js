'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { EmberClient, EmberError, EmberPool, PipelineError, WrongTypeError } = require('../dist');

const TEST_ADDR = process.env.EMBER_TEST_ADDR || '';
const skipReason = TEST_ADDR ? false : 'EMBER_TEST_ADDR not set';

async function withLiveClient(fn) {
  const client = new EmberClient(TEST_ADDR);
  try {
    await client.flushDb();
    await fn(client);
  } finally {
    client.close();
  }
}

test('integration: strings and keys', { skip: skipReason }, async () => {
  await withLiveClient(async client => {
    assert.equal(await client.set('ts:s:k1', 'hello', { ex: 60 }), true);
    assert.equal(await client.set('ts:s:k1', 'nope', { nx: true }), false);
    assert.deepEqual(await client.get('ts:s:k1'), Buffer.from('hello'));
    assert.ok((await client.ttl('ts:s:k1')) > 0);
    assert.ok((await client.pTtl('ts:s:k1')) > 0);
    assert.equal(await client.persist('ts:s:k1'), true);
    assert.equal(await client.ttl('ts:s:k1'), -1);

    await client.mSet({ 'ts:s:a': 'alpha', '{ts:s}:b': 'beta' });
    assert.deepEqual(await client.mGet(['ts:s:a', 'ts:s:missing', '{ts:s}:b']), [
      Buffer.from('alpha'),
      null,
      Buffer.from('beta'),
    ]);
    assert.equal(await client.append('ts:s:a', '!'), 6);
    assert.equal(await client.strlen('ts:s:a'), 6);
    assert.deepEqual(await client.getRange('ts:s:a', 0, 2), Buffer.from('alp'));
    assert.equal(await client.setRange('ts:s:a', 5, '?'), 6);
    assert.deepEqual(await client.getset('ts:s:a', 'gamma'), Buffer.from('alpha?'));
    assert.deepEqual(await client.getEx('ts:s:a', { ex: 30 }), Buffer.from('gamma'));
    assert.deepEqual(await client.getDel('ts:s:a'), Buffer.from('gamma'));
    assert.equal(await client.get('ts:s:a'), null);

    assert.equal(await client.incr('ts:s:cnt'), 1);
    assert.equal(await client.incrBy('ts:s:cnt', 9), 10);
    assert.equal(await client.decr('ts:s:cnt'), 9);
    assert.equal(await client.decrBy('ts:s:cnt', 4), 5);
    assert.ok(Math.abs((await client.incrByFloat('ts:s:cnt', 2.5)) - 7.5) < 1e-6);

    assert.equal(await client.exists('ts:s:k1', '{ts:s}:b', 'ts:s:nope'), 2);
    assert.equal(await client.type('ts:s:k1'), 'string');
    assert.equal(await client.copy('{ts:s}:b', '{ts:s}:b2'), true);
    await client.rename('{ts:s}:b2', '{ts:s}:b3');
    assert.equal(await client.touch('ts:s:k1', '{ts:s}:b3'), 2);
    assert.ok((await client.randomKey()) !== null);

    const found = new Set();
    let cursor = 0;
    do {
      const page = await client.scan(cursor, { pattern: '*ts:s*', count: 10 });
      for (const k of page.keys) found.add(k);
      cursor = page.cursor;
    } while (cursor !== 0);
    assert.ok(found.has('ts:s:k1'));
    assert.ok(found.has('{ts:s}:b3'));

    assert.equal(await client.del('{ts:s}:b3', 'ts:s:missing'), 1);
  });
});

test('integration: lists, hashes, sets, sorted sets, and bitmaps', { skip: skipReason }, async () => {
  await withLiveClient(async client => {
    // Lists
    assert.equal(await client.lPush('{ts:l}:1', 'b', 'a'), 2);
    assert.equal(await client.rPush('{ts:l}:1', 'c'), 3);
    assert.deepEqual(
      (await client.lRange('{ts:l}:1', 0, -1)).map(b => b.toString()),
      ['a', 'b', 'c'],
    );
    assert.deepEqual(await client.lIndex('{ts:l}:1', 1), Buffer.from('b'));
    assert.equal(await client.lPos('{ts:l}:1', 'b'), 1);
    assert.deepEqual(await client.rPop('{ts:l}:1'), Buffer.from('c'));
    assert.deepEqual(await client.lMove('{ts:l}:1', '{ts:l}:2', true, false), Buffer.from('a'));

    // Hashes
    assert.equal(await client.hSet('ts:h', { name: 'alice', score: '10' }), 2);
    assert.equal(await client.hIncrBy('ts:h', 'score', 5), 15);
    assert.deepEqual(await client.hGetAll('ts:h'), {
      name: Buffer.from('alice'),
      score: Buffer.from('15'),
    });
    assert.equal(await client.hExists('ts:h', 'name'), true);
    assert.equal(await client.hLen('ts:h'), 2);
    assert.deepEqual(await client.hmGet('ts:h', ['name', 'missing']), [
      Buffer.from('alice'),
      null,
    ]);
    const hpage = await client.hScan('ts:h', 0, { count: 10 });
    assert.deepEqual(hpage.fields.name, Buffer.from('alice'));

    // Sets
    assert.equal(await client.sAdd('ts:set1', 'a', 'b', 'c'), 3);
    assert.equal(await client.sAdd('ts:set2', 'b', 'c', 'd'), 3);
    assert.deepEqual((await client.sMembers('ts:set1')).sort(), ['a', 'b', 'c']);
    assert.deepEqual((await client.sInter('ts:set1', 'ts:set2')).sort(), ['b', 'c']);
    assert.deepEqual(await client.sMisMember('ts:set1', 'a', 'z'), [true, false]);

    // Sorted sets
    assert.equal(
      await client.zAdd('ts:z', [
        { member: 'alice', score: 100 },
        { member: 'bob', score: 200 },
        { member: 'carol', score: 150 },
      ]),
      3,
    );
    assert.deepEqual(await client.zRange('ts:z', 0, -1, true), [
      { member: 'alice', score: 100 },
      { member: 'carol', score: 150 },
      { member: 'bob', score: 200 },
    ]);
    assert.deepEqual(await client.zRevRange('ts:z', 0, 1, true), [
      { member: 'bob', score: 200 },
      { member: 'carol', score: 150 },
    ]);
    assert.equal(await client.zScore('ts:z', 'carol'), 150);
    assert.equal(await client.zIncrBy('ts:z', 25, 'carol'), 175);
    assert.deepEqual(
      await client.zRangeByScore('ts:z', '150', '250', { withScores: true }),
      [
        { member: 'carol', score: 175 },
        { member: 'bob', score: 200 },
      ],
    );

    // Bitmaps
    assert.equal(await client.setbit('ts:bm', 3, 1), 0);
    assert.equal(await client.setbit('ts:bm', 7, 1), 0);
    assert.equal(await client.getbit('ts:bm', 3), 1);
    assert.equal(await client.bitcount('ts:bm'), 2);
  });
});

test('integration: vectors', { skip: skipReason }, async () => {
  await withLiveClient(async client => {
    assert.equal(
      await client.vAdd('ts:vecs', 'v1', [1, 0, 0], { metric: 'VECTOR_METRIC_COSINE' }),
      true,
    );
    assert.equal(
      await client.vAddBatch('ts:vecs', [
        { element: 'v2', vector: [0, 1, 0] },
        { element: 'v3', vector: [0.9, 0.1, 0] },
      ]),
      2,
    );
    assert.equal(await client.vCard('ts:vecs'), 3);
    assert.equal(await client.vDim('ts:vecs'), 3);
    const vget = await client.vGet('ts:vecs', 'v1');
    assert.equal(vget.exists, true);
    assert.equal(vget.vector.length, 3);
    const vinfo = await client.vInfo('ts:vecs');
    assert.equal(vinfo.exists, true);
    const hits = await client.vSim('ts:vecs', [1, 0, 0], 2);
    assert.equal(hits.length, 2);
    assert.equal(hits[0].element, 'v1');
    assert.equal(await client.vRem('ts:vecs', 'v2'), true);
    assert.equal(await client.vCard('ts:vecs'), 2);
  });
});

test('integration: pub/sub', { skip: skipReason }, async () => {
  await withLiveClient(async client => {
    const received = [];
    const subPromise = (async () => {
      for await (const evt of client.subscribe(['ts:news'], ['ts:alerts:*'])) {
        received.push(evt);
        if (received.length >= 2) break;
      }
    })();

    const deadline = Date.now() + 2000;
    while (Date.now() < deadline) {
      const counts = await client.pubSubNumSub('ts:news');
      if ((counts.get('ts:news') ?? 0) >= 1) break;
      await new Promise(r => setTimeout(r, 10));
    }

    assert.ok((await client.pubSubNumPat()) >= 1);
    assert.ok((await client.publish('ts:news', 'breaking')) >= 1);
    assert.ok((await client.publish('ts:alerts:cpu', 'hot')) >= 1);

    await subPromise;

    assert.equal(received.length, 2);
    assert.equal(received[0].kind, 'message');
    assert.equal(received[0].channel, 'ts:news');
    assert.deepEqual(received[0].data, Buffer.from('breaking'));
    assert.equal(received[1].kind, 'pmessage');
    assert.equal(received[1].channel, 'ts:alerts:cpu');
    assert.equal(received[1].pattern, 'ts:alerts:*');
    assert.deepEqual(received[1].data, Buffer.from('hot'));
  });
});

test('integration: pipeline, server, slowlog, and error handling', { skip: skipReason }, async () => {
  await withLiveClient(async client => {
    const results = await client
      .pipeline()
      .set('{ts:p}:k', 'v1')
      .get('{ts:p}:k')
      .incr('ts:p:n')
      .hSet('ts:p:h', { f: 'val' })
      .hGet('ts:p:h', 'f')
      .lPush('ts:p:l', 'x')
      .sAdd('ts:p:s', 'm1')
      .zAdd('ts:p:z', [{ member: 'p1', score: 99 }])
      .ping()
      .raw({ copy: { source: '{ts:p}:k', destination: '{ts:p}:k2', replace: true } })
      .exec();

    assert.equal(results[0], true);
    assert.deepEqual(results[1], Buffer.from('v1'));
    assert.equal(results[2], 1);
    assert.equal(results[3], 1);
    assert.deepEqual(results[4], Buffer.from('val'));
    assert.equal(results[5], 1);
    assert.equal(results[6], 1);
    assert.equal(results[7], 1);
    assert.equal(results[8], 'PONG');
    assert.equal(results[9].boolVal.value, true);

    // Large batch (> 256 server buffer)
    const big = client.pipeline();
    for (let i = 0; i < 320; i++) {
      big.incr('ts:p:big');
    }
    const bigResults = await big.exec();
    assert.equal(bigResults[bigResults.length - 1], 320);

    // Per-command WRONGTYPE error inside pipeline
    const inline = await client
      .pipeline()
      .lPush('{ts:p}:k', 'wrong')
      .get('{ts:p}:k')
      .exec({ throwOnError: false });
    assert.ok(inline[0] instanceof PipelineError);
    assert.equal(inline[0].kind, 'ERROR_KIND_WRONG_TYPE');
    assert.deepEqual(inline[1], Buffer.from('v1'));

    // Server & SlowLog
    assert.equal(await client.ping(), 'PONG');
    assert.equal(await client.echo('hello-ember'), 'hello-ember');
    assert.ok((await client.dbSize()) >= 1);
    assert.ok((await client.info()).length > 0);
    const tm = await client.time();
    assert.ok(tm.seconds > 0);
    await client.slowLogReset();
    assert.ok((await client.slowLogLen()) >= 0);
    assert.ok(Array.isArray(await client.slowLogGet()));

    // Unary typed error handling
    await assert.rejects(
      () => client.lPush('{ts:p}:k', 'boom'),
      err =>
        err instanceof WrongTypeError &&
        err instanceof EmberError &&
        err.grpcCode === 9 &&
        err.kind === 'wrong_type',
    );
    await assert.rejects(
      () => client.rename('{ts:missing}:key', '{ts:missing}:dst'),
      err =>
        err instanceof EmberError &&
        !(err instanceof WrongTypeError) &&
        err.grpcCode === 5,
    );
  });
});

test('integration: pool concurrent operations', { skip: skipReason }, async () => {
  const pool = new EmberPool(TEST_ADDR, { size: 4 });
  try {
    assert.equal(pool.size, 4);
    await pool.client().flushDb();

    const workers = 8;
    const perWorker = 20;
    await Promise.all(
      Array.from({ length: workers }, async (_, w) => {
        for (let i = 0; i < perWorker; i++) {
          const key = `ts:pool:${w}:${i}`;
          const val = `v-${w}-${i}`;
          assert.equal(await pool.client().set(key, val), true);
          assert.deepEqual(await pool.client().get(key), Buffer.from(val));
          await pool.client().incr('ts:pool:counter');
        }
      }),
    );

    assert.deepEqual(
      await pool.client().get('ts:pool:counter'),
      Buffer.from(String(workers * perWorker)),
    );

    // Typed error classification through pooled client
    await assert.rejects(
      () => pool.client().lPush('ts:pool:counter', 'x'),
      err => err instanceof WrongTypeError && err instanceof EmberError,
    );
  } finally {
    pool.close();
  }
});
