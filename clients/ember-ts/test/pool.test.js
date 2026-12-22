'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { EmberClient, EmberPool } = require('../dist');

test('EmberPool validates size', () => {
  for (const badSize of [0, -1, -10, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(
      () => new EmberPool('localhost:0', { size: badSize }),
      RangeError,
    );
  }
});

test('EmberPool defaults to size 4 and distributes clients round-robin', () => {
  const pool = new EmberPool('localhost:0', { username: 'alice', password: 'secret' });
  try {
    assert.equal(pool.size, 4);

    const firstCycle = [];
    for (let i = 0; i < 4; i++) {
      const c = pool.client();
      assert.ok(c instanceof EmberClient);
      firstCycle.push(c);
    }
    assert.equal(new Set(firstCycle).size, 4);

    // Next 3 cycles repeat in exact round-robin order.
    for (let cycle = 0; cycle < 3; cycle++) {
      for (let i = 0; i < 4; i++) {
        assert.strictEqual(pool.client(), firstCycle[i]);
      }
    }
  } finally {
    pool.close();
  }
});

test('EmberPool close is idempotent, closes all clients, and rejects subsequent client() calls', () => {
  const pool = new EmberPool('localhost:0', { size: 3 });
  const closeCounts = [0, 0, 0];
  const clients = [pool.client(), pool.client(), pool.client()];
  clients.forEach((c, idx) => {
    const origClose = c.close.bind(c);
    c.close = () => {
      closeCounts[idx]++;
      origClose();
      if (idx === 0) {
        throw new Error('close failed on client 0');
      }
    };
  });

  assert.throws(() => pool.close(), /close failed on client 0/);
  assert.deepEqual(closeCounts, [1, 1, 1]);

  // Second close is a no-op.
  pool.close();
  assert.deepEqual(closeCounts, [1, 1, 1]);

  assert.throws(() => pool.client(), /EmberPool is closed/);
});

test('EmberPool forwards timeoutMs and validates mTLS options', () => {
  assert.throws(
    () => new EmberPool('localhost:0', { size: 2, clientCert: Buffer.from('CERT') }),
    /clientCert and clientKey must both be provided/,
  );

  const pool = new EmberPool('localhost:0', { size: 2, timeoutMs: 1500 });
  try {
    assert.equal(pool.client().timeoutMs, 1500);
    assert.equal(pool.client().timeoutMs, 1500);
  } finally {
    pool.close();
  }
});
