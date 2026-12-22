'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { Duplex } = require('node:stream');

const { Pipeline } = require('../dist');

test('Pipeline.raw cannot overwrite the auto-assigned correlation id', async () => {
  const sent = [];
  const pipe = new Pipeline(() => {
    const duplex = new Duplex({
      objectMode: true,
      write(chunk, _enc, cb) {
        sent.push(chunk);
        cb();
      },
      final(cb) {
        this.push({ id: 1, result: 'get', get: { value: Buffer.from('val-a') } });
        this.push({ id: 2, result: 'ping', ping: { message: 'PONG' } });
        this.push({ id: 3, result: 'get', get: { value: Buffer.from('val-b') } });
        this.push(null);
        cb();
      },
      read() {},
    });
    duplex.cancel = () => {};
    return duplex;
  });

  const rawCmd1 = { id: 999, get: { key: 'a' } };
  const rawCmd3 = { id: 0, get: { key: 'b' } };

  const results = await pipe.raw(rawCmd1).ping().raw(rawCmd3).exec();

  assert.deepEqual(
    sent.map(r => r.id),
    [1, 2, 3],
  );
  assert.deepEqual(sent[0], { id: 1, get: { key: 'a' } });
  assert.deepEqual(sent[2], { id: 3, get: { key: 'b' } });
  // Input command objects must not be mutated.
  assert.equal(rawCmd1.id, 999);
  assert.equal(rawCmd3.id, 0);

  assert.deepEqual(results[0], { id: 1, result: 'get', get: { value: Buffer.from('val-a') } });
  assert.equal(results[1], 'PONG');
  assert.deepEqual(results[2], { id: 3, result: 'get', get: { value: Buffer.from('val-b') } });
});
