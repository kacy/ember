'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');

const EXPECTED_EXPORTS = [
  'EmberClient',
  'EmberPool',
  'Pipeline',
  'PipelineError',
  'EmberError',
  'WrongTypeError',
  'AuthError',
  'AclError',
  'OutOfMemoryError',
  'InvalidArgumentError',
  'UnavailableError',
  'TimeoutError',
  'wrapGrpcError',
];

test('package exports resolve via CommonJS require("emberdb")', () => {
  const pkg = require('emberdb');
  for (const name of EXPECTED_EXPORTS) {
    assert.equal(typeof pkg[name], 'function', `missing CJS export: ${name}`);
  }
});

test('package exports resolve via dynamic ESM import("emberdb")', async () => {
  const esm = await import('emberdb');
  const cjs = require('emberdb');
  for (const name of EXPECTED_EXPORTS) {
    assert.strictEqual(esm[name], cjs[name], `ESM named export mismatch: ${name}`);
  }
  assert.strictEqual(esm.default.EmberClient, cjs.EmberClient);
});

test('package exports resolve via static Node ESM named imports', () => {
  const pkgRoot = path.resolve(__dirname, '..');
  const script = `
    import {
      EmberClient,
      EmberPool,
      Pipeline,
      PipelineError,
      EmberError,
      WrongTypeError,
      AuthError,
      AclError,
      OutOfMemoryError,
      InvalidArgumentError,
      UnavailableError,
      TimeoutError,
      wrapGrpcError,
    } from 'emberdb';
    import assert from 'node:assert/strict';

    const fns = {
      EmberClient,
      EmberPool,
      Pipeline,
      PipelineError,
      EmberError,
      WrongTypeError,
      AuthError,
      AclError,
      OutOfMemoryError,
      InvalidArgumentError,
      UnavailableError,
      TimeoutError,
      wrapGrpcError,
    };
    for (const [name, val] of Object.entries(fns)) {
      assert.equal(typeof val, 'function', 'expected function for ' + name);
    }
  `;

  execFileSync(process.execPath, ['--input-type=module', '-e', script], {
    cwd: pkgRoot,
    stdio: 'pipe',
  });
});
