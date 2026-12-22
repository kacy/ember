'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { Duplex, PassThrough } = require('node:stream');
const grpc = require('@grpc/grpc-js');

const {
  EmberClient,
  EmberError,
  WrongTypeError,
  AuthError,
  AclError,
  OutOfMemoryError,
  InvalidArgumentError,
  UnavailableError,
  TimeoutError,
  PipelineError,
  wrapGrpcError,
} = require('../dist');

function makeGrpcErr(code, details) {
  return Object.assign(new Error(`${code}: ${details}`), { code, details });
}

function createMockedClient(handlers = {}) {
  const client = new EmberClient('localhost:0');
  const mockStub = new Proxy(
    { close() {} },
    {
      get(target, prop) {
        if (prop in target) return target[prop];
        return (req, meta, cb) => {
          const handler = handlers[prop];
          if (typeof cb === 'function') {
            try {
              cb(null, handler(req, meta));
            } catch (err) {
              cb(err);
            }
            return;
          }
          return handler(req, meta);
        };
      },
    },
  );
  client.close();
  client.stub = mockStub;
  return client;
}

test('wrapGrpcError passes through non-gRPC errors and is idempotent on EmberError', () => {
  const plain = new Error('local bug');
  assert.strictEqual(wrapGrpcError(plain), plain);

  const already = new WrongTypeError('WRONGTYPE', {
    grpcCode: grpc.status.FAILED_PRECONDITION,
  });
  assert.strictEqual(wrapGrpcError(already), already);
});

test('wrapGrpcError classifies every gRPC status code and server error prefix', () => {
  const cases = [
    {
      name: 'WRONGTYPE FailedPrecondition',
      code: grpc.status.FAILED_PRECONDITION,
      details: 'WRONGTYPE Operation against a key holding the wrong kind of value',
      Ctor: WrongTypeError,
      kind: 'wrong_type',
    },
    {
      name: 'bare WRONGTYPE FailedPrecondition',
      code: grpc.status.FAILED_PRECONDITION,
      details: 'WRONGTYPE',
      Ctor: WrongTypeError,
      kind: 'wrong_type',
    },
    {
      name: 'MOVED FailedPrecondition stays base EmberError',
      code: grpc.status.FAILED_PRECONDITION,
      details: 'MOVED 3999 127.0.0.1:6379',
      Ctor: EmberError,
      kind: 'failed_precondition',
    },
    {
      name: 'ASK FailedPrecondition stays base EmberError',
      code: grpc.status.FAILED_PRECONDITION,
      details: 'ASK 3999 127.0.0.1:6379',
      Ctor: EmberError,
      kind: 'failed_precondition',
    },
    {
      name: 'READONLY FailedPrecondition stays base EmberError',
      code: grpc.status.FAILED_PRECONDITION,
      details: "READONLY You can't write against a read only replica",
      Ctor: EmberError,
      kind: 'failed_precondition',
    },
    {
      name: 'CROSSSLOT FailedPrecondition stays base EmberError',
      code: grpc.status.FAILED_PRECONDITION,
      details: "CROSSSLOT Keys in request don't hash to the same slot",
      Ctor: EmberError,
      kind: 'failed_precondition',
    },
    {
      name: 'NOAUTH Unauthenticated',
      code: grpc.status.UNAUTHENTICATED,
      details: 'NOAUTH Authentication required',
      Ctor: AuthError,
      kind: 'auth',
    },
    {
      name: 'WRONGPASS Unauthenticated',
      code: grpc.status.UNAUTHENTICATED,
      details: 'WRONGPASS invalid username-password pair',
      Ctor: AuthError,
      kind: 'auth',
    },
    {
      name: 'NOPERM PermissionDenied',
      code: grpc.status.PERMISSION_DENIED,
      details: 'NOPERM this user has no permissions',
      Ctor: AclError,
      kind: 'permission_denied',
    },
    {
      name: 'protected mode PermissionDenied',
      code: grpc.status.PERMISSION_DENIED,
      details: 'protected mode: no password is set, so only loopback clients may connect',
      Ctor: AclError,
      kind: 'permission_denied',
    },
    {
      name: 'OOM ResourceExhausted',
      code: grpc.status.RESOURCE_EXHAUSTED,
      details: "OOM command not allowed when used memory > 'maxmemory'",
      Ctor: OutOfMemoryError,
      kind: 'out_of_memory',
    },
    {
      name: 'bare OOM ResourceExhausted',
      code: grpc.status.RESOURCE_EXHAUSTED,
      details: 'OOM',
      Ctor: OutOfMemoryError,
      kind: 'out_of_memory',
    },
    {
      name: 'OOMFOO non-word-prefix ResourceExhausted stays base EmberError',
      code: grpc.status.RESOURCE_EXHAUSTED,
      details: 'OOMFOO',
      Ctor: EmberError,
      kind: 'resource_exhausted',
    },
    {
      name: 'gRPC max message size ResourceExhausted stays base EmberError',
      code: grpc.status.RESOURCE_EXHAUSTED,
      details: 'grpc: received message larger than max (5242880 vs. 4194304)',
      Ctor: EmberError,
      kind: 'resource_exhausted',
    },
    {
      name: 'generic ResourceExhausted stays base EmberError',
      code: grpc.status.RESOURCE_EXHAUSTED,
      details: 'memory exhausted',
      Ctor: EmberError,
      kind: 'resource_exhausted',
    },
    {
      name: 'auth lockout ResourceExhausted stays base EmberError',
      code: grpc.status.RESOURCE_EXHAUSTED,
      details: 'too many authentication failures; try again later',
      Ctor: EmberError,
      kind: 'resource_exhausted',
    },
    {
      name: 'InvalidArgument',
      code: grpc.status.INVALID_ARGUMENT,
      details: 'ERR value is not an integer or out of range',
      Ctor: InvalidArgumentError,
      kind: 'invalid_argument',
    },
    {
      name: 'CLUSTERDOWN Unavailable',
      code: grpc.status.UNAVAILABLE,
      details: 'CLUSTERDOWN The cluster is down',
      Ctor: UnavailableError,
      kind: 'unavailable',
    },
    {
      name: 'TRYAGAIN Unavailable',
      code: grpc.status.UNAVAILABLE,
      details: 'TRYAGAIN Multiple keys request during rehashing',
      Ctor: UnavailableError,
      kind: 'unavailable',
    },
    {
      name: 'LOADING Unavailable',
      code: grpc.status.UNAVAILABLE,
      details: 'LOADING Ember is loading the dataset in memory',
      Ctor: UnavailableError,
      kind: 'unavailable',
    },
    {
      name: 'DeadlineExceeded',
      code: grpc.status.DEADLINE_EXCEEDED,
      details: 'Deadline Exceeded',
      Ctor: TimeoutError,
      kind: 'timeout',
    },
    {
      name: 'NotFound no such key',
      code: grpc.status.NOT_FOUND,
      details: 'ERR no such key',
      Ctor: EmberError,
      kind: 'not_found',
    },
    {
      name: 'Unimplemented unknown command',
      code: grpc.status.UNIMPLEMENTED,
      details: "ERR unknown command 'FOO'",
      Ctor: EmberError,
      kind: 'unimplemented',
    },
    {
      name: 'Internal',
      code: grpc.status.INTERNAL,
      details: 'unexpected reply',
      Ctor: EmberError,
      kind: 'internal',
    },
    {
      name: 'Cancelled',
      code: grpc.status.CANCELLED,
      details: 'Cancelled',
      Ctor: EmberError,
      kind: 'cancelled',
    },
    {
      name: 'Unknown',
      code: grpc.status.UNKNOWN,
      details: 'unknown error',
      Ctor: EmberError,
      kind: 'unknown',
    },
    {
      name: 'AlreadyExists',
      code: grpc.status.ALREADY_EXISTS,
      details: 'already exists',
      Ctor: EmberError,
      kind: 'already_exists',
    },
    {
      name: 'Aborted',
      code: grpc.status.ABORTED,
      details: 'aborted',
      Ctor: EmberError,
      kind: 'aborted',
    },
    {
      name: 'OutOfRange',
      code: grpc.status.OUT_OF_RANGE,
      details: 'out of range',
      Ctor: EmberError,
      kind: 'out_of_range',
    },
    {
      name: 'DataLoss',
      code: grpc.status.DATA_LOSS,
      details: 'data loss',
      Ctor: EmberError,
      kind: 'data_loss',
    },
  ];

  for (const tc of cases) {
    const raw = makeGrpcErr(tc.code, tc.details);
    const wrapped = wrapGrpcError(raw);
    assert.equal(wrapped.constructor, tc.Ctor, tc.name);
    assert.ok(wrapped instanceof EmberError, tc.name);
    assert.ok(wrapped instanceof Error, tc.name);
    assert.equal(wrapped.kind, tc.kind, tc.name);
    assert.equal(wrapped.grpcCode, tc.code, tc.name);
    assert.equal(wrapped.details, tc.details, tc.name);
    assert.strictEqual(wrapped.cause, raw, tc.name);
    assert.equal(wrapped.message, tc.details, tc.name);
  }
});

test('EmberClient.call, subscribe, and Pipeline.exec wrap gRPC errors into typed subclasses', async () => {
  // Unary RPC
  const wrongTypeRaw = makeGrpcErr(
    grpc.status.FAILED_PRECONDITION,
    'WRONGTYPE Operation against a key holding the wrong kind of value',
  );
  const unaryClient = createMockedClient({
    lPush: () => {
      throw wrongTypeRaw;
    },
  });
  await assert.rejects(
    () => unaryClient.lPush('str-key', 'x'),
    err =>
      err instanceof WrongTypeError &&
      err instanceof EmberError &&
      err.grpcCode === grpc.status.FAILED_PRECONDITION &&
      err.cause === wrongTypeRaw,
  );

  // Subscribe stream gRPC error
  const aclRaw = makeGrpcErr(grpc.status.PERMISSION_DENIED, 'NOPERM revoked');
  const subStream = new PassThrough({ objectMode: true });
  subStream.cancel = () => {};
  const subClient = createMockedClient({ subscribe: () => subStream });
  setImmediate(() => subStream.destroy(aclRaw));
  await assert.rejects(
    async () => {
      for await (const _evt of subClient.subscribe(['news'])) {
        // wait for error
      }
    },
    err =>
      err instanceof AclError &&
      err instanceof EmberError &&
      err.grpcCode === grpc.status.PERMISSION_DENIED &&
      err.cause === aclRaw,
  );

  // Pipeline stream gRPC error
  const timeoutRaw = makeGrpcErr(grpc.status.DEADLINE_EXCEEDED, 'deadline exceeded');
  const pipeClient = createMockedClient({
    pipeline: () => {
      const duplex = new Duplex({
        objectMode: true,
        write(_chunk, _enc, cb) {
          cb();
        },
        final(cb) {
          this.destroy(timeoutRaw);
          cb();
        },
        read() {},
      });
      duplex.cancel = () => {};
      return duplex;
    },
  });
  await assert.rejects(
    () => pipeClient.pipeline().ping().exec(),
    err =>
      err instanceof TimeoutError &&
      err instanceof EmberError &&
      err.grpcCode === grpc.status.DEADLINE_EXCEEDED &&
      err.cause === timeoutRaw,
  );

  // PipelineError extends EmberError
  const pe = new PipelineError('WRONGTYPE', 'ERROR_KIND_WRONG_TYPE');
  assert.ok(pe instanceof PipelineError);
  assert.ok(pe instanceof EmberError);
  assert.equal(pe.kind, 'ERROR_KIND_WRONG_TYPE');
  assert.equal(pe.grpcCode, grpc.status.FAILED_PRECONDITION);
});
