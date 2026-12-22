import * as grpc from '@grpc/grpc-js';

export interface EmberErrorOptions {
  kind: string;
  grpcCode?: number;
  details?: string;
  cause?: unknown;
}

/**
 * Base error class for all errors returned by the ember server or gRPC transport.
 */
export class EmberError extends Error {
  readonly kind: string;
  readonly grpcCode: number | undefined;
  readonly details: string;
  readonly cause?: unknown;

  constructor(message: string, opts: EmberErrorOptions) {
    super(message);
    this.name = new.target.name;
    this.kind = opts.kind;
    this.grpcCode = opts.grpcCode;
    this.details = opts.details ?? message;
    if (opts.cause !== undefined) {
      this.cause = opts.cause;
    }
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

/** Raised when a command targets a key holding a different data type (WRONGTYPE). */
export class WrongTypeError extends EmberError {
  constructor(message: string, opts: Omit<EmberErrorOptions, 'kind'> = {}) {
    super(message, { ...opts, kind: 'wrong_type' });
  }
}

/** Raised when authentication is required or credentials are rejected (NOAUTH / WRONGPASS). */
export class AuthError extends EmberError {
  constructor(message: string, opts: Omit<EmberErrorOptions, 'kind'> = {}) {
    super(message, { ...opts, kind: 'auth' });
  }
}

/** Raised when an ACL user lacks permission or protected mode rejects the request (NOPERM). */
export class AclError extends EmberError {
  constructor(message: string, opts: Omit<EmberErrorOptions, 'kind'> = {}) {
    super(message, { ...opts, kind: 'permission_denied' });
  }
}

/** Raised when the server rejects a write due to maxmemory limits (OOM). */
export class OutOfMemoryError extends EmberError {
  constructor(message: string, opts: Omit<EmberErrorOptions, 'kind'> = {}) {
    super(message, { ...opts, kind: 'out_of_memory' });
  }
}

/** Raised on invalid command arguments, syntax errors, or out-of-range values. */
export class InvalidArgumentError extends EmberError {
  constructor(message: string, opts: Omit<EmberErrorOptions, 'kind'> = {}) {
    super(message, { ...opts, kind: 'invalid_argument' });
  }
}

/** Raised when the server or cluster is unreachable, loading, or temporarily unavailable. */
export class UnavailableError extends EmberError {
  constructor(message: string, opts: Omit<EmberErrorOptions, 'kind'> = {}) {
    super(message, { ...opts, kind: 'unavailable' });
  }
}

/** Raised when an RPC exceeds its deadline (DEADLINE_EXCEEDED). */
export class TimeoutError extends EmberError {
  constructor(message: string, opts: Omit<EmberErrorOptions, 'kind'> = {}) {
    super(message, { ...opts, kind: 'timeout' });
  }
}

function hasWordPrefix(msg: string, prefix: string): boolean {
  if (!msg.startsWith(prefix)) return false;
  if (msg.length === prefix.length) return true;
  const next = msg[prefix.length];
  return next === ' ' || next === '\t' || next === ':' || next === ';' || next === ',' || next === '\r' || next === '\n';
}

function grpcCodeToKind(code: number): string {
  const name = code !== grpc.status.OK ? grpc.status[code] : undefined;
  return typeof name === 'string' ? name.toLowerCase() : 'unknown';
}

/**
 * Classifies a gRPC `ServiceError` into the matching `EmberError` subclass,
 * matching the server mapping in `crates/ember-server/src/grpc/mod.rs`.
 *
 * Non-gRPC errors are returned unchanged, and existing `EmberError` instances
 * are returned as-is.
 */
export function wrapGrpcError(err: unknown): Error {
  if (err instanceof EmberError) {
    return err;
  }
  if (typeof err !== 'object' || err === null || typeof (err as { code?: unknown }).code !== 'number') {
    return err instanceof Error ? err : new Error(String(err));
  }

  const serviceErr = err as Partial<grpc.ServiceError> & { code: number };
  const code = serviceErr.code;
  const details =
    typeof serviceErr.details === 'string' && serviceErr.details.length > 0
      ? serviceErr.details
      : err instanceof Error
        ? err.message
        : String(err);
  const message = details || grpc.status[code] || `gRPC error ${code}`;
  const meta = { grpcCode: code, details, cause: err };

  switch (code) {
    case grpc.status.FAILED_PRECONDITION:
      // FailedPrecondition is shared by WRONGTYPE and cluster/replica errors
      // (MOVED, ASK, READONLY, CROSSSLOT). Only WRONGTYPE maps to WrongTypeError.
      if (hasWordPrefix(details, 'WRONGTYPE')) {
        return new WrongTypeError(message, meta);
      }
      return new EmberError(message, { ...meta, kind: 'failed_precondition' });
    case grpc.status.UNAUTHENTICATED:
      return new AuthError(message, meta);
    case grpc.status.PERMISSION_DENIED:
      return new AclError(message, meta);
    case grpc.status.RESOURCE_EXHAUSTED:
      // ResourceExhausted is shared by server OOM replies, auth failure lockouts,
      // and gRPC transport limits (e.g. max message size). Only OOM maps to OutOfMemoryError.
      if (hasWordPrefix(details, 'OOM')) {
        return new OutOfMemoryError(message, meta);
      }
      return new EmberError(message, { ...meta, kind: 'resource_exhausted' });
    case grpc.status.INVALID_ARGUMENT:
      return new InvalidArgumentError(message, meta);
    case grpc.status.UNAVAILABLE:
      return new UnavailableError(message, meta);
    case grpc.status.DEADLINE_EXCEEDED:
      return new TimeoutError(message, meta);
    default:
      return new EmberError(message, { ...meta, kind: grpcCodeToKind(code) });
  }
}
