export { EmberClient } from './client';
export {
  EmberError,
  WrongTypeError,
  AuthError,
  AclError,
  OutOfMemoryError,
  InvalidArgumentError,
  UnavailableError,
  TimeoutError,
  wrapGrpcError,
} from './errors';
export { Pipeline, PipelineError } from './pipeline';
export { EmberPool } from './pool';
export type { EmberErrorOptions } from './errors';
export type {
  ClientOptions,
  PoolOptions,
  SetOptions,
  GetExOptions,
  ScanOptions,
  BitRange,
  ZAddOptions,
  ZRangeByScoreOptions,
  VectorMetric,
  VectorQuantization,
  VAddOptions,
  VAddBatchOptions,
  VAddBatchEntry,
  VSimOptions,
  ScoreMember,
  VSimResult,
  SlowLogEntry,
  SubscribeEvent,
  SubscribeOptions,
  ScanPage,
  HScanPage,
  ZScanPage,
  SScanPage,
  TimeResult,
  VGetResult,
  VInfoResult,
  PipelineExecOptions,
} from './types';
