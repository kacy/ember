import type * as grpc from '@grpc/grpc-js';

export interface ClientOptions {
  /** sent as the `authorization` metadata header. */
  password?: string;
  /** ACL user for `password` (`username` header). defaults to the default user. */
  username?: string;
  /** connect over TLS (required when the server sets `tls-port`). */
  tls?: boolean;
  /** PEM CA certificates to trust instead of the system CAs; implies `tls: true`. */
  rootCerts?: Buffer;
  /** optional low-level gRPC channel arguments forwarded to `@grpc/grpc-js`. */
  channelOptions?: grpc.ChannelOptions;
}

export interface PoolOptions extends ClientOptions {
  /** number of independent gRPC channels in the pool; defaults to `4`. */
  size?: number;
}

export interface SetOptions {
  /** expire after this many seconds. */
  ex?: number;
  /** expire after this many milliseconds. */
  px?: number;
  /** only set if the key does not exist. */
  nx?: boolean;
  /** only set if the key already exists. */
  xx?: boolean;
}

export interface GetExOptions {
  /** set expiry in seconds. */
  ex?: number;
  /** set expiry in milliseconds (takes precedence over `ex`). */
  px?: number;
  /** remove the existing expiry. */
  persist?: boolean;
}

export interface ScanOptions {
  /** glob-style pattern to filter returned keys or members. */
  pattern?: string;
  /** page-size hint; the server may return more or fewer items. */
  count?: number;
}

export interface BitRange {
  start: number;
  end: number;
  /** defaults to `'BYTE'`. */
  unit?: 'BYTE' | 'BIT';
}

export interface ZAddOptions {
  /** only add new members; do not update existing scores. */
  nx?: boolean;
  /** only update existing members; do not add new ones. */
  xx?: boolean;
  /** only update when the new score is greater than the current score. */
  gt?: boolean;
  /** only update when the new score is less than the current score. */
  lt?: boolean;
  /** return count of elements changed (added + updated) instead of added only. */
  ch?: boolean;
}

export interface ZRangeByScoreOptions {
  offset?: number;
  count?: number;
  withScores?: boolean;
}

export type VectorMetric =
  | 'VECTOR_METRIC_COSINE'
  | 'VECTOR_METRIC_EUCLIDEAN'
  | 'VECTOR_METRIC_INNER_PRODUCT';

export type VectorQuantization =
  | 'VECTOR_QUANTIZATION_NONE'
  | 'VECTOR_QUANTIZATION_F16'
  | 'VECTOR_QUANTIZATION_I8';

export interface VAddOptions {
  /** distance metric; defaults to cosine. */
  metric?: VectorMetric;
  quantization?: VectorQuantization;
  /** HNSW M parameter — connections per node. */
  connectivity?: number;
  /** HNSW ef_construction parameter — search width during index build. */
  efConstruction?: number;
}

export type VAddBatchOptions = VAddOptions;

export interface VAddBatchEntry {
  element: string;
  vector: number[];
}

export interface VSimOptions {
  /** HNSW ef_search parameter — recall vs. latency trade-off. */
  efSearch?: number;
}

export interface ScoreMember {
  member: string;
  score: number;
}

export interface VSimResult {
  element: string;
  distance: number;
}

export interface SlowLogEntry {
  id: number;
  /** unix timestamp when the command ran. */
  timestamp: number;
  durationMicros: number;
  command: string;
}

export interface SubscribeEvent {
  /** `"message"` for exact channel matches, `"pmessage"` for pattern matches. */
  kind: string;
  channel: string;
  data: Buffer | null;
  /** set for `"pmessage"` events. */
  pattern?: string;
}

export interface ScanPage {
  /** cursor for the next call; `0` means the scan is complete. */
  cursor: number;
  keys: string[];
}

export interface HScanPage {
  /** cursor for the next call; `0` means the scan is complete. */
  cursor: number;
  fields: Record<string, Buffer>;
}

export interface ZScanPage {
  /** cursor for the next call; `0` means the scan is complete. */
  cursor: number;
  members: ScoreMember[];
}

export interface SScanPage {
  /** cursor for the next call; `0` means the scan is complete. */
  cursor: number;
  members: string[];
}

export interface TimeResult {
  seconds: number;
  microseconds: number;
}

export interface VGetResult {
  exists: boolean;
  vector: number[];
}

export interface VInfoResult {
  exists: boolean;
  info: Record<string, string>;
}

export interface PipelineExecOptions {
  /**
   * When `true` (default), `exec()` rejects with the first `PipelineError` if
   * any command failed on the server. When `false`, `PipelineError` instances
   * are returned inline in the results array.
   */
  throwOnError?: boolean;
}
