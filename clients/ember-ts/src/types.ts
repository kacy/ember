import type * as grpc from '@grpc/grpc-js';

export interface ClientOptions {
  /** Sent as the `authorization` metadata header. */
  password?: string;
  /**
   * ACL user sent as the `username` metadata header whenever non-empty,
   * including for passwordless (`nopass`) ACL users.
   */
  username?: string;
  /** Connect over TLS (required when the server sets `tls-port`). */
  tls?: boolean;
  /** PEM CA certificates to trust instead of the system CAs; implies `tls: true`. */
  rootCerts?: Buffer;
  /** PEM client certificate chain for mutual TLS (mTLS); requires `clientKey` and implies `tls: true`. */
  clientCert?: Buffer;
  /** PEM client private key for mutual TLS (mTLS); requires `clientCert` and implies `tls: true`. */
  clientKey?: Buffer;
  /**
   * Default per-RPC timeout in milliseconds for unary and pipeline calls.
   * Not applied to long-lived `subscribe` streams unless explicitly passed.
   */
  timeoutMs?: number;
  /** Optional low-level gRPC channel arguments forwarded to `@grpc/grpc-js`. */
  channelOptions?: grpc.ChannelOptions;
}

export interface PoolOptions extends ClientOptions {
  /** Number of independent gRPC channels in the pool; defaults to `4`. */
  size?: number;
}

export interface SetOptions {
  /** Expire after this many seconds. */
  ex?: number;
  /** Expire after this many milliseconds. */
  px?: number;
  /** Only set if the key does not exist. */
  nx?: boolean;
  /** Only set if the key already exists. */
  xx?: boolean;
}

export interface GetExOptions {
  /** Set expiry in seconds. */
  ex?: number;
  /** Set expiry in milliseconds (takes precedence over `ex`). */
  px?: number;
  /** Remove the existing expiry. */
  persist?: boolean;
}

export interface ScanOptions {
  /** Glob-style pattern to filter returned keys or members. */
  pattern?: string;
  /** Page-size hint; the server may return more or fewer items. */
  count?: number;
}

export interface BitRange {
  start: number;
  end: number;
  /** Defaults to `'BYTE'`. */
  unit?: 'BYTE' | 'BIT';
}

export interface ZAddOptions {
  /** Only add new members; do not update existing scores. */
  nx?: boolean;
  /** Only update existing members; do not add new ones. */
  xx?: boolean;
  /** Only update when the new score is greater than the current score. */
  gt?: boolean;
  /** Only update when the new score is less than the current score. */
  lt?: boolean;
  /** Return count of elements changed (added + updated) instead of added only. */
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
  /** Distance metric; defaults to cosine. */
  metric?: VectorMetric;
  quantization?: VectorQuantization;
  /** HNSW M parameter (connections per node). */
  connectivity?: number;
  /** HNSW ef_construction parameter (search width during index build). */
  efConstruction?: number;
}

export type VAddBatchOptions = VAddOptions;

export interface VAddBatchEntry {
  element: string;
  vector: number[];
}

export interface VSimOptions {
  /** HNSW ef_search parameter (recall vs. latency trade-off). */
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
  /** Unix timestamp when the command ran. */
  timestamp: number;
  durationMicros: number;
  command: string;
}

export interface SubscribeEvent {
  /** `"message"` for exact channel matches, `"pmessage"` for pattern matches. */
  kind: string;
  channel: string;
  data: Buffer | null;
  /** Set for `"pmessage"` events. */
  pattern?: string;
}

export interface ScanPage {
  /** Cursor for the next call; `0` means the scan is complete. */
  cursor: number;
  keys: string[];
}

export interface HScanPage {
  /** Cursor for the next call; `0` means the scan is complete. */
  cursor: number;
  fields: Record<string, Buffer>;
}

export interface ZScanPage {
  /** Cursor for the next call; `0` means the scan is complete. */
  cursor: number;
  members: ScoreMember[];
}

export interface SScanPage {
  /** Cursor for the next call; `0` means the scan is complete. */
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

export interface SubscribeOptions {
  /**
   * Optional timeout in milliseconds for the subscription stream.
   * Long-lived subscriptions do not inherit the client's default `timeoutMs`.
   */
  timeoutMs?: number;
}

export interface PipelineExecOptions {
  /**
   * When `true` (default), `exec()` rejects with the first `PipelineError` if
   * any command failed on the server. When `false`, `PipelineError` instances
   * are returned inline in the results array.
   */
  throwOnError?: boolean;
  /** Per-batch timeout in milliseconds; overrides the client's default `timeoutMs`. */
  timeoutMs?: number;
}
