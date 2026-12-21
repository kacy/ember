import type {
  BitRange,
  ScanOptions,
  ScoreMember,
  SetOptions,
  VAddOptions,
  VSimOptions,
  ZAddOptions,
  ZRangeByScoreOptions,
} from './types';

export function toBuffer(value: Buffer | string): Buffer {
  return Buffer.isBuffer(value) ? value : Buffer.from(value);
}

export function fieldValuesToRecord(
  fields: Array<{ field: string; value: Buffer }>,
): Record<string, Buffer> {
  const result: Record<string, Buffer> = {};
  for (const fv of fields) {
    result[fv.field] = fv.value;
  }
  return result;
}

export function applyBitRange(req: Record<string, unknown>, range?: BitRange): void {
  if (!range) return;
  req.hasRange = true;
  req.start = range.start;
  req.end = range.end;
  req.unit = range.unit ?? 'BYTE';
}

export function applyVAddOptions(req: Record<string, unknown>, opts: VAddOptions): void {
  if (opts.metric) req.metric = opts.metric;
  if (opts.quantization) req.quantization = opts.quantization;
  if (opts.connectivity != null) req.connectivity = opts.connectivity;
  if (opts.efConstruction != null) req.efConstruction = opts.efConstruction;
}

export function buildSetReq(
  key: string,
  value: Buffer | string,
  opts: SetOptions = {},
): Record<string, unknown> {
  const req: Record<string, unknown> = { key, value: toBuffer(value) };
  if (opts.ex != null) req.expireSeconds = opts.ex;
  if (opts.px != null) req.expireMillis = opts.px;
  if (opts.nx) req.nx = true;
  if (opts.xx) req.xx = true;
  return req;
}

export function buildMSetReq(
  entries: Record<string, Buffer | string>,
): { pairs: Array<{ key: string; value: Buffer }> } {
  const pairs = Object.entries(entries).map(([key, value]) => ({
    key,
    value: toBuffer(value),
  }));
  return { pairs };
}

export function buildHSetReq(
  key: string,
  fields: Record<string, Buffer | string>,
): { key: string; fields: Array<{ field: string; value: Buffer }> } {
  const fieldValues = Object.entries(fields).map(([field, value]) => ({
    field,
    value: toBuffer(value),
  }));
  return { key, fields: fieldValues };
}

export function buildZAddReq(
  key: string,
  members: ScoreMember[],
  opts: ZAddOptions = {},
): Record<string, unknown> {
  const req: Record<string, unknown> = { key, members };
  if (opts.nx) req.nx = true;
  if (opts.xx) req.xx = true;
  if (opts.gt) req.gt = true;
  if (opts.lt) req.lt = true;
  if (opts.ch) req.ch = true;
  return req;
}

export function buildVAddReq(
  key: string,
  element: string,
  vector: number[],
  opts: VAddOptions = {},
): Record<string, unknown> {
  const req: Record<string, unknown> = { key, element, vector };
  applyVAddOptions(req, opts);
  return req;
}

export function buildVSimReq(
  key: string,
  query: number[],
  count: number,
  opts: VSimOptions = {},
): Record<string, unknown> {
  const req: Record<string, unknown> = { key, query, count };
  if (opts.efSearch != null) req.efSearch = opts.efSearch;
  return req;
}

export function buildPingReq(message?: string): Record<string, unknown> {
  const req: Record<string, unknown> = {};
  if (message != null) req.message = message;
  return req;
}

export function buildScanReq(
  cursor: number,
  opts: ScanOptions = {},
  key?: string,
): Record<string, unknown> {
  const req: Record<string, unknown> =
    key !== undefined
      ? { key, cursor, count: opts.count ?? 0 }
      : { cursor, count: opts.count ?? 0 };
  if (opts.pattern != null) req.pattern = opts.pattern;
  return req;
}

export function buildRangeByScoreReq(
  key: string,
  min: string,
  max: string,
  opts: ZRangeByScoreOptions = {},
): Record<string, unknown> {
  const req: Record<string, unknown> = {
    key,
    min,
    max,
    withScores: opts.withScores ?? false,
  };
  if (opts.offset != null) req.offset = opts.offset;
  if (opts.count != null) req.count = opts.count;
  return req;
}

export function buildRandCountReq(
  key: string,
  extra: Record<string, unknown>,
  count?: number,
): Record<string, unknown> {
  const req: Record<string, unknown> = { key, ...extra };
  if (count != null) {
    req.hasCount = true;
    req.count = count;
  }
  return req;
}
