// The parts of CONTRACT.md that do not depend on the engine: strict settings, shared input, statistics and rows.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";

export const ROW_COLUMNS = `arm,entry,engine,store,depth,variant,units,started,window_s,runs_per_s,saturated,
p50_ms,p95_ms,p99_ms,max_ms,samples,
timer_lag_p50_ms,timer_lag_p99_ms,wake_lag_p50_ms,wake_lag_p99_ms,
quiet_p50_ms,quiet_p95_ms,quiet_p99_ms,noisy_per_s,jain,
takeover_ms,delivery_lag_p50_ms,delivery_lag_p99_ms,recall,overhead_ms,
commits_per_unit,stmts_per_unit,wal_b_per_unit,db_ms_per_unit,wal_syncs_per_unit,store_cpu_ms_per_unit,worker_cpu_ms_per_unit,
retries,compensations,children,re_executions,resends,parked_peak,parked_slots,peak_handlers,
work_verified,census_verified,profile_sha256`.replaceAll("\n", "").split(",");

/** Wraps settings so that a missing key is an error at the place that reads it. */
export function strict(value, path) {
  if (value === null || typeof value !== "object") return value;
  return new Proxy(value, {
    get(target, key) {
      if (typeof key === "symbol" || key in target) return strict(target[key], `${path}.${String(key)}`);
      throw new Error(`Missing setting ${path}.${key}`);
    },
  });
}

export function readProfile() {
  const file = process.env.BENCH_PROFILE;
  if (!file) throw new Error("BENCH_PROFILE is not set");
  const raw = readFileSync(file);
  return { profile: strict(JSON.parse(raw), "profile"), sha256: createHash("sha256").update(raw).digest("hex") };
}

const ALPHABET = Buffer.from("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_");
const FIXED = Buffer.from('"status":"open",');
const MASK = (1n << 64n) - 1n;
const GOLDEN = 0x9e3779b97f4a7c15n;

/** The SplitMix64 payload of CONTRACT.md section 7. It works on 32-bit halves, because BigInt draws are too slow for a load generator. */
export function payload(kind, seed, index, size) {
  if (kind !== "json" && kind !== "random") throw new Error(`Unknown payload kind ${kind}`);
  const state = (BigInt(seed) ^ (BigInt(index) * GOLDEN)) & MASK;
  let hi = Number(state >> 32n);
  let lo = Number(state & 0xffffffffn);
  const text = Buffer.allocUnsafe(size);
  for (let at = 0; at < size; at++) {
    if (kind === "json" && (at >> 4) % 4 !== 0) {
      text[at] = FIXED[at & 15];
      continue;
    }
    lo += 0x7f4a7c15;
    hi = (hi + 0x9e3779b9 + (lo > 0xffffffff ? 1 : 0)) >>> 0;
    lo >>>= 0;
    let h = hi ^ (hi >>> 30);
    let l = lo ^ ((lo >>> 30) | (hi << 2));
    h = Math.imul(h, 0x1ce4e5b9) + Math.imul(l, 0xbf58476d) + mulHigh(l, 0x1ce4e5b9);
    l = Math.imul(l, 0x1ce4e5b9);
    l ^= (l >>> 27) | (h << 5);
    h ^= h >>> 27;
    h = Math.imul(h, 0x133111eb) + Math.imul(l, 0x94d049bb) + mulHigh(l, 0x133111eb);
    l = Math.imul(l, 0x133111eb);
    text[at] = ALPHABET[(l ^ ((l >>> 31) | (h << 1))) & 63];
  }
  return text.toString("latin1");
}

/** The high 32 bits of an unsigned 32 by 32 bit product. */
function mulHigh(a, b) {
  const al = a & 0xffff, ah = a >>> 16, bl = b & 0xffff, bh = b >>> 16;
  const mid = ah * bl + ((al * bl) >>> 16);
  const low = al * bh + (mid & 0xffff);
  return (ah * bh + Math.floor(mid / 65536) + Math.floor(low / 65536)) | 0;
}

export const checksum = text => createHash("sha256").update(text).digest("hex").slice(0, 16);

export function checkPayloadVectors() {
  const vectors = JSON.parse(readFileSync(new URL("../testdata/payloads.json", import.meta.url)));
  for (const { kind, seed, index, size, head, checksum: expected } of vectors) {
    const text = payload(kind, seed, index, size);
    if (!text.startsWith(head) || text.length !== size || checksum(text) !== expected) {
      throw new Error(`Payload vector ${kind}/${index}/${size} does not match testdata/payloads.json`);
    }
  }
  return vectors.length;
}

/** The 2 ms cover a store with millisecond timestamps. A run that ends or a timer that fires earlier is a defect. */
export const MAX_EARLY_MS = 2;

/** Nearest-rank percentiles. The p99 stays blank below the sample floor of the profile. No value, or a value before the due time, throws. */
export function percentiles(values, minP99Samples) {
  if (values.length === 0) throw new Error("No run or operation was measured");
  const sorted = Float64Array.from(values).sort();
  if (sorted[0] < -MAX_EARLY_MS) throw new Error(`A value is ${-sorted[0]} ms before the due time`);
  const rank = q => sorted[Math.max(0, Math.ceil(q * sorted.length) - 1)].toFixed(3);
  return { p50: rank(0.5), p95: rank(0.95), p99: sorted.length >= minP99Samples ? rank(0.99) : "", max: rank(1) };
}

/** The largest number of handlers that ran at the same time. Their times come from one clock, so they can be from different processes. */
export function mostAtOnce(handlers) {
  const changes = handlers.flatMap(({ begin, end }) => [[begin, 1], [end, -1]]).sort((a, b) => a[0] - b[0] || b[1] - a[1]);
  let open = 0;
  let most = 0;
  for (const [, delta] of changes) most = Math.max(most, open += delta);
  return most;
}

/** The least number of noisy runs at any time in the window that the server had accepted and not finished. */
export function smallestBacklog({ from, to }, runs) {
  const changes = runs.flatMap(run => [[run.acceptedAt, 1], [run.finished, -1]]).sort((a, b) => a[0] - b[0] || b[1] - a[1]);
  let open = 0;
  for (const [at, delta] of changes) if (at <= from) open += delta;
  let least = open;
  for (const [at, delta] of changes) if (at > from && at < to) least = Math.min(least, open += delta);
  return least;
}

/** Whether an arm did not sustain an open load: under 99% of the start calls began in time, or over 5% of the window runs were open at its end. */
export const isSaturated = ({ onTime, calls, open, due }) => onTime < 0.99 * calls || open > 0.05 * due;

export function csvLine(row) {
  const unknown = Object.keys(row).filter(key => !ROW_COLUMNS.includes(key));
  if (unknown.length > 0) throw new Error(`Unknown row columns ${unknown}`);
  return ROW_COLUMNS.map(column => {
    const text = String(row[column] ?? "");
    return /[",\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
  }).join(",");
}
