import suiteACsv from '../../../docs/architecture/benchmarks/2026-12-24-suite-a-nonlinear-baseline.csv?raw';
import suiteBCsv from '../../../docs/architecture/benchmarks/2026-12-24-suite-b-waits-tx-baseline.csv?raw';
import suiteCCsv from '../../../docs/architecture/benchmarks/2026-12-24-suite-c-stress-baseline.csv?raw';
import suiteDCsv from '../../../docs/architecture/benchmarks/2026-12-24-suite-d-subsystems-baseline.csv?raw';

export const TOPOLOGY_BUCKETS = [
  { id: 'embedded-in-process', label: 'Embedded (in-process)' },
  { id: 'http2-server', label: 'Server (HTTP/2)' },
  { id: 'event-driven-broker', label: 'Event-Driven Broker' },
  { id: 'multi-cell-distributed', label: 'Multi-Cell Distributed' },
] as const;

export type TopologyBucketId = (typeof TOPOLOGY_BUCKETS)[number]['id'];

const VALID_BUCKETS = new Set<string>(TOPOLOGY_BUCKETS.map((b) => b.id));

export interface SuiteRow {
  suite: string;
  topologyBucket: TopologyBucketId;
  workload: string;
  arm: string;
  engine: string;
  pgMajor: string;
  depth: number;
  payloadBytes: number;
  handlerDelayMs: number;
  runsPerSec: number;
  walBytesPerUnit: number | null;
  p95Ms: number | null;
  p99Ms: number | null;
  wakeLagP99Ms: number | null;
  quietTenantP99Ms: number | null;
  recoveryTakeoverMs: number | null;
}

export interface SuiteBucketView {
  bucket: TopologyBucketId;
  label: string;
  rows: SuiteRow[];
}

export interface SuiteSection {
  id: 'suite-a' | 'suite-b' | 'suite-c' | 'suite-d';
  label: string;
  title: string;
  description: string;
  csvHref: string;
  reportHref: string;
  workloads: string[];
  buckets: SuiteBucketView[];
}

function parseOptionalNumber(raw: string): number | null {
  if (!raw || raw.trim() === '') return null;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) throw Error(`Invalid numeric benchmark measurement: ${raw}`);
  return parsed;
}

/**
 * Fail-closed DR-1 / U-20 CSV parser.
 * Rejects any row that failed its durability barrier probe, deterministic census, or topology classification.
 */
function parseSuiteCsv(csv: string): SuiteRow[] {
  const [header, ...lines] = csv.trim().split(/\r?\n/);
  const keys = header.split(',');
  return lines
    .filter((line) => line.trim().length > 0)
    .map((line) => {
      const values = line.split(',');
      if (line.includes('"') || values.length !== keys.length) {
        throw Error('Invalid Suite A-D benchmark CSV schema');
      }
      const record = Object.fromEntries(keys.map((k, i) => [k, values[i]]));
      if (record.barrier_verified !== 'true') {
        throw Error(`Unverified durability barrier for ${record.arm} (${record.suite})`);
      }
      if (record.census_verified !== 'true') {
        throw Error(`Unverified deterministic census for ${record.arm} (${record.suite})`);
      }
      if (!VALID_BUCKETS.has(record.topology_bucket)) {
        throw Error(`Unknown topology bucket '${record.topology_bucket}' for ${record.arm} (U-20)`);
      }
      const runsPerSec = parseOptionalNumber(record.runs_per_s);
      if (runsPerSec === null || runsPerSec <= 0) {
        throw Error(`Missing runs_per_s for ${record.arm}`);
      }
      return {
        suite: record.suite,
        topologyBucket: record.topology_bucket as TopologyBucketId,
        workload: record.workload,
        arm: record.arm,
        engine: record.engine,
        pgMajor: record.pg_major,
        depth: Number(record.depth),
        payloadBytes: Number(record.payload_bytes || '0'),
        handlerDelayMs: Number(record.handler_delay_ms || '0'),
        runsPerSec,
        walBytesPerUnit: parseOptionalNumber(record.wal_b_per_unit),
        p95Ms: parseOptionalNumber(record.p95_ms),
        p99Ms: parseOptionalNumber(record.p99_ms),
        wakeLagP99Ms: parseOptionalNumber(record.wake_lag_p99_ms),
        quietTenantP99Ms: parseOptionalNumber(record.quiet_tenant_p99_ms),
        recoveryTakeoverMs: parseOptionalNumber(record.recovery_takeover_ms),
      };
    });
}

/** Keep each topology in its own comparison group throughout the suite (U-20). */
function buildSuiteSection(
  id: SuiteSection['id'],
  label: string,
  title: string,
  description: string,
  slug: string,
  csv: string,
): SuiteSection {
  const rows = parseSuiteCsv(csv);
  const workloads = Array.from(new Set(rows.map((r) => r.workload)));
  const buckets: SuiteBucketView[] = TOPOLOGY_BUCKETS.map((bucket) => ({
    bucket: bucket.id,
    label: bucket.label,
    rows: rows.filter((r) => r.topologyBucket === bucket.id),
  })).filter((group) => group.rows.length > 0);

  const base = 'https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/';
  return {
    id,
    label,
    title,
    description,
    csvHref: `${base}${slug}.csv`,
    reportHref: `${base}${slug}.md`,
    workloads,
    buckets,
  };
}

export const suiteSections: SuiteSection[] = [
  buildSuiteSection(
    'suite-a',
    'Suite A · Non-linear graphs',
    'Fork/join, dynamic loops, retries and sagas',
    'Non-linear DAG execution: diamond fan-out/fan-in (A1), deterministic 70/30 branching + bounded loop + nested subworkflow (A2), and fault injection with bounded retry and saga compensation (A3).',
    '2026-12-24-suite-a-nonlinear-baseline',
    suiteACsv,
  ),
  buildSuiteSection(
    'suite-b',
    'Suite B · Waits & transactions',
    'Durable timers, signals, approvals and atomic outbox',
    'Slot-releasing durable Sleep timers (B1), early-buffered and late external signals/approvals with zero orphaned mailbox rows (B2), and caller-owned atomic NpgsqlTransaction admission with End.Emit outbox (B3).',
    '2026-12-24-suite-b-waits-tx-baseline',
    suiteBCsv,
  ),
  buildSuiteSection(
    'suite-c',
    'Suite C · Production stress',
    'Multi-tenant fairness, payload/IO matrix, bloat and SIGKILL',
    'Noisy-neighbor tenant isolation across allocator and server policies (C1), 64 B / 4 KiB / 32 KiB × 0 / 10 / 50 ms payload/IO matrix (C2), and 250k+ row bloat search, recurring schedules, and OS SIGKILL lease takeover (C3).',
    '2026-12-24-suite-c-stress-baseline',
    suiteCCsv,
  ),
  buildSuiteSection(
    'suite-d',
    'Suite D · Subsystems & multi-cell',
    'Agent streaming, step memoization, pgvector ontology and R14 cells',
    'Concurrent AgentStepBase streaming and PostgresAttemptStepMemoizer replay speedups (D1), disposable pgvector HNSW filtered hybrid retrieval + zero-N+1 2-hop SQL traversal + guardrails/ledgers (D2), and two-cell Revision 14 forwarding, escrow borrowing, and fenced bucket cutover (D3).',
    '2026-12-24-suite-d-subsystems-baseline',
    suiteDCsv,
  ),
];
