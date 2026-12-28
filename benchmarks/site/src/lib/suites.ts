/**
 * Suites A to D. src/data/suites.json is the only source: benchmarks/probes/suite-site-data.py writes it, and only from
 * a session that qualify.py accepts. A verdict comes from suite-comparisons.csv and is never computed here.
 */
import data from '../data/suites.json';

export type Suite = 'suite-a' | 'suite-b' | 'suite-c' | 'suite-d';

export interface Entry {
  suite: Suite;
  code: string;
  entry: string;
  load: 'closed' | 'open' | 'parked' | 'fixed';
  metric: string;
  better: 'higher' | 'lower';
  cells: { depth: number; variant: string }[];
  arms: { arm: string; engine: string; role: 'ranked' | 'control' | 'diagnostic'; bucket: string }[];
  exclusions: { engine: string; reason: string }[];
  /** Notes by engine. The key `all` concerns the whole workload. */
  notes: Record<string, string>;
}

interface Result {
  entry: string;
  topology_bucket: string;
  arm: string;
  depth: number;
  variant?: string;
}

/** One arm and cell of suite-summary.csv. A blank field of the file is absent. */
export interface Summary extends Result {
  role: string;
  runs: number;
  samples?: number;
  window_s?: number;
  p99_ms?: number;
  barrier_verified: string;
  census_verified: string;
  work_verified: string;
  metric_median?: number;
  metric_min?: number;
  metric_max?: number;
  saturated_runs?: number;
  wal_b_per_unit?: number;
  store_cpu_ms_per_unit?: number;
  worker_cpu_ms_per_unit?: number;
}

/**
 * One line of suite-comparisons.csv. `against` is absent if the bucket has no other ranked arm. `ratio` is absent too if an arm
 * did not sustain the load, and the verdict then names that arm.
 */
export interface Comparison extends Result {
  against?: string;
  rounds?: number;
  ratio?: number;
  low?: number;
  high?: number;
  coverage?: number;
  verdict: string;
}

export interface Session {
  suites: Suite[];
  provenance: {
    revision: string;
    started: string;
    finished: string;
    rounds: number;
    seed: number;
    pgMajor: number | string;
    profileSha256: string;
    matrixSha256: string;
    host: { cpu: string; cpus: number | string; memory: string; kernel: string; storeCpus: string; workerCpus: string; filesystem: string };
    images: Record<string, { reference: string; digest: string }>;
    resumes: { utc: string; fromRound: number }[];
    /** The attempts of a round that a resume replaced. */
    superseded: { round: number; started: string; finished: boolean; failedBlocks: string[]; hostErrors: string[] }[];
  };
  /** The number of verdicts of the whole session, and how many would be wrong by chance if no real difference existed. */
  verdicts: { verdicts: number; coverage: number; wrong_by_chance: number };
  entries: Entry[];
  summaries: Summary[];
  comparisons: Comparison[];
}

/** The least that a published session has. qualify.py uses the same numbers, whatever the profile of the session asks for. */
interface Floors {
  min_rounds: number;
  min_window_s: number;
  min_effect: number;
  min_p99_samples: number;
  /** The workloads that measure a number of operations and not a window, and how many they need. */
  samples: Record<string, number>;
}

interface SuiteData {
  schema: number;
  plan: { profileSha256: string; matrixSha256: string; floors: Floors; entries: Entry[] };
  sessions: Session[];
}

const { plan, sessions } = data as unknown as SuiteData;

/** Whether the load of a cell was long enough. */
function isLongEnough({ entry, samples = 0, window_s: windowS = 0, p99_ms: p99 }: Summary, floors: Floors): boolean {
  const enough = entry in floors.samples ? samples >= floors.samples[entry] : windowS >= floors.min_window_s;
  return enough && (p99 === undefined || samples >= floors.min_p99_samples);
}

/** The values of suite-comparisons.csv have six digits. */
const rounding = 1e-5;

/** Whether a verdict follows from its interval and its median effect. */
function isDecided({ verdict, ratio = 1, low = 1, high = 1 }: Comparison, floors: Floors): boolean {
  switch (verdict) {
    case 'better': return low >= 1 && ratio >= 1 + floors.min_effect - rounding;
    case 'worse': return high <= 1 && 1 / ratio >= 1 + floors.min_effect - rounding;
    default: return true;
  }
}

/**
 * Stops the build if a session has a result that the script does not write: one that is not verified, has too few rounds or
 * a load that is too short, is in the wrong bucket or role, or compares arms that are not ranked in the same bucket. An edit
 * by hand can add one.
 */
function requireQualified(session: Session): void {
  const { rounds } = session.provenance;
  const { floors } = plan;
  if (rounds < floors.min_rounds || rounds % 2 === 0) {
    throw new Error(`suites.json has a session of ${rounds} rounds`);
  }

  const armOf = (row: Result, name: string | undefined) => session.entries.find((entry) => entry.entry === row.entry)
    ?.arms.find((arm) => arm.arm === name && arm.bucket === row.topology_bucket);

  for (const row of session.summaries) {
    const cell = `${row.arm} at depth ${row.depth}`;
    if (row.barrier_verified !== 'true' || row.census_verified !== 'true' || row.work_verified !== 'true' || row.runs !== rounds) {
      throw new Error(`suites.json has the unverified result of ${cell}`);
    }

    if (!isLongEnough(row, floors)) {
      throw new Error(`suites.json has ${cell} with a load that is too short`);
    }

    if (armOf(row, row.arm)?.role !== row.role) {
      throw new Error(`suites.json has ${cell} in the bucket ${row.topology_bucket} as ${row.role}, and its entry does not`);
    }
  }

  if (session.verdicts.verdicts < session.comparisons.filter((row) => row.ratio !== undefined).length) {
    throw new Error('suites.json has more verdicts than its session states');
  }

  const saturated = (name: string, row: Result) => session.summaries.some((cell) =>
    cell.arm === name && cell.depth === row.depth && cell.variant === row.variant && (cell.saturated_runs ?? 0) > 0);

  for (const row of session.comparisons) {
    const compared = row.against === undefined ? [row.arm] : [row.arm, row.against];
    if (compared.some((name) => armOf(row, name)?.role !== 'ranked')) {
      throw new Error(`suites.json compares ${compared.join(' with ')}, which are not both ranked in ${row.topology_bucket}`);
    }

    const isLate = compared.some((name) => saturated(name, row));
    if (isLate && row.against !== undefined && row.ratio !== undefined) {
      throw new Error(`suites.json has a ratio of ${compared.join(' and ')}, and one of them did not sustain the load`);
    }

    if (!isDecided(row, floors)) {
      throw new Error(`suites.json says that ${compared.join(' is ' + row.verdict + ' than ')}, and the ratio does not show it`);
    }
  }
}

sessions.forEach(requireQualified);

export const hasSession = sessions.length > 0;

/** The strict topology buckets in display order (U-20). */
const buckets = [
  { id: 'embedded-in-process', label: 'Embedded in the worker process' },
  { id: 'http2-server', label: 'Server over HTTP/2' },
  { id: 'event-driven-broker', label: 'Event-driven or with a broker' },
  { id: 'multi-cell-distributed', label: 'More than one cell' },
];

const titles: Record<Suite, string> = {
  'suite-a': 'Forks, branches, loops and compensation',
  'suite-b': 'Timers, signals, approvals and transactional messages',
  'suite-c': 'Tenants, payloads, run search, schedules and lost workers',
  'suite-d': 'Memos, agent streams, vector search and cells',
};

const metrics: Record<string, string> = {
  runs_per_s: 'Runs/s',
  p95_ms: 'p95 latency (ms)',
  p99_ms: 'p99 latency (ms)',
  max_ms: 'Longest operation (ms)',
  wake_lag_p99_ms: 'p99 wake lag (ms)',
  quiet_p99_ms: 'p99 latency of the quiet tenants (ms)',
  takeover_ms: 'Takeover (ms)',
  overhead_ms: 'Overhead (ms)',
};

/** The unit of a depth. In a fixed load it depends on the workload, so CONTRACT.md defines it. */
const depths: Record<Entry['load'], string> = {
  closed: 'runs in flight',
  open: 'arrivals/s',
  parked: 'parked runs',
  fixed: '',
};

export const metricLabel = (entry: Entry) => metrics[entry.metric] ?? entry.metric;

/** The size of a cell in words. The backlog of a noisy tenant is a depth, and its open load has another rate. */
export function cellLabel(entry: Entry, cell: { depth: number; variant?: string }): string {
  const unit = entry.entry === 'noisy-neighbor' ? 'runs of the noisy tenant' : depths[entry.load];
  const depth = cell.depth.toLocaleString('en-US');
  return [unit ? `${depth} ${unit}` : `depth ${depth}`, ...(cell.variant ? cell.variant.split(';') : [])].join(', ');
}

/** The arms, results, verdicts and notes of one workload in each bucket that it uses. */
function bucketsOf(entry: Entry, session: Session | undefined) {
  return buckets.flatMap(({ id, label }) => {
    const arms = entry.arms.filter((arm) => arm.bucket === id);
    if (arms.length === 0) {
      return [];
    }

    const here = (row: Result) => row.entry === entry.entry && row.topology_bucket === id;
    const engines = [...new Set(arms.map((arm) => arm.engine))];
    return [{
      id,
      label,
      arms,
      summaries: (session?.summaries ?? []).filter(here),
      comparisons: (session?.comparisons ?? []).filter(here),
      notes: engines.flatMap((engine) => (entry.notes[engine] ? [{ engine, text: entry.notes[engine] }] : [])),
    }];
  });
}

export const suites = (Object.keys(titles) as Suite[]).map((id) => {
  const session = sessions.find((candidate) => candidate.suites.includes(id));
  const entries = (session?.entries ?? plan.entries).filter((entry) => entry.suite === id);
  return {
    id,
    label: `Suite ${id.slice(-1).toUpperCase()}`,
    title: titles[id],
    session,
    planChanged: session !== undefined
      && (session.provenance.matrixSha256 !== plan.matrixSha256 || session.provenance.profileSha256 !== plan.profileSha256),
    entries: entries.map((entry) => ({ ...entry, buckets: bucketsOf(entry, session) })),
  };
});
