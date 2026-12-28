import drains from '../../../../docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-unified.csv?raw';
import arrivals from '../../../../docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-latency.csv?raw';
import throughput from '../../../../docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-summary.csv?raw';
import latency from '../../../../docs/architecture/benchmarks/postgres-dispatch-2026-12-16-v4.1.0-latency-summary.csv?raw';

const names: Record<string, string> = {
  'Bifrost Fifo': 'Bifrost FIFO',
  'Bifrost Relaxed': 'Bifrost Relaxed',
  'Bifrost KeyedRelaxed': 'Bifrost KeyedRelaxed',
  'bifrost-workflow': 'Bifrost embedded',
  'bifrost-server-workflow': 'Bifrost.Server',
  'bifrost-server': 'Bifrost.Server',
  'bifrost-server-keyed': 'Bifrost.Server',
  'restate-workflow': 'Restate .NET',
  'restate-default': 'Restate .NET',
  'restate-keyed-rules': 'Restate .NET · rules',
  'restate-go-workflow': 'Restate Go',
  'restate-go-default': 'Restate Go',
  'dbos-workflow': 'DBOS Go',
  'dbos-default': 'DBOS Go',
  'dbos-keyed-local': 'DBOS Go · local',
  'restate-latency': 'Restate .NET',
  'dbos-latency': 'DBOS Go',
};

// Harness exports have no quoted fields. Reject schema drift before building the site.
function parse(csv: string): Record<string, string>[] {
  const [header, ...lines] = csv.trim().split(/\r?\n/);
  const keys = header.split(',');
  return lines.map((line) => {
    const values = line.split(',');
    if (line.includes('"') || values.length !== keys.length) throw Error('Invalid benchmark CSV');
    return Object.fromEntries(keys.map((key, i) => [key, values[i]]));
  });
}

const drainRows = parse(drains);
const arrivalRows = parse(arrivals);
const drainSummary = parse(throughput);
const arrivalSummary = parse(latency);

function metric(field: string, label: string, unit: string, digits: number, higher = false) {
  return { field, label, unit, digits, higher };
}
function costs(item: string) {
  return [
    metric('drain_s', 'Elapsed time', 's', 4),
    metric('store_cpu_ms_per_job', 'Storage CPU', 'ms/' + item, 4),
    metric('worker_cpu_ms_per_job', 'Worker CPU', 'ms/' + item, 4),
    metric('wal_b_per_job', 'WAL volume', 'bytes/' + item, 1),
    metric('wal_syncs_per_job', 'WAL syncs', 'syncs/' + item, 4),
    metric('commits_per_job', 'PostgreSQL commits', 'commits/' + item, 4),
    metric('stmts_per_job', 'Storage operations', 'operations/' + item, 4),
  ];
}

const specs = [
  {
    id: 'workflows',
    title: 'Three-step workflows',
    description:
      'Each workflow runs three sequential durable steps from live submission through terminal completion. HTTP/2 server and embedded in-process topologies are grouped separately. Embedded Bifrost used the shared kernel.',
    metrics: [
      metric('completed_workflows_per_s', 'Workflow throughput', 'workflows/s', 1, true),
      metric('steps_per_s', 'Step throughput', 'steps/s', 1, true),
      ...costs('workflow'),
    ],
    groups: [
      {
        label: 'Server (HTTP/2)',
        arms: ['bifrost-server-workflow', 'restate-go-workflow'],
      },
      {
        label: 'Embedded (in-process)',
        arms: ['bifrost-workflow', 'dbos-workflow'],
      },
    ],
  },
  {
    id: 'jobs',
    title: 'Durable job throughput',
    description:
      'Workers clear a fixed backlog of single jobs. HTTP/2 server topologies and embedded in-process topologies are grouped separately, as are unkeyed and per-key limits. DBOS enforces keyed limits locally.',
    metrics: [metric('drain_per_s', 'Job throughput', 'jobs/s', 1, true), ...costs('job')],
    groups: [
      {
        label: 'Server (HTTP/2) · unkeyed',
        arms: ['bifrost-server', 'restate-go-default', 'restate-default'],
      },
      {
        label: 'Embedded (in-process) · unkeyed',
        arms: ['Bifrost Fifo', 'Bifrost Relaxed', 'dbos-default'],
      },
      {
        label: 'Server (HTTP/2) · keyed',
        arms: ['bifrost-server-keyed', 'restate-keyed-rules'],
      },
      {
        label: 'Embedded (in-process) · keyed',
        arms: ['Bifrost KeyedRelaxed', 'dbos-keyed-local'],
      },
    ],
  },
  {
    id: 'latency',
    title: 'Latency under steady arrivals',
    description:
      'Elapsed time from the scheduled arrival to durable completion. The harness offered 100, 1,000 and 4,000 jobs/s independently of completion speed. HTTP/2 server and embedded topologies are separated.',
    metrics: [
      metric('complete_p99_ms', 'p99 completion', 'ms', 3),
      metric('complete_p50_ms', 'p50 completion', 'ms', 3),
      metric('complete_p90_ms', 'p90 completion', 'ms', 3),
      metric('complete_p999_ms', 'p99.9 completion', 'ms', 3),
      metric('complete_max_ms', 'Maximum latency', 'ms', 3),
      metric('achieved_per_s', 'Achieved throughput', 'jobs/s', 3, true),
    ],
    groups: [
      {
        label: 'Server (HTTP/2)',
        arms: ['bifrost-server', 'restate-latency'],
      },
      {
        label: 'Embedded (in-process)',
        arms: ['Bifrost Fifo', 'Bifrost Relaxed', 'Bifrost KeyedRelaxed', 'dbos-latency'],
      },
    ],
  },
];

function number(value: string) {
  if (value === '') return null;
  if (!Number.isFinite(Number(value))) throw Error('Invalid measurement: ' + value);
  return Number(value);
}

function roundValue(row: Record<string, string>, field: string, size: number) {
  if (['drain_per_s', 'completed_workflows_per_s', 'steps_per_s'].includes(field)) {
    if (!(+row.drain_s > 0)) throw Error('Invalid elapsed time');
    return (size * (field === 'steps_per_s' ? 3 : 1)) / +row.drain_s;
  }
  return number(row[field]);
}

function reportCell(spec: (typeof specs)[number], arm: string, size: number) {
  const paced = spec.id === 'latency';
  const sizeField = paced ? 'offered_per_s' : 'jobs';
  const matches = (row: Record<string, string>) => row.arm === arm && +row[sizeField] === size;
  const summary = (paced ? arrivalSummary : drainSummary).filter(matches);
  const rows = (paced ? arrivalRows : drainRows).filter(matches).sort((a, b) => +a.run - +b.run);
  if (
    summary.length !== 1 ||
    summary[0].runs !== '5' ||
    rows.length !== 5 ||
    rows.some(
      (row, i) => +row.run !== i + 1 || (spec.id === 'workflows' && +row.completed_workflows !== size),
    )
  ) {
    throw Error('Incomplete rounds for ' + arm + ' at ' + size);
  }
  if (!names[arm] || (paced && rows.some((row) => !['True', 'False'].includes(row.saturated)))) {
    throw Error('Invalid benchmark arm or saturation flag: ' + arm);
  }
  const saturated = rows.map((row) => row.saturated === 'True');
  if (paced && saturated.filter(Boolean).length !== +summary[0].saturated_runs)
    throw Error('Invalid saturation count');
  const measurements = spec.metrics.map(({ field, digits }) => {
    const median = number(summary[0][field + '_median']);
    const rounds = rows.map((row) => roundValue(row, field, size));
    if (
      (median === null && !(field === 'commits_per_job' && arm.startsWith('restate-'))) ||
      rounds.some((value) => (value === null) !== (median === null))
    )
      throw Error('Missing value for ' + field);
    const middle = rounds.slice().sort((a, b) => Number(a) - Number(b))[2];
    if (median !== null && Math.abs(Number(middle) - median) > 0.50001 * Math.pow(10, -digits))
      throw Error('Median differs from rounds for ' + arm + ' ' + field);
    return { median, rounds };
  });
  return { saturated, measurements };
}

/** Follow compare.py and calculate round rates from elapsed time before rounding. */
function reportFor(spec: (typeof specs)[number]) {
  const paced = spec.id === 'latency';
  const sizes = paced ? [100, 1000, 4000] : [64, 2048, 20000];
  const engine = (arm: string) => ({
    name: names[arm],
    cells: sizes.map((size) => reportCell(spec, arm, size)),
  });
  const groups = spec.groups.map((group) => ({
    label: group.label,
    engines: group.arms.map(engine),
  }));
  return {
    id: spec.id,
    title: spec.title,
    description: spec.description,
    metrics: spec.metrics,
    groups,
    sizes,
    paced,
  };
}

export const reports = specs.map(reportFor);

export type Report = (typeof reports)[number];
