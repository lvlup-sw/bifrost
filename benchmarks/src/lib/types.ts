/**
 * Shared TypeScript types for normalized Bifrost benchmark datasets rendered by Astro + ECharts.
 */
export interface HostEnvironmentInfo {
  benchmarkDotNetVersion: string | null;
  osVersion: string | null;
  processorName: string | null;
  architecture: string | null;
  logicalCoreCount: number | null;
  runtimeVersion: string | null;
  chronometerFrequencyHz: number | null;
  dotNetCliVersion: string | null;
}

export interface RunMetadata {
  runId: string;
  commitSha: string;
  shortSha: string;
  branch: string;
  timestamp: string;
  source: string;
  host: HostEnvironmentInfo | null;
}

export interface SuiteSummary {
  name: string;
  namespace: string;
  category: string;
  benchmarkCount: number;
  methods: string[];
}

export interface BenchmarkEntry {
  id: string;
  suite: string;
  namespace: string;
  category: string;
  method: string;
  methodName: string;
  fullName: string;
  rawParameters: string;
  parameters: Record<string, string | number | boolean>;
  meanNs: number | null;
  errorNs: number | null;
  stdDevNs: number | null;
  ciMarginNs?: number | null;
  medianNs: number | null;
  minNs: number | null;
  maxNs: number | null;
  p95Ns: number | null;
  sampleCount: number | null;
  allocatedBytes: number | null;
  gen0: number | null;
  gen1: number | null;
  gen2: number | null;
  totalOperations: number | null;
}

export interface UncontendedSample {
  repeat: number;
  registrations: number;
  nanosecondsPerRegistration: number;
  bytesPerRegistration: number;
}

export interface ContentionSample {
  scope: string;
  repeat: number;
  actors: number;
  registrationsPerActor: number;
  batchMilliseconds: number;
  p50Microseconds: number;
  p99Microseconds: number;
}

export interface CalendarCatchUpSample {
  cadence: string;
  backlog: number;
  repeat: number;
  wakePasses: number;
  milliseconds: number;
}

export interface SchedulingOverheadCampaign {
  runtime: string | null;
  processors: number | null;
  uncontendedRegistrationReplay: UncontendedSample[];
  concurrentRegistrationReplay: ContentionSample[];
  localCalendarCatchUp: CalendarCatchUpSample[];
}

export interface SoakClassRow {
  binding: string;
  workers: number;
  seconds: number;
  workClass: string;
  offered: number;
  rejected: number;
  dispatched: number;
  offeredSharePct: number;
  dispatchSharePct: number;
  waitP50Ms: number;
  waitP95Ms: number;
  waitP99Ms: number;
  waitMaxMs: number;
}

export interface SoakRunRow {
  binding: string;
  workers: number;
  seconds: number;
  capacity: number;
  residual: number;
  maxOccupancyPct: number;
  meanOccupancyPct: number;
  inBandPct: number;
  allocBytesPerMinMean: number;
  gen0: number;
  gen1: number;
  gen2: number;
  maxBatchWaitSeconds: number;
  depthAdjustedBoundSeconds: number;
  starvationBoundHeld: boolean;
}

export interface SoakCampaign {
  synthetic: boolean;
  classes: SoakClassRow[];
  runs: SoakRunRow[];
}

export interface RunSummary {
  schemaVersion: number;
  metadata: RunMetadata;
  suites: SuiteSummary[];
  benchmarks: BenchmarkEntry[];
  campaigns: {
    schedulingOverhead: SchedulingOverheadCampaign | null;
    soak: SoakCampaign | null;
  };
}

export interface RunsCatalog {
  schemaVersion: number;
  updatedAt: string;
  runs: RunSummary[];
}

/** Highlighted metric callout within a single migration replay act. */
export interface MigrationActHighlight {
  label: string;
  value: string;
  detail: string;
}

/** Per-policy or sub-mode throughput sample within a migration replay act. */
export interface MigrationActRateSample {
  label: string;
  ratePerSec: number;
  context: string;
}

/** Single chronological milestone in the Act 0 -> Act 5 PostgreSQL dispatch replay. */
export interface MigrationAct {
  act: number;
  id: string;
  shortLabel: string;
  axisLabel: string;
  title: string;
  migration: string;
  commitSha: string;
  headlineRatePerSec: number;
  headlineContext: string;
  keyedRatePerSec: number;
  keyedContext: string;
  deltaVsAct0Label: string;
  commitsPerJobLabel: string;
  walLabel: string;
  smokingGun: string;
  architecturalMove: string;
  keyPhysicsMetric: string;
  samples: MigrationActRateSample[];
  highlights: MigrationActHighlight[];
}

/** Reference line rendered across the Act 0 -> Act 5 progression chart. */
export interface CompetitorReferenceLine {
  id: string;
  label: string;
  ratePerSec: number;
  engine: string;
}

/** Per-depth telemetry cell for an engine arm in the 6-engine shootout matrix. */
export interface ShootoutDepthMetrics {
  drainPerSec: number | null;
  secondaryPerSec: number | null;
  commitsPerJob: number | null;
  stmtsPerJob: number | null;
  walKbPerJob: number | null;
  serverMsPerJob: number | null;
  /** pg_stat_wal.wal_sync (PostgreSQL engines) or RocksDB WAL syncs (Restate) per job. */
  walSyncsPerJob?: number | null;
  /** Rounds behind the median, and the fastest and slowest drain among them. */
  runs?: number;
  drainPerSecMin?: number | null;
  drainPerSecMax?: number | null;
}

/** Engine or policy arm in the symmetric 2-vCPU / 4 GiB 6-engine shootout. */
export interface ShootoutArm {
  id: string;
  label: string;
  shortLabel: string;
  engineFamily: 'Bifrost' | 'Restate' | 'Warp' | 'TickerQ' | 'Hangfire' | 'DBOS' | 'Inngest';
  mode: string;
  workersLabel: string;
  featuredInChart: boolean;
  depths: {
    '64': ShootoutDepthMetrics;
    '2048': ShootoutDepthMetrics;
    '20000': ShootoutDepthMetrics;
  };
}

/** Migration 21 -> Migration 22 WAL compaction before/after row at 20,000 jobs. */
export interface WalCompactionRow {
  policy: string;
  mig21WalKbPerJob: number;
  mig22WalKbPerJob: number;
  walDeltaPct: number;
  mig21StmtsPerJob: number;
  mig22StmtsPerJob: number;
  mig21DrainPerSec: number;
  mig22DrainPerSec: number;
  throughputDeltaPct: number;
}

/** Top-level verified dataset driving <MigrationReplayChart />. */
export interface MigrationReplayDataset {
  schemaVersion: number;
  environment: {
    cpu: string;
    runtime: string;
    containerSpec: string;
    postgresVersion: string;
    durabilityFlags: string;
    restateVersion: string;
    dbosVersion: string;
    reproduceCommand: string;
    commit?: string;
    build?: string;
    walSegmentMb?: number;
    recycledWal?: boolean;
    /** Date of the session every shootout number comes from, and its interleaved rounds. */
    session?: string;
    repeats?: number;
  };
  acts: MigrationAct[];
  referenceLines: CompetitorReferenceLine[];
  shootoutArms: ShootoutArm[];
  workflowResults?: Array<{
    arm: string;
    engine: string;
    workload: string;
    depth: number;
    runs: number;
    completedPerSec: number;
    minimum: number;
    maximum: number;
    storeCpuMs: number | null;
    walBytes: number | null;
  }>;
  pacedResults?: Array<{
    arm: string;
    rate: number;
    saturated: number;
    p50Ms: number;
    p99Ms: number;
    worstP99Ms: number;
  }>;
  walCompaction: WalCompactionRow[];
}

