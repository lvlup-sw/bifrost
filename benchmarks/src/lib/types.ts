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
