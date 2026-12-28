/**
 * Normalizes BenchmarkDotNet JSON reports, scheduling overhead probes, and soak campaign CSVs
 * into a unified run summary schema and Bencher Metric Format (BMF) JSON payload.
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

/** Parse a BenchmarkDotNet parameter string (e.g. "CandidateCount=5&Flag=True") into an object. */
export function parseParametersString(rawParameters) {
  if (!rawParameters || typeof rawParameters !== 'string') {
    return {};
  }
  const result = {};
  for (const part of rawParameters.split('&')) {
    const trimmed = part.trim();
    if (!trimmed) {
      continue;
    }
    const eqIndex = trimmed.indexOf('=');
    if (eqIndex <= 0) {
      result[trimmed] = true;
      continue;
    }
    const key = trimmed.slice(0, eqIndex).trim();
    const rawVal = trimmed.slice(eqIndex + 1).trim();
    if (rawVal === 'True' || rawVal === 'true') {
      result[key] = true;
    } else if (rawVal === 'False' || rawVal === 'false') {
      result[key] = false;
    } else if (/^-?\d+(\.\d+)?$/.test(rawVal)) {
      result[key] = Number(rawVal);
    } else {
      result[key] = rawVal;
    }
  }
  return result;
}

/** Derive a concise category label from a Bifrost benchmark namespace. */
export function deriveCategory(namespaceName) {
  if (!namespaceName || typeof namespaceName !== 'string') {
    return 'General';
  }
  const markers = [
    '.Subsystems.',
    '.Comparative.',
    '.Integration.',
    'Bifrost.Benchmarks.',
    'Strategos.Benchmarks.',
  ];
  for (const marker of markers) {
    const idx = namespaceName.indexOf(marker);
    if (idx === -1) continue;
    const rest = namespaceName.slice(idx + marker.length);
    return rest || 'General';
  }
  return namespaceName;
}

function toFiniteOrNull(value) {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function normalizeBdnHost(hostInfo) {
  if (!hostInfo || typeof hostInfo !== 'object') {
    return null;
  }
  return {
    benchmarkDotNetVersion: hostInfo.BenchmarkDotNetVersion ?? null,
    osVersion: hostInfo.OsVersion ?? null,
    processorName: hostInfo.ProcessorName ?? null,
    architecture: hostInfo.Architecture ?? null,
    logicalCoreCount: toFiniteOrNull(hostInfo.LogicalCoreCount ?? hostInfo.ProcessorCount),
    runtimeVersion: hostInfo.RuntimeVersion ?? null,
    chronometerFrequencyHz: toFiniteOrNull(hostInfo.ChronometerFrequency?.Hertz),
    dotNetCliVersion: hostInfo.DotNetCliVersion ?? null,
  };
}

/** Parse one BenchmarkDotNet JsonExporter.Full report object. */
export function parseBdnReport(reportJson) {
  if (!reportJson || typeof reportJson !== 'object') {
    throw new Error('Expected BenchmarkDotNet report JSON object.');
  }
  const host = normalizeBdnHost(reportJson.HostEnvironmentInfo);
  const rawBenchmarks = Array.isArray(reportJson.Benchmarks) ? reportJson.Benchmarks : [];
  const benchmarks = rawBenchmarks.map((entry) => {
    const type = String(entry.Type ?? 'UnknownSuite');
    const method = String(entry.MethodTitle ?? entry.Method ?? 'UnknownMethod');
    const rawParams = typeof entry.Parameters === 'string' ? entry.Parameters.trim() : '';
    const params = parseParametersString(rawParams);
    const id = rawParams ? `${type}.${method}(${rawParams})` : `${type}.${method}`;
    const stats = entry.Statistics ?? {};
    const percentiles = stats.Percentiles ?? {};
    const memory = entry.Memory ?? {};

    return {
      id,
      suite: type,
      namespace: String(entry.Namespace ?? ''),
      category: deriveCategory(entry.Namespace),
      method,
      methodName: String(entry.Method ?? method),
      fullName: String(entry.FullName ?? id),
      rawParameters: rawParams,
      parameters: params,
      meanNs: toFiniteOrNull(stats.Mean),
      errorNs: toFiniteOrNull(stats.StandardError ?? stats.Error),
      stdDevNs: toFiniteOrNull(stats.StandardDeviation ?? stats.StdDev),
      ciMarginNs: toFiniteOrNull(stats.ConfidenceInterval?.Margin),
      medianNs: toFiniteOrNull(stats.Median),
      minNs: toFiniteOrNull(stats.Min),
      maxNs: toFiniteOrNull(stats.Max),
      p95Ns: toFiniteOrNull(percentiles.P95),
      sampleCount: toFiniteOrNull(stats.N),
      allocatedBytes: toFiniteOrNull(memory.BytesAllocatedPerOperation),
      gen0: toFiniteOrNull(memory.Gen0Collections),
      gen1: toFiniteOrNull(memory.Gen1Collections),
      gen2: toFiniteOrNull(memory.Gen2Collections),
      totalOperations: toFiniteOrNull(memory.TotalOperations),
    };
  });

  return {
    title: typeof reportJson.Title === 'string' ? reportJson.Title : null,
    host,
    benchmarks,
  };
}

/** Parse SchedulingOverheadProbe camelCase JSON output. */
export function parseSchedulingOverhead(probeJson) {
  if (!probeJson || typeof probeJson !== 'object') {
    throw new Error('Expected scheduling overhead JSON object.');
  }
  const uncontended = Array.isArray(probeJson.uncontendedRegistrationReplay)
    ? probeJson.uncontendedRegistrationReplay.map((row) => ({
        repeat: Number(row.repeat),
        registrations: Number(row.registrations),
        nanosecondsPerRegistration: Number(row.nanosecondsPerRegistration),
        bytesPerRegistration: Number(row.bytesPerRegistration),
      }))
    : [];

  const contention = Array.isArray(probeJson.concurrentRegistrationReplay)
    ? probeJson.concurrentRegistrationReplay.map((row) => ({
        scope: String(row.scope),
        repeat: Number(row.repeat),
        actors: Number(row.actors),
        registrationsPerActor: Number(row.registrationsPerActor),
        batchMilliseconds: Number(row.batchMilliseconds),
        p50Microseconds: Number(row.p50Microseconds),
        p99Microseconds: Number(row.p99Microseconds),
      }))
    : [];

  const calendar = Array.isArray(probeJson.localCalendarCatchUp)
    ? probeJson.localCalendarCatchUp.map((row) => ({
        cadence: String(row.cadence),
        backlog: Number(row.backlog),
        repeat: Number(row.repeat),
        wakePasses: Number(row.wakePasses),
        milliseconds: Number(row.milliseconds),
      }))
    : [];

  return {
    runtime: probeJson.runtime ?? null,
    processors: toFiniteOrNull(probeJson.processors),
    uncontendedRegistrationReplay: uncontended,
    concurrentRegistrationReplay: contention,
    localCalendarCatchUp: calendar,
  };
}

function parseCsvRows(csvText) {
  const lines = csvText
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0 && !line.startsWith('#'));

  if (lines.length === 0) {
    return [];
  }
  const headers = lines[0].split(',').map((h) => h.trim());
  const rows = [];
  for (let i = 1; i < lines.length; i += 1) {
    const cells = lines[i].split(',').map((c) => c.trim());
    if (cells.length !== headers.length) {
      throw new Error(`CSV row ${i + 1} column count (${cells.length}) does not match header (${headers.length}).`);
    }
    const obj = {};
    for (let j = 0; j < headers.length; j += 1) {
      obj[headers[j]] = cells[j];
    }
    rows.push(obj);
  }
  return rows;
}

/** Parse soak-classes.csv and soak-runs.csv emitted by Bifrost soak campaigns. */
export function parseSoakCampaign(classesCsvText, runsCsvText) {
  const classRows = parseCsvRows(classesCsvText).map((row) => ({
    binding: String(row.Binding),
    workers: Number(row.Workers),
    seconds: Number(row.Seconds),
    workClass: String(row.Class),
    offered: Number(row.Offered),
    rejected: Number(row.Rejected),
    dispatched: Number(row.Dispatched),
    offeredSharePct: Number(row.OfferedSharePct),
    dispatchSharePct: Number(row.DispatchSharePct),
    waitP50Ms: Number(row.WaitP50Ms),
    waitP95Ms: Number(row.WaitP95Ms),
    waitP99Ms: Number(row.WaitP99Ms),
    waitMaxMs: Number(row.WaitMaxMs),
  }));

  const runRows = parseCsvRows(runsCsvText).map((row) => ({
    binding: String(row.Binding),
    workers: Number(row.Workers),
    seconds: Number(row.Seconds),
    capacity: Number(row.Capacity),
    residual: Number(row.Residual),
    maxOccupancyPct: Number(row.MaxOccupancyPct),
    meanOccupancyPct: Number(row.MeanOccupancyPct),
    inBandPct: Number(row.InBandPct),
    allocBytesPerMinMean: Number(row.AllocBytesPerMinMean),
    gen0: Number(row.Gen0),
    gen1: Number(row.Gen1),
    gen2: Number(row.Gen2),
    maxBatchWaitSeconds: Number(row.MaxBatchWaitSeconds),
    depthAdjustedBoundSeconds: Number(row.DepthAdjustedBoundSeconds),
    starvationBoundHeld: String(row.StarvationBoundHeld).trim().toLowerCase() === 'true',
  }));

  return {
    synthetic: false,
    classes: classRows,
    runs: runRows,
  };
}

function recordSuite(suites, bench) {
  const existing = suites.get(bench.suite);
  if (existing) {
    existing.benchmarkCount += 1;
    if (!existing.methods.includes(bench.method)) existing.methods.push(bench.method);
    return;
  }
  suites.set(bench.suite, {
    name: bench.suite,
    namespace: bench.namespace,
    category: bench.category,
    benchmarkCount: 1,
    methods: [bench.method],
  });
}

/** Build the versioned run-summary.json structure from parsed reports and campaigns. */
export function buildRunSummary({
  bdnReports = [],
  schedulingOverhead = null,
  soakCampaign = null,
  metadata = {},
} = {}) {
  const parsedReports = bdnReports.map((report) =>
    Array.isArray(report?.benchmarks) && !Array.isArray(report?.Benchmarks) ? report : parseBdnReport(report),
  );
  const benchmarks = [];
  const suitesMap = new Map();
  let host = null;

  for (const report of parsedReports) {
    if (!host && report.host) {
      host = report.host;
    }
    for (const bench of report.benchmarks) {
      benchmarks.push(bench);
      recordSuite(suitesMap, bench);
    }
  }

  benchmarks.sort((a, b) => a.id.localeCompare(b.id));
  const suites = [...suitesMap.values()].sort((a, b) => a.name.localeCompare(b.name));

  const commitSha = String(metadata.commitSha ?? 'unknown');
  const shortSha = String(metadata.shortSha ?? (commitSha === 'unknown' ? 'unknown' : commitSha.slice(0, 7)));
  const timestamp = String(metadata.timestamp ?? new Date().toISOString());
  const runId = String(metadata.runId ?? `${shortSha}-${timestamp.replace(/[^0-9A-Za-z]/g, '').slice(0, 14)}`);

  return {
    schemaVersion: 1,
    metadata: {
      runId,
      commitSha,
      shortSha,
      branch: String(metadata.branch ?? 'main'),
      timestamp,
      source: String(metadata.source ?? 'local'),
      host,
    },
    suites,
    benchmarks,
    campaigns: {
      schedulingOverhead,
      soak: soakCampaign,
    },
  };
}

function summarizeGroupMean(values) {
  if (values.length === 0) {
    return null;
  }
  const sorted = [...values].sort((a, b) => a - b);
  const sum = sorted.reduce((acc, v) => acc + v, 0);
  return {
    value: sum / sorted.length,
    lowerValue: sorted[0],
    upperValue: sorted[sorted.length - 1],
  };
}

function benchmarkMetrics(bench, measures) {
  const entry = {};
  if (typeof bench.meanNs === 'number' && Number.isFinite(bench.meanNs)) {
    const err = typeof bench.errorNs === 'number' && Number.isFinite(bench.errorNs) ? bench.errorNs : 0;
    entry.latency = {
      value: bench.meanNs,
      lower_value: Math.max(0, bench.meanNs - err),
      upper_value: bench.meanNs + err,
    };
  }
  if (measures === 'all') {
    if (typeof bench.p95Ns === 'number' && Number.isFinite(bench.p95Ns)) {
      entry['p95-latency'] = { value: bench.p95Ns };
    }
    if (typeof bench.allocatedBytes === 'number' && Number.isFinite(bench.allocatedBytes)) {
      entry['allocated-bytes'] = { value: bench.allocatedBytes };
    }
  }
  return entry;
}

function recordSchedulingMetrics(bmf, sched, measures) {
  if (Array.isArray(sched.uncontendedRegistrationReplay) && sched.uncontendedRegistrationReplay.length > 0) {
    const latStats = summarizeGroupMean(
      sched.uncontendedRegistrationReplay.map((r) => r.nanosecondsPerRegistration),
    );
    const allocStats = summarizeGroupMean(
      sched.uncontendedRegistrationReplay.map((r) => r.bytesPerRegistration),
    );
    const entry = {
      latency: {
        value: latStats.value,
        lower_value: Math.max(0, latStats.lowerValue),
        upper_value: latStats.upperValue,
      },
    };
    if (measures === 'all' && allocStats) {
      entry['allocated-bytes'] = { value: allocStats.value };
    }
    bmf['SchedulingOverhead.UncontendedReplay'] = entry;
  }

  const contentionGroups = new Map();
  for (const row of sched.concurrentRegistrationReplay ?? []) {
    const key = row.scope;
    const group = contentionGroups.get(key) ?? [];
    group.push(row);
    contentionGroups.set(key, group);
  }
  for (const [scope, rows] of contentionGroups.entries()) {
    const p50Stats = summarizeGroupMean(rows.map((r) => r.p50Microseconds * 1_000));
    const p99Stats = summarizeGroupMean(rows.map((r) => r.p99Microseconds * 1_000));
    const entry = {
      latency: {
        value: p50Stats.value,
        lower_value: Math.max(0, p50Stats.lowerValue),
        upper_value: p50Stats.upperValue,
      },
    };
    if (measures === 'all' && p99Stats) {
      entry['p95-latency'] = { value: p99Stats.value };
    }
    bmf[`SchedulingOverhead.Contention.${scope}`] = entry;
  }

  const calendarGroups = new Map();
  for (const row of sched.localCalendarCatchUp ?? []) {
    const key = `${row.cadence}.backlog_${row.backlog}`;
    const group = calendarGroups.get(key) ?? [];
    group.push(row);
    calendarGroups.set(key, group);
  }
  for (const [key, rows] of calendarGroups.entries()) {
    const catchUpStats = summarizeGroupMean(rows.map((r) => r.milliseconds * 1_000_000));
    bmf[`SchedulingOverhead.CalendarCatchUp.${key}`] = {
      latency: {
        value: catchUpStats.value,
        lower_value: Math.max(0, catchUpStats.lowerValue),
        upper_value: catchUpStats.upperValue,
      },
    };
  }
}

/** Build strict Bencher Metric Format (BMF) JSON payload from a normalized run summary. */
export function buildBencherBmf(summary, { measures = 'all' } = {}) {
  if (measures !== 'all' && measures !== 'latency') {
    throw new Error(`Unsupported measures mode "${measures}". Expected "all" or "latency".`);
  }
  const bmf = {};

  for (const bench of summary.benchmarks ?? []) {
    const entry = benchmarkMetrics(bench, measures);
    if (Object.keys(entry).length > 0) {
      bmf[bench.id] = entry;
    }
  }

  const sched = summary.campaigns?.schedulingOverhead;
  if (sched) recordSchedulingMetrics(bmf, sched, measures);

  const soak = summary.campaigns?.soak;
  if (soak && !soak.synthetic) {
    for (const row of soak.classes ?? []) {
      bmf[`Soak.${row.binding}.${row.workers}w.${row.workClass}`] = {
        latency: {
          value: row.waitP50Ms * 1_000_000,
          lower_value: row.waitP50Ms * 1_000_000,
          upper_value: row.waitP95Ms * 1_000_000,
        },
        ...(measures === 'all' ? { 'p95-latency': { value: row.waitP95Ms * 1_000_000 } } : {}),
      };
    }
  }

  return bmf;
}

function formatNs(ns) {
  if (ns === null || ns === undefined || !Number.isFinite(ns)) {
    return '—';
  }
  if (ns >= 1_000_000_000) {
    return `${(ns / 1_000_000_000).toFixed(2)} s`;
  }
  if (ns >= 1_000_000) {
    return `${(ns / 1_000_000).toFixed(2)} ms`;
  }
  if (ns >= 1_000) {
    return `${(ns / 1_000).toFixed(2)} us`;
  }
  return `${ns.toFixed(1)} ns`;
}

function formatPct(pct) {
  if (pct === null || pct === undefined || !Number.isFinite(pct)) {
    return '—';
  }
  const sign = pct > 0 ? '+' : '';
  return `${sign}${pct.toFixed(1)}%`;
}

/** Compare two normalized run summaries and flag regressions/improvements above thresholdPct. */
export function compareRunSummaries(current, baseline, thresholdPct = 20) {
  const baseById = new Map((baseline?.benchmarks ?? []).map((b) => [b.id, b]));
  const rows = [];
  const regressions = [];
  const improvements = [];

  for (const cur of current?.benchmarks ?? []) {
    const prev = baseById.get(cur.id);
    if (!prev || cur.meanNs === null || prev.meanNs === null || prev.meanNs === 0) {
      continue;
    }
    const latencyDeltaPct = ((cur.meanNs - prev.meanNs) / prev.meanNs) * 100;
    const allocDeltaPct =
      cur.allocatedBytes !== null && prev.allocatedBytes !== null && prev.allocatedBytes > 0
        ? ((cur.allocatedBytes - prev.allocatedBytes) / prev.allocatedBytes) * 100
        : null;

    let status = 'unchanged';
    if (latencyDeltaPct >= thresholdPct) {
      status = 'regressed';
    } else if (latencyDeltaPct <= -thresholdPct) {
      status = 'improved';
    }

    const row = {
      id: cur.id,
      suite: cur.suite,
      baselineMeanNs: prev.meanNs,
      currentMeanNs: cur.meanNs,
      latencyDeltaPct,
      baselineAllocatedBytes: prev.allocatedBytes,
      currentAllocatedBytes: cur.allocatedBytes,
      allocDeltaPct,
      status,
    };
    rows.push(row);
    if (status === 'regressed') {
      regressions.push(row);
    } else if (status === 'improved') {
      improvements.push(row);
    }
  }

  rows.sort((a, b) => Math.abs(b.latencyDeltaPct) - Math.abs(a.latencyDeltaPct));

  const lines = [
    `Compared ${rows.length} shared benchmarks (threshold: +/-${thresholdPct}%).`,
    '',
    `- Regressions: ${regressions.length}`,
    `- Improvements: ${improvements.length}`,
    '',
  ];
  if (rows.length > 0) {
    lines.push('| Benchmark | Baseline Mean | Current Mean | Latency Delta | Alloc Delta | Status |');
    lines.push('| --- | ---: | ---: | ---: | ---: | --- |');
    for (const row of rows.slice(0, 50)) {
      lines.push(
        `| \`${row.id}\` | ${formatNs(row.baselineMeanNs)} | ${formatNs(row.currentMeanNs)} | ${formatPct(row.latencyDeltaPct)} | ${formatPct(row.allocDeltaPct)} | ${row.status} |`,
      );
    }
  } else {
    lines.push('_No overlapping benchmarks found between current and baseline summaries._');
  }

  return {
    rows,
    regressions,
    improvements,
    markdown: lines.join('\n'),
  };
}

/** Merge a normalized run summary into an existing runs.json catalog, capped at maxHistory. */
export function mergeRunHistory(existingHistory, newSummary, maxHistory = 100) {
  const existingRuns = Array.isArray(existingHistory?.runs) ? existingHistory.runs : [];
  const filtered = existingRuns.filter(
    (run) =>
      !(
        run?.metadata?.commitSha === newSummary.metadata.commitSha &&
        run?.metadata?.runId === newSummary.metadata.runId
      ),
  );
  const combined = [...filtered, newSummary];
  combined.sort((a, b) =>
    String(a?.metadata?.timestamp ?? '').localeCompare(String(b?.metadata?.timestamp ?? '')),
  );
  const bounded = combined.length > maxHistory ? combined.slice(combined.length - maxHistory) : combined;

  return {
    schemaVersion: 1,
    updatedAt: new Date().toISOString(),
    runs: bounded,
  };
}

function scanBdnDirectory(dir, stack, results) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      stack.push(fullPath);
    } else if (entry.isFile() && entry.name.endsWith('-report-full.json')) {
      results.push(fullPath);
    }
  }
}

function findBdnReportFiles(inputDir) {
  const results = [];
  if (!fs.existsSync(inputDir)) {
    return results;
  }
  const stack = [inputDir];
  while (stack.length > 0) {
    scanBdnDirectory(stack.pop(), stack, results);
  }
  results.sort();
  return results;
}

function readJsonFile(filePath) {
  return JSON.parse(fs.readFileSync(filePath, 'utf8'));
}

function writeJsonFile(filePath, data) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, `${JSON.stringify(data, null, 2)}\n`, 'utf8');
}

function runCli(argv) {
  const { values } = parseArgs({
    args: argv,
    options: {
      input: { type: 'string' },
      summary: { type: 'string' },
      'schedule-overhead': { type: 'string' },
      'soak-dir': { type: 'string' },
      'out-summary': { type: 'string' },
      'out-bmf': { type: 'string' },
      measures: { type: 'string', default: 'all' },
      commit: { type: 'string' },
      branch: { type: 'string' },
      'run-id': { type: 'string' },
      source: { type: 'string' },
      timestamp: { type: 'string' },
      'merge-history': { type: 'string' },
      'max-history': { type: 'string', default: '100' },
      compare: { type: 'string' },
      baseline: { type: 'string' },
      'threshold-pct': { type: 'string', default: '20' },
      'out-markdown': { type: 'string' },
    },
    strict: true,
  });

  if (values.compare || values.baseline) {
    if (!values.compare || !values.baseline) {
      throw new Error('Comparison mode requires both --compare and --baseline.');
    }
    const current = readJsonFile(values.compare);
    const baseline = readJsonFile(values.baseline);
    const thresholdPct = Number(values['threshold-pct']);
    const comparison = compareRunSummaries(current, baseline, thresholdPct);
    if (values['out-markdown']) {
      fs.mkdirSync(path.dirname(values['out-markdown']), { recursive: true });
      fs.writeFileSync(values['out-markdown'], `${comparison.markdown}\n`, 'utf8');
    } else {
      process.stdout.write(`${comparison.markdown}\n`);
    }
    return;
  }

  if (values.summary) {
    const prebuiltSummary = readJsonFile(values.summary);
    if (values['out-bmf']) {
      const bmf = buildBencherBmf(prebuiltSummary, { measures: values.measures });
      writeJsonFile(values['out-bmf'], bmf);
    }
    if (values['merge-history']) {
      const existing = fs.existsSync(values['merge-history'])
        ? readJsonFile(values['merge-history'])
        : { schemaVersion: 1, runs: [] };
      const merged = mergeRunHistory(existing, prebuiltSummary, Number(values['max-history']));
      writeJsonFile(values['merge-history'], merged);
    }
    return;
  }

  if (!values.input && !values['schedule-overhead'] && !values['soak-dir']) {
    throw new Error('Specify --input, --summary, --schedule-overhead, --soak-dir, or --compare/--baseline.');
  }

  const bdnFiles = values.input ? findBdnReportFiles(values.input) : [];
  const bdnReports = bdnFiles.map((filePath) => readJsonFile(filePath));

  const schedulingOverhead =
    values['schedule-overhead'] && fs.existsSync(values['schedule-overhead'])
      ? parseSchedulingOverhead(readJsonFile(values['schedule-overhead']))
      : null;

  let soakCampaign = null;
  if (values['soak-dir']) {
    const classesPath = path.join(values['soak-dir'], 'soak-classes.csv');
    const runsPath = path.join(values['soak-dir'], 'soak-runs.csv');
    if (fs.existsSync(classesPath) && fs.existsSync(runsPath)) {
      soakCampaign = parseSoakCampaign(
        fs.readFileSync(classesPath, 'utf8'),
        fs.readFileSync(runsPath, 'utf8'),
      );
    }
  }

  const summary = buildRunSummary({
    bdnReports,
    schedulingOverhead,
    soakCampaign,
    metadata: {
      commitSha: values.commit ?? process.env.BUILDKITE_COMMIT ?? process.env.GITHUB_SHA ?? 'unknown',
      branch:
        values.branch ??
        process.env.BUILDKITE_BRANCH ??
        process.env.GITHUB_HEAD_REF ??
        process.env.GITHUB_REF_NAME ??
        'main',
      runId: values['run-id'] ?? process.env.BUILDKITE_BUILD_NUMBER ?? process.env.GITHUB_RUN_ID,
      source: values.source ?? (process.env.BUILDKITE ? 'buildkite' : process.env.GITHUB_ACTIONS ? 'github-actions' : 'local'),
      timestamp: values.timestamp,
    },
  });

  if (values['out-summary']) {
    writeJsonFile(values['out-summary'], summary);
  }
  if (values['out-bmf']) {
    const bmf = buildBencherBmf(summary, { measures: values.measures });
    writeJsonFile(values['out-bmf'], bmf);
  }
  if (!values['merge-history']) return;
  const existing = fs.existsSync(values['merge-history'])
    ? readJsonFile(values['merge-history'])
    : { schemaVersion: 1, runs: [] };
  const merged = mergeRunHistory(existing, summary, Number(values['max-history']));
  writeJsonFile(values['merge-history'], merged);
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  runCli(process.argv.slice(2));
}
