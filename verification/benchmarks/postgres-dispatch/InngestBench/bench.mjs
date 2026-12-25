import { createHash } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { Inngest, NonRetriableError } from "inngest";
import { serve } from "inngest/node";
import pg from "pg";

const [mode, depths] = process.argv.slice(2);
const paced = mode === "inngest-latency";
const workflow = mode === "inngest-workflow";
const barrierProbe = mode === "barrier-probe";
const suiteABarrierProbe = mode === "suite-a-barrier-probe";
const suiteBBarrierProbe = mode === "suite-b-barrier-probe";
const suiteCBarrierProbe = mode === "suite-c-barrier-probe";
const suiteAModes = new Set([
  "inngest-wf-fork4",
  "inngest-wf-branch-loop",
  "inngest-wf-saga-0",
  "inngest-wf-saga-retry",
  "inngest-wf-saga-compensate",
]);
const suiteBModes = new Set([
  "inngest-wf-sleep-timers",
  "inngest-wf-signal-late",
]);
const suiteCModes = new Set([
  "inngest-wf-payload-io-matrix",
]);
const isSuiteA = suiteAModes.has(mode);
const isSuiteB = suiteBModes.has(mode);
const isSuiteC = suiteCModes.has(mode);
const allowedModes = new Set([
  "inngest-live",
  "inngest-workflow",
  "inngest-latency",
  "barrier-probe",
  "suite-a-barrier-probe",
  "suite-b-barrier-probe",
  "suite-c-barrier-probe",
  ...suiteAModes,
  ...suiteBModes,
  ...suiteCModes,
]);
const baseUrl = process.env.INNGEST_BASE_URL;
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(baseUrl) || !allowedModes.has(mode)) {
  throw new Error("Run with compare.py against a local Inngest server");
}
// Use the same server round trip between steps for the probes, child functions and measured runs.
const client = new Inngest({ id: "dispatch-bench", baseUrl, isDev: false, checkpointing: false });
const db = new pg.Client({ connectionString: process.env.BENCH_DATABASE_URL });
const runs = new Map();
const sagaAttempts = new Map();
let invalid;
let entries;
let cell = 0;
let size = 0;
let httpRequestSeq = 0;
let step1RequestSeq = -1;
let step2RequestSeq = -1;
let a1ArmMaxSeq = -1;
let a1FinalizeSeq = -1;
let a2ChildStep1Seq = -1;
let a2ChildStep2Seq = -1;
let a3ReserveSeq = -1;
let a3ReleaseSeq = -1;
let b1AfterSleepSeq = -1;
let b2AfterWaitSeq = -1;
let b2Payload = null;
let c2Step1Seq = -1;
let c2Step3Seq = -1;
let c2ProbeChecksum = 0;
let activeC2PayloadBytes = 64;
const readyToSignal = new Set();

function buildC2Payload(index, targetBytes) {
  const prefix = `run:${String(index).padStart(8, "0")}:`;
  if (targetBytes <= prefix.length) return prefix.slice(0, targetBytes);
  const fill = String.fromCharCode(97 + (index % 26));
  return prefix + fill.repeat(targetBytes - prefix.length);
}

function computeC2Checksum(payload, index, stepIndex) {
  const hash = createHash("sha256").update(payload, "utf8").digest();
  const val = hash.readUInt32LE(0) & 0x0fffffff;
  return (val % 1_000_000) + (index * 7) + stepIndex;
}

function parseIntListEnv(name, fallback) {
  const raw = (process.env[name] ?? "").trim();
  if (!raw) return fallback;
  const parsed = raw.split(",").map(x => Number(x.trim())).filter(n => Number.isInteger(n) && n >= 0);
  return parsed.length > 0 ? parsed : fallback;
}

function expectedFork4Checksum(index) {
  let sum = 0;
  const seed = index + 1;
  for (let a = 0; a < 4; a++) {
    sum += (seed * 4) + a + 1;
  }
  return (sum * 10) + 4;
}

function expectedBranchLoopChecksum(index) {
  return (index % 10) < 7
    ? 1000 + (index * 10) + 2
    : 2000 + (index * 10) + 5;
}

function expectedResultFor(index) {
  if (workflow) return 3;
  if (mode === "inngest-wf-fork4") return expectedFork4Checksum(index);
  if (mode === "inngest-wf-branch-loop") return expectedBranchLoopChecksum(index);
  if (mode === "inngest-wf-saga-0" || mode === "inngest-wf-saga-retry") return 3000 + index;
  if (mode === "inngest-wf-saga-compensate") {
    return (index % 10) === 0 ? -(1000 + index) : 3000 + index;
  }
  if (mode === "inngest-wf-sleep-timers") return (index + 1) * 2;
  if (mode === "inngest-wf-signal-late") return (index + 10) + (100 + index) + 1;
  if (mode === "inngest-wf-payload-io-matrix") {
    return computeC2Checksum(buildC2Payload(index, activeC2PayloadBytes), index, 3);
  }
  return 0;
}

const escalationChildFn = client.createFunction(
  { id: "escalation-child", retries: 0, triggers: [{ event: "bench/escalation-child" }] },
  async ({ event, step }) => {
    let val = event.data.value;
    val = await step.run("child-audit", () => {
      a2ChildStep1Seq = httpRequestSeq;
      return val + 1;
    });
    val = await step.run("child-approve", () => {
      a2ChildStep2Seq = httpRequestSeq;
      return val + 1;
    });
    return val;
  },
);

const fn = client.createFunction(
  { id: mode, retries: mode === "inngest-wf-saga-retry" ? 2 : 0, triggers: [{ event: "bench/job" }] },
  async ({ event, runId, step }) => {
    const { index, batch } = event.data;
    if (entries) entries[index] = performance.now();
    let result = 0;

    if (barrierProbe) {
      result = await step.run("step-1", () => {
        step1RequestSeq = httpRequestSeq;
        return 1;
      });
      result = await step.run("step-2", () => {
        step2RequestSeq = httpRequestSeq;
        return result + 1;
      });
      runs.set(index, runId);
      return result;
    }

    if (suiteABarrierProbe) {
      const arms = await Promise.all([0, 1, 2, 3].map(a =>
        step.run(`probe-arm-${a}`, () => {
          a1ArmMaxSeq = Math.max(a1ArmMaxSeq, httpRequestSeq);
          return 4 + a + 1;
        }),
      ));
      const armSum = arms.reduce((acc, v) => acc + v, 0);
      await step.run("probe-finalize", () => {
        a1FinalizeSeq = httpRequestSeq;
        return (armSum * 10) + 4;
      });
      await step.invoke("probe-child", {
        function: escalationChildFn,
        data: { value: 2073 },
      });
      await step.run("probe-reserve", () => {
        a3ReserveSeq = httpRequestSeq;
        return 1000;
      });
      try {
        await step.run("probe-charge", () => {
          throw new NonRetriableError("probe-terminal-charge");
        });
      } catch {
        await step.run("probe-release-reserve", () => {
          a3ReleaseSeq = httpRequestSeq;
          return -1000;
        });
      }
      runs.set(index, runId);
      return 1;
    }

    if (suiteBBarrierProbe) {
      await step.sleep("probe-b1-sleep", "100ms");
      await step.run("probe-b1-after", () => {
        b1AfterSleepSeq = httpRequestSeq;
        return 1;
      });
      const sig = await step.waitForEvent("probe-b2-wait", {
        event: "bench/signal",
        match: "data.key",
        timeout: "30s",
      });
      b2Payload = await step.run("probe-b2-after", () => {
        b2AfterWaitSeq = httpRequestSeq;
        return sig?.data?.payload ?? 0;
      });
      runs.set(index, runId);
      return 1;
    }

    if (suiteCBarrierProbe) {
      const p32k = buildC2Payload(0, 32768);
      let checksum = 0;
      for (let s = 1; s <= 3; s++) {
        checksum = await step.run(`probe-c2-step-${s}`, async () => {
          if (s === 1) c2Step1Seq = httpRequestSeq;
          if (s === 3) c2Step3Seq = httpRequestSeq;
          await sleep(5);
          return computeC2Checksum(p32k, 0, s);
        });
      }
      c2ProbeChecksum = checksum;
      runs.set(index, runId);
      return checksum;
    }

    if (mode === "inngest-wf-payload-io-matrix") {
      const { payload, delayMs } = event.data;
      for (let s = 1; s <= 3; s++) {
        result = await step.run(`c2-step-${s}`, async () => {
          if (delayMs > 0) await sleep(delayMs);
          return computeC2Checksum(payload, index, s);
        });
      }
    } else if (mode === "inngest-wf-sleep-timers") {
      const delayMs = 50 + ((index % 10) * 20);
      await step.sleep("b1-sleep", `${delayMs}ms`);
      result = await step.run("after-wake", () => (index + 1) * 2);
    } else if (mode === "inngest-wf-signal-late") {
      const reqVal = await step.run("request", () => index + 10);
      readyToSignal.add(index);
      const sig = await step.waitForEvent("wait-signal", {
        event: "bench/signal",
        match: "data.key",
        timeout: "2m",
      });
      result = await step.run("apply", () => reqVal + (sig?.data?.payload ?? 0) + 1);
    } else if (workflow) {
      for (let i = 1; i <= 3; i++) {
        result = await step.run("increment-" + i, () => result + 1);
      }
    } else if (mode === "inngest-wf-fork4") {
      const seed = index + 1;
      const arms = await Promise.all([0, 1, 2, 3].map(a =>
        step.run(`arm-${a}`, () => (seed * 4) + a + 1),
      ));
      const armSum = arms.reduce((acc, v) => acc + v, 0);
      result = await step.run("finalize", () => (armSum * 10) + 4);
    } else if (mode === "inngest-wf-branch-loop") {
      if ((index % 10) < 7) {
        result = 1000 + (index * 10);
        for (let i = 0; i < 2; i++) {
          result = await step.run(`std-step-${i}`, () => result + 1);
        }
      } else {
        result = 2000 + (index * 10);
        for (let i = 0; i < 3; i++) {
          result = await step.run(`esc-step-${i}`, () => result + 1);
        }
        result = await step.invoke("escalate-child", {
          function: escalationChildFn,
          data: { value: result },
        });
      }
    } else if (mode === "inngest-wf-saga-0" || mode === "inngest-wf-saga-retry" || mode === "inngest-wf-saga-compensate") {
      await step.run("reserve", () => 1000 + index);
      let compensated = false;
      try {
        await step.run("charge", () => {
          const attempt = (sagaAttempts.get(runId) ?? 0) + 1;
          sagaAttempts.set(runId, attempt);
          if (mode === "inngest-wf-saga-retry" && (index % 10) === 0 && attempt === 1) {
            throw new Error("transient-charge-failure");
          }
          if (mode === "inngest-wf-saga-compensate" && (index % 10) === 0) {
            throw new NonRetriableError("terminal-charge-declined");
          }
          return 2000 + index;
        });
      } catch {
        result = await step.run("release-reserve", () => -(1000 + index));
        compensated = true;
      }
      if (!compensated) {
        result = await step.run("fulfill", () => 3000 + index);
      }
    }

    const expected = expectedResultFor(index);
    if (batch !== cell || !Number.isInteger(index) || index < 0 || index >= size ||
        runs.has(index) || result !== expected) {
      invalid = new Error(`Invalid or duplicate completion for ${batch}/${index}: got ${result}, expected ${expected}`);
      throw invalid;
    }
    runs.set(index, runId);
    return result;
  },
);

// The SDK returns ULIDs as Crockford base32. The pinned server stores their 16 bytes in PostgreSQL.
function runBytes(id) {
  const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
  if (!/^[0-7][0-9A-HJKMNP-TV-Z]{25}$/.test(id)) throw new Error("Invalid run ULID");
  let value = 0n;
  for (const char of id) value = value * 32n + BigInt(alphabet.indexOf(char));
  return Buffer.from(value.toString(16).padStart(32, "0"), "hex");
}

// The pinned server records terminal history in UTC in function_finishes.created_at.
async function measure(jobs, timeoutMs, rate = 0, ramp = 0, payloadBytes = 64, delayMs = 0) {
  cell++;
  size = jobs;
  activeC2PayloadBytes = payloadBytes;
  runs.clear();
  sagaAttempts.clear();
  readyToSignal.clear();
  const events = Array.from({ length: jobs }, (_, index) => ({
    name: "bench/job",
    data: mode === "inngest-wf-payload-io-matrix"
      ? { index, batch: cell, key: `${cell}-${index}`, payload: buildC2Payload(index, payloadBytes), delayMs }
      : { index, batch: cell, key: `${cell}-${index}` },
  }));
  await db.query("CHECKPOINT");
  entries = rate ? new Float64Array(jobs) : null;
  const start = performance.now();
  const ids = [];
  for (let i = 0; i < jobs;) {
    const due = rate ? Math.min(jobs, Math.floor((performance.now() - start) * rate / 1000) + 1) : jobs;
    while (i < due) {
      const next = Math.min(due, i + 100);
      ids.push(...(await client.send(events.slice(i, next))).ids);
      i = next;
    }
    if (rate) await sleep(5);
  }
  if (ids.length !== jobs || new Set(ids).size !== jobs) throw new Error("Event ID mismatch");
  const signaledAt = new Map();
  let completed = 0;
  let runIds;
  while (true) {
    if (invalid) throw invalid;
    if (mode === "inngest-wf-signal-late" && runs.size < jobs) {
      const now = performance.now();
      const toSend = [];
      for (const idx of readyToSignal) {
        if (runs.has(idx)) continue;
        const prev = signaledAt.get(idx);
        if (prev === undefined || (now - prev) > 1500) {
          toSend.push(idx);
        }
      }
      if (toSend.length > 0) {
        await sleep(80);
        const batchEvents = toSend.map(index => ({
          name: "bench/signal",
          data: { key: `${cell}-${index}`, payload: 100 + index },
        }));
        const sentNow = performance.now();
        for (let i = 0; i < batchEvents.length; i += 100) {
          await client.send(batchEvents.slice(i, i + 100));
        }
        for (const idx of toSend) signaledAt.set(idx, sentNow);
      }
    }
    if (runs.size === jobs) {
      if (!runIds) {
        if (new Set(runs.values()).size !== jobs) throw new Error("Duplicate run ID");
        runIds = Array.from({ length: jobs }, (_, i) => runBytes(runs.get(i)));
      }
      if (isSuiteA || isSuiteB || isSuiteC) {
        const { rows } = await db.query(
          "SELECT status, count(*)::int AS n FROM function_finishes WHERE run_id = ANY($1) GROUP BY status",
          [runIds],
        );
        if (rows.some(r => r.status !== "Completed")) throw new Error(JSON.stringify(rows));
        completed = rows[0]?.n ?? 0;
      } else {
        const { rows } = await db.query(
          "SELECT status, output::text AS result, count(*)::int AS n FROM function_finishes WHERE run_id = ANY($1) GROUP BY status, output::text",
          [runIds],
        );
        if (rows.some(r => r.status !== "Completed" || r.result !== (workflow ? "3" : "0"))) throw new Error(JSON.stringify(rows));
        completed = rows[0]?.n ?? 0;
      }
      if (completed === jobs) break;
    }
    if (performance.now() - start > timeoutMs) {
      throw new Error(`Timeout: ${runs.size}/${jobs} handlers, ${completed} durable successes`);
    }
    await sleep(5);
  }
  const seconds = (performance.now() - start) / 1000;
  if (invalid) throw invalid;
  console.error(`${mode} cell ${cell}: ${jobs} in ${seconds.toFixed(3)}s`);
  if (rate) {
    const { rows } = await db.query(
      "SELECT run_id, (extract(epoch from created_at) * 1000)::float8 AS ms FROM function_finishes WHERE run_id = ANY($1)",
      [runIds],
    );
    const terminal = new Map(rows.map(row => [row.run_id.toString("hex"), row.ms]));
    if (terminal.size !== jobs || rows.length !== jobs) throw new Error("Missing or duplicate finish timestamp");
    const startMs = performance.timeOrigin + start;
    const lines = ["job,handler_ms,complete_ms"];
    for (let i = ramp; i < jobs; i++) {
      const handler = entries[i] - start - i * 1000 / rate;
      const finish = terminal.get(runIds[i].toString("hex")) - startMs - i * 1000 / rate;
      if (!Number.isFinite(finish) || entries[i] === 0 || finish < handler - 2 || handler < 0) {
        throw new Error(`Invalid completion timestamps for job ${i}: ${handler}, ${finish}`);
      }
      lines.push(`${i},${handler.toFixed(3)},${finish.toFixed(3)}`);
    }
    const directory = process.env.BENCH_LATENCY_DIR;
    await mkdir(directory, { recursive: true });
    const file = join(directory, `Inngest__inngest-latency__${rate}__r${process.env.BENCH_ROUND}.csv`);
    await writeFile(file + ".start-ns", BigInt(Math.round(startMs * 1e6)).toString());
    await writeFile(file, lines.join("\n") + "\n");
  }
  return mode === "inngest-wf-payload-io-matrix"
    ? { jobs, seconds, completed, payload_bytes: payloadBytes, handler_delay_ms: delayMs }
    : { jobs, seconds, completed };
}

const inngestHandler = serve({ client, functions: [fn, escalationChildFn] });
const server = createServer((req, res) => {
  httpRequestSeq++;
  return inngestHandler(req, res);
});
try {
  await db.connect();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const endpoint = `http://127.0.0.1:${server.address().port}/api/inngest`;
  const sync = await fetch(endpoint, { method: "PUT" });
  if (!sync.ok) throw new Error(`Registration failed: ${await sync.text()}`);
  if (barrierProbe) {
    step1RequestSeq = -1;
    step2RequestSeq = -1;
    runs.clear();
    cell = 1;
    size = 1;
    await client.send([{ name: "bench/job", data: { index: 0, batch: 1 } }]);
    const deadline = performance.now() + 60_000;
    while (runs.size < 1) {
      if (invalid) throw invalid;
      if (performance.now() > deadline) throw new Error("Inngest barrier-probe timed out");
      await sleep(10);
    }
    const verified = step1RequestSeq > 0 && step2RequestSeq > step1RequestSeq;
    console.log(JSON.stringify({
      arm: "inngest-workflow",
      step_barrier_verified: verified,
      log_mode: "silent",
      detail: `step1_http_req=${step1RequestSeq}, step2_http_req=${step2RequestSeq}`,
    }));
    if (!verified) {
      process.exitCode = 1;
    }
  } else if (suiteABarrierProbe) {
    runs.clear();
    cell = 1;
    size = 1;
    await client.send([{ name: "bench/job", data: { index: 0, batch: 1 } }]);
    const deadline = performance.now() + 60_000;
    while (runs.size < 1) {
      if (invalid) throw invalid;
      if (performance.now() > deadline) throw new Error("Inngest suite-a-barrier-probe timed out");
      await sleep(10);
    }
    const a1Ok = a1ArmMaxSeq > 0 && a1FinalizeSeq > a1ArmMaxSeq;
    const a2Ok = a2ChildStep1Seq > 0 && a2ChildStep2Seq > a2ChildStep1Seq;
    const a3Ok = a3ReserveSeq > 0 && a3ReleaseSeq > a3ReserveSeq;
    const passed = a1Ok && a2Ok && a3Ok;
    console.log(JSON.stringify({
      suite: "suite-a",
      passed,
      arms: {
        "inngest-wf-fork4": { step_barrier_verified: a1Ok, detail: `arm_max=${a1ArmMaxSeq}, finalize=${a1FinalizeSeq}` },
        "inngest-wf-branch-loop": { step_barrier_verified: a2Ok, detail: `child1=${a2ChildStep1Seq}, child2=${a2ChildStep2Seq}` },
        "inngest-wf-saga-0": { step_barrier_verified: a3Ok, detail: `reserve=${a3ReserveSeq}, release=${a3ReleaseSeq}` },
        "inngest-wf-saga-retry": { step_barrier_verified: a3Ok, detail: `reserve=${a3ReserveSeq}, release=${a3ReleaseSeq}` },
        "inngest-wf-saga-compensate": { step_barrier_verified: a3Ok, detail: `reserve=${a3ReserveSeq}, release=${a3ReleaseSeq}` },
      },
    }));
    if (!passed) process.exitCode = 1;
  } else if (suiteBBarrierProbe) {
    runs.clear();
    cell = 1;
    size = 1;
    await client.send([{ name: "bench/job", data: { index: 0, batch: 1, key: "probe-0" } }]);
    const deadline = performance.now() + 60_000;
    let nextSignalAt = 0;
    while (runs.size < 1) {
      if (invalid) throw invalid;
      if (performance.now() > deadline) throw new Error("Inngest suite-b-barrier-probe timed out");
      if (b1AfterSleepSeq > 0 && b2AfterWaitSeq < 0 && performance.now() >= nextSignalAt) {
        await sleep(80);
        await client.send([{ name: "bench/signal", data: { key: "probe-0", payload: 77 } }]);
        nextSignalAt = performance.now() + 1500;
      }
      await sleep(10);
    }
    const b1Ok = b1AfterSleepSeq > 0;
    const b2Ok = b2AfterWaitSeq > b1AfterSleepSeq && b2Payload === 77;
    const passed = b1Ok && b2Ok;
    console.log(JSON.stringify({
      suite: "suite-b",
      passed,
      arms: {
        "inngest-wf-sleep-timers": { step_barrier_verified: b1Ok, detail: `after_sleep_seq=${b1AfterSleepSeq}` },
        "inngest-wf-signal-late": { step_barrier_verified: b2Ok, detail: `after_wait_seq=${b2AfterWaitSeq}, payload=${b2Payload}` },
      },
    }));
    if (!passed) process.exitCode = 1;
  } else if (suiteCBarrierProbe) {
    runs.clear();
    cell = 1;
    size = 1;
    c2Step1Seq = -1;
    c2Step3Seq = -1;
    c2ProbeChecksum = 0;
    await client.send([{ name: "bench/job", data: { index: 0, batch: 1, key: "probe-c2-0" } }]);
    const deadline = performance.now() + 60_000;
    while (runs.size < 1) {
      if (invalid) throw invalid;
      if (performance.now() > deadline) throw new Error("Inngest suite-c-barrier-probe timed out");
      await sleep(10);
    }
    const runIdBytes = runBytes(runs.get(0));
    let finished = false;
    let completedSteps = 0;
    while (performance.now() < deadline) {
      const { rows } = await db.query(
        "SELECT status FROM function_finishes WHERE run_id = $1",
        [runIdBytes],
      );
      if (rows.length > 0 && rows[0].status === "Completed") {
        finished = true;
        const spanRes = await db.query(
          "SELECT count(*)::int AS steps FROM spans WHERE name = 'executor.step' AND status = 'Completed'",
        );
        completedSteps = spanRes.rows[0]?.steps ?? 0;
        if (completedSteps >= 3) break;
      }
      await sleep(15);
    }
    const expChecksum = computeC2Checksum(buildC2Payload(0, 32768), 0, 3);
    const c2Ok = finished && completedSteps >= 3 && c2ProbeChecksum === expChecksum;
    console.log(JSON.stringify({
      suite: "suite-c",
      passed: c2Ok,
      arms: {
        "inngest-wf-payload-io-matrix": {
          step_barrier_verified: c2Ok,
          detail: `completed_executor_steps=${completedSteps}>=3, checksum_match=${c2ProbeChecksum === expChecksum}`,
        },
      },
    }));
    if (!c2Ok) process.exitCode = 1;
  } else {
    await measure((isSuiteA || isSuiteB || isSuiteC) ? 16 : (workflow ? 64 : 200), 120_000, 0, 0, 64, 0);
    const rows = [];
    if (paced) {
      const seconds = Number(process.env.BENCH_LATENCY_SECONDS);
      for (const value of process.env.BENCH_LATENCY_RATES.split(",")) {
        const rate = Number(value);
        const count = Math.round(rate * (3 + seconds));
        rows.push(await measure(count, Math.max(120_000, count * 200), rate, 3 * rate));
      }
    } else if (mode === "inngest-wf-payload-io-matrix") {
      const payloads = parseIntListEnv("BENCH_C2_PAYLOADS", [64, 4096, 32768]);
      const delays = parseIntListEnv("BENCH_C2_DELAYS", [0, 10, 50]);
      for (const depth of depths.split(",")) {
        const n = Number(depth);
        for (const payloadBytes of payloads) {
          for (const delayMs of delays) {
            rows.push(await measure(n, Math.max(1_800_000, n * 1000), 0, 0, payloadBytes, delayMs));
          }
        }
      }
    } else {
      for (const depth of depths.split(",")) {
        rows.push(await measure(Number(depth), Math.max(1_800_000, Number(depth) * ((workflow || isSuiteA || isSuiteB) ? 500 : 200))));
      }
    }
    console.log(JSON.stringify(rows));
  }
} finally {
  server.close();
  await db.end();
}
