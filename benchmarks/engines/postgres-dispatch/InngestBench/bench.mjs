import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { Inngest } from "inngest";
import { serve } from "inngest/node";
import pg from "pg";

if (process.argv[2]?.startsWith("suite-")) {
  const { main } = await import("./suite.mjs");
  await main(process.argv[2], process.argv.slice(3));
  process.exit();
}
const [mode, depths] = process.argv.slice(2);
const paced = mode === "inngest-latency";
const workflow = mode === "inngest-workflow";
const barrierProbe = mode === "barrier-probe";
const allowedModes = new Set(["inngest-live", "inngest-workflow", "inngest-latency", "barrier-probe"]);
const baseUrl = process.env.INNGEST_BASE_URL;
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(baseUrl) || !allowedModes.has(mode)) {
  throw new Error("Run with compare.py against a local Inngest server");
}
// Use the same server round trip between steps for the probe and the measured runs.
const client = new Inngest({ id: "dispatch-bench", baseUrl, isDev: false, checkpointing: false });
const db = new pg.Client({ connectionString: process.env.BENCH_DATABASE_URL });
const runs = new Map();
let invalid;
let entries;
let cell = 0;
let size = 0;
let httpRequestSeq = 0;
let step1RequestSeq = -1;
let step2RequestSeq = -1;

const fn = client.createFunction(
  { id: mode, retries: 0, triggers: [{ event: "bench/job" }] },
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

    if (workflow) {
      const increment = () => result + 1;
      for (let i = 1; i <= 3; i++) {
        result = await step.run("increment-" + i, increment);
      }
    }

    const expected = workflow ? 3 : 0;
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

function completedRunIds(jobs) {
  if (new Set(runs.values()).size !== jobs) throw new Error("Duplicate run ID");
  return Array.from({ length: jobs }, (_, i) => runBytes(runs.get(i)));
}

async function durableSuccesses(runIds) {
  const { rows } = await db.query(
    "SELECT status, output::text AS result, count(*)::int AS n FROM function_finishes WHERE run_id = ANY($1) GROUP BY status, output::text",
    [runIds],
  );
  if (rows.some(r => r.status !== "Completed" || r.result !== (workflow ? "3" : "0"))) throw new Error(JSON.stringify(rows));
  return rows[0]?.n ?? 0;
}

// The pinned server records terminal history in UTC in function_finishes.created_at.
async function measure(jobs, timeoutMs, rate = 0, ramp = 0) {
  cell++;
  size = jobs;
  runs.clear();
  const events = Array.from({ length: jobs }, (_, index) => ({
    name: "bench/job",
    data: { index, batch: cell, key: `${cell}-${index}` },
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
  let completed = 0;
  let runIds;
  while (true) {
    if (invalid) throw invalid;
    if (runs.size === jobs) {
      runIds ??= completedRunIds(jobs);
      completed = await durableSuccesses(runIds);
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
  return { jobs, seconds, completed };
}

async function probeBarrier() {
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
}

async function runMeasurements() {
  await measure(workflow ? 64 : 200, 120_000);
  const rows = [];
  if (paced) {
    const seconds = Number(process.env.BENCH_LATENCY_SECONDS);
    for (const value of process.env.BENCH_LATENCY_RATES.split(",")) {
      const rate = Number(value);
      const count = Math.round(rate * (3 + seconds));
      rows.push(await measure(count, Math.max(120_000, count * 200), rate, 3 * rate));
    }
  } else {
    for (const depth of depths.split(",")) {
      rows.push(await measure(Number(depth), Math.max(1_800_000, Number(depth) * (workflow ? 500 : 200))));
    }
  }
  console.log(JSON.stringify(rows));
}

const inngestHandler = serve({ client, functions: [fn] });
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
  if (barrierProbe) await probeBarrier();
  else await runMeasurements();
} finally {
  server.close();
  await db.end();
}
