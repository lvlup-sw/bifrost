// One process of the Inngest worker of a suite cell. The worker is separate from the driver, so that its CPU and its death are separate too.
import { Inngest } from "inngest";
import { serve } from "inngest/node";
import { once } from "node:events";
import { createServer } from "node:http";
import pg from "pg";
import { readProfile, strict } from "./contract.mjs";
import { ARMS } from "./workloads.mjs";

const { profile, sha256 } = readProfile();
const { contract, session } = profile;
const [config] = await once(process, "message");
/** The clock of the driver: all processes of one host share the monotonic clock, and the driver states its distance to the epoch. */
const now = () => config.clock + Number(process.hrtime.bigint()) / 1e6;
const params = strict(config.params, "params");
const workload = ARMS.get(config.arm);

/** Each entry of a step body, and each entry of the code that a workload counts as one handler. */
let handlers = [];
const gates = new Map();
let gated = config.gated;
const reports = { returned: [], waiting: [] };

const silent = { info() {}, warn() {}, error() {}, debug() {} };
// Checkpointing stays at the SDK default: the worker blocks on a checkpoint after each step and goes on in the same request.
const client = new Inngest({
  id: config.arm, baseUrl: config.server.base_url, eventKey: config.server.event_key, signingKey: config.server.signing_key,
  isDev: false, logger: silent, internalLogger: silent,
});

// The driver kills this process in some cells, so there the entries go to a table. The connection is a part of the harness.
const log = config.log ? new pg.Client(config.log) : null;
await log?.connect();
let logged = Promise.resolve();

function enter({ scope, index, tenant }, step) {
  const handler = { scope, index, tenant, step, begin: now(), end: Infinity };
  handlers.push(handler);
  return handler;
}

/** Writes an entry to the table of a cell that kills its worker. `elapsed` is the time that the handler ran before it. */
async function store({ scope, index, step }, elapsed) {
  if (!log || scope !== "run") return;
  logged = logged.then(() => log.query("INSERT INTO bench_entries(run, step, worker, elapsed_ms) VALUES ($1, $2, $3, $4)", [index, step, config.worker, elapsed]));
  await logged;
}

function waitForGate(name, runId, tenant) {
  return new Promise(open => {
    const gate = gates.size;
    gates.set(gate, open);
    process.send({ type: "gate", gate, name, runId, tenant });
  });
}

/**
 * What a workflow gets for one request. `last` is the last step of a run: the load starts the next run when its body returns,
 * before the server has its result. `code` is code outside the steps that counts as one handler. A doomed run stays at its end
 * until the driver kills the worker.
 */
function context({ event: { data }, step, runId }) {
  const doomed = data.victim === config.worker;
  const body = (name, work) => step.run(name, async () => {
    const handler = enter(data, name);
    try {
      await store(handler, 0);
      if (gated) await waitForGate(name, runId, data.tenant);
      const start = now();
      const result = await work();
      handler.took = now() - start;
      if (workload.wakes && name !== workload.wakes) report("waiting", data);
      return result;
    } finally {
      handler.end = now();
    }
  });
  const last = async (name, work) => body(name, async () => {
    const result = await work();
    report("returned", data);
    return result;
  });
  const code = async work => {
    const handler = enter(data, "#code");
    const result = await work();
    handler.took = now() - handler.begin;
    await store(handler, handler.took);
    if (doomed) await new Promise(() => {});
    handler.end = now();
    report("returned", data);
    return result;
  };
  return { data, index: data.index, step, body, last, code, params, contract, session, child, doomed };
}

/** Reports that a run returned, or that its next operation is a durable wait. One message carries all reports of an event-loop turn. */
function report(type, data) {
  if (reports[type].length === 0) setImmediate(() => process.send({ type, runs: reports[type].splice(0) }));
  reports[type].push([data.scope, data.index]);
}

const options = {
  retries: contract.retry.max_attempts - 1,
  // The environment scope gives a parent and its child one shared cap.
  concurrency: [{ scope: "env", key: '"bench"', limit: contract.max_executing_handlers }, ...(workload.concurrency?.(params) ?? [])],
};
const guarded = work => async args => {
  try {
    return await work(context(args));
  } catch (error) {
    process.send({ type: "failed", error: `${args.event.data.scope}/${args.event.data.index}: ${error.message}` });
    throw error;
  }
};
const child = workload.child && client.createFunction({ id: "child", triggers: [{ event: "bench/child" }], ...options }, guarded(workload.child));
const parent = client.createFunction({ id: "run", triggers: [{ event: "bench/run" }], ...options }, guarded(workload.run));

const server = createServer(serve({ client, functions: child ? [parent, child] : [parent] }));
process.on("message", ({ type, gate }, socket) => {
  if (type === "connection" && socket) {
    server.emit("connection", socket);
    socket.resume();
  }
  if (type === "open") gates.get(gate)();
  if (type === "ungate") {
    gated = false;
    for (const open of gates.values()) open();
  }
  if (type === "reset") handlers = [];
  if (type === "dump") process.send({ type, handlers });
});
process.on("disconnect", () => process.exit());
process.send({ type: "ready", sha256 });
