// The Inngest driver of Suites A to D. CONTRACT.md holds the rules, store.json the running Inngest stack.
import { Inngest } from "inngest";
import { execFile, fork } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { availableParallelism } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual, promisify } from "node:util";
import pg from "pg";
import { checkPayloadVectors, checksum, csvLine, isSaturated, MAX_EARLY_MS, mostAtOnce, percentiles, readProfile, ROW_COLUMNS, smallestBacklog, strict } from "./contract.mjs";
import { ARMS } from "./workloads.mjs";

const command = promisify(execFile);
const now = () => performance.timeOrigin + performance.now();
const { profile, sha256 } = readProfile();
const { contract, session } = profile;

/** The connections of the harness have no statement statistics, and one query of them is one commit. */
const harness = connectionString => ({ connectionString, application_name: "bench-driver", options: "-c pg_stat_statements.track=none -c max_parallel_workers_per_gather=0" });
/** The scan matters: PostgreSQL skips the report of a backend that has only commits to report. */
const FLUSH = "SELECT pg_stat_force_next_flush() FROM pg_class LIMIT 1";

/**
 * The HTTP client of the driver. A closed load has more clients than connections, and `fetch` opens a connection for each open
 * request. So this gate gives the clients `producers` connections. A request holds one until its answer is read.
 */
const connections = { free: contract.producers, waiting: [] };
async function clientFetch(url, options) {
  if (connections.free > 0) connections.free--;
  else await new Promise(resolve => connections.waiting.push(resolve));
  try {
    const response = await fetch(url, options);
    return new Response(await response.arrayBuffer(), { status: response.status, headers: response.headers });
  } finally {
    const next = connections.waiting.shift();
    if (next) next();
    else connections.free++;
  }
}

/** The open connections of a server without `--postgres-max-open-conns`. */
const DEFAULT_POOL = 100;

/** The Inngest server, its PostgreSQL database and its Redis, all started by compare.py for one cell. */
class Stack {
  static async open(store) {
    const stack = new Stack();
    stack.engine = store.container_engine;
    stack.server = store.inngest;
    stack.containers = Object.fromEntries(["server", "postgres", "redis"].map(name => [name, store.inngest.containers[name]]));
    stack.args = JSON.parse((await stack.container("inspect", "--format", "{{json .Config.Cmd}}", stack.containers.server)).stdout);
    stack.queries = 0;
    stack.db = new pg.Client(harness(store.inngest.postgres_url));
    await stack.db.connect();
    await stack.sql("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
    const [{ version }] = await stack.sql("SELECT current_setting('server_version_num')::int AS version");
    stack.walSyncs = version >= 180000 ? "coalesce(sum(fsyncs), 0) FROM pg_stat_io WHERE object = 'wal' AND context = 'normal'" : "wal_sync FROM pg_stat_wal";
    stack.cpuFiles = await Promise.all(Object.values(stack.containers).map(async id => {
      const { stdout } = await stack.container("inspect", "--format", "{{.State.Pid}}", id);
      const groups = await readFile(`/proc/${stdout.trim()}/cgroup`, "utf8");
      const v1 = groups.match(/^\d+:(?:[^:]+,)?cpuacct(?:,[^:]+)?:(.*)$/m);
      return v1 ? `/sys/fs/cgroup/cpuacct${v1[1]}/cpuacct.usage` : `/sys/fs/cgroup${groups.match(/^0::(.*)$/m)[1]}/cpu.stat`;
    }));
    return stack;
  }

  async sql(text, values) {
    this.queries++;
    return (await this.db.query(text, values)).rows;
  }

  /** The value that the server got for an option, or null. */
  flag(name) {
    return this.args.includes(name) ? this.args[this.args.indexOf(name) + 1] : null;
  }

  async redis(...args) {
    return (await this.container("exec", this.containers.redis, "redis-cli", "-u", this.flag("--redis-uri"), ...args)).stdout.trim();
  }

  container(...args) {
    return command(this.engine, args, { maxBuffer: 1 << 28 });
  }

  /**
   * Reads back the settings that the measurement depends on and rejects a stack that differs from the profile. A stock arm has
   * none of the tuned options. `sessions` is the largest number of connections that the harness itself opens.
   */
  async settings({ arm }, kills, sessions) {
    const stock = arm.startsWith("inngest-stock-");
    const tuned = {
      "--queue-workers": contract.inngest_queue_workers, "--tick": contract.client_poll_ms,
      "--postgres-max-open-conns": contract.worker_db_connections, "--postgres-max-idle-conns": contract.worker_db_connections,
    };
    const flags = { ...Object.fromEntries(Object.keys(tuned).map(name => [name, stock ? null : String(tuned[name])])), "--retry-interval": kills ? String(contract.inngest_retry_interval_s) : null };
    const redis = Object.fromEntries(await Promise.all(["appendonly", "appendfsync", "auto-aof-rewrite-percentage"].map(
      async name => [name, (await this.redis("CONFIG", "GET", name)).split("\n")[1]])));
    const postgres = Object.fromEntries((await this.sql("SELECT name, setting FROM pg_settings WHERE name IN ('fsync', 'synchronous_commit', 'full_page_writes', 'max_connections')")).map(r => [r.name, r.setting]));
    const pool = Number(this.flag("--postgres-max-open-conns") ?? DEFAULT_POOL);
    const problems = [
      ...Object.entries(flags).filter(([name, value]) => this.flag(name) !== value).map(([name, value]) => `${name} is ${this.flag(name)}, expected ${value}`),
      (redis.appendonly !== "yes" || redis.appendfsync !== "always") && "Redis must run with --appendonly yes --appendfsync always",
      redis["auto-aof-rewrite-percentage"] !== "0" && "Redis must run with --auto-aof-rewrite-percentage 0, because a rewrite hides written bytes",
      ["fsync", "synchronous_commit", "full_page_writes"].some(name => postgres[name] !== "on") && "PostgreSQL must run with its durable defaults",
      pool + sessions > Number(postgres.max_connections) && `The server uses ${pool} connections and the harness ${sessions}, but PostgreSQL allows ${postgres.max_connections}`,
    ].filter(Boolean);
    if (problems.length > 0) throw new Error(`Inngest stack: ${problems.join("; ")}`);
  }

  /** The caps and the attempts of the registered functions, as the server stores them. Only noisy-neighbor has a second cap, for each tenant. */
  async limits({ entry, params }) {
    const functions = (await this.sql("SELECT config FROM functions")).map(row => JSON.parse(row.config));
    const caps = functions.flatMap(f => f.concurrency.filter(cap => cap.key === "\"bench\"").map(cap => cap.limit));
    const others = functions.flatMap(f => f.concurrency.filter(cap => cap.key !== "\"bench\"").map(({ key, limit }) => ({ key, limit })));
    const attempts = functions.flatMap(f => f.steps.map(step => step.retries + 1));
    if (caps.length !== functions.length || new Set(caps).size !== 1 || new Set(attempts).size !== 1) throw new Error(`The functions have the caps ${caps} and the attempts ${attempts}`);
    const expected = entry === "noisy-neighbor" ? [{ key: "event.data.tenant", limit: params.per_tenant_cap }] : [];
    if (!isDeepStrictEqual(others, expected)) throw new Error(`The server stores the tenant caps ${JSON.stringify(others)}, expected ${JSON.stringify(expected)}`);
    return { max_executing_handlers: caps[0], retry: { max_attempts: attempts[0], delay_ms: "server default backoff, at least 1 s" } };
  }

  /** What Redis still holds: execution slots, queued jobs, pauses, waiting signals and unfinished runs. */
  async open() {
    const [slots, jobs, pauses, signals, runs] = JSON.parse(await this.redis("--json", "EVAL", `
      local function total(pattern, size)
        local n = 0
        for _, key in ipairs(redis.call('KEYS', pattern)) do n = n + (size and redis.call(size, key) or 1) end
        return n
      end
      return { total('{cs}:*:concurrency:*', 'ZCARD'), total('{queue}:idx:run:*'), total('{estate}:pauses:*'),
               total('{estate}:signal:*', 'HLEN'), total('{estate:*}:metadata:*') }`, "0"));
    return { slots, jobs, pauses, signals, runs };
  }

  /** The times at which the leases of all running requests end. */
  async leases() {
    return JSON.parse(await this.redis("--json", "EVAL", `
      local ends = {}
      for _, key in ipairs(redis.call('KEYS', '{cs}:*:concurrency:e:*')) do
        for i, value in ipairs(redis.call('ZRANGE', key, 0, -1, 'WITHSCORES')) do if i % 2 == 0 then ends[#ends + 1] = value end end
      end
      return ends`, "0")).map(Number);
  }

  /** The step outputs that Redis holds for one run, by the hashed step name and in the text form of `expected`. */
  async results(runId) {
    const key = await this.redis("--scan", "--pattern", `{estate:*}:actions:*:${runId}`);
    const fields = key === "" ? {} : JSON.parse(await this.redis("--json", "HGETALL", key));
    return new Map(Object.entries(fields).map(([id, text]) => {
      const { data = "" } = JSON.parse(text) ?? {};
      return [id, data?.payload === undefined ? String(data) : `${data.step}:${checksum(data.payload)}`];
    }));
  }

  /** CPU time of all store containers: cgroup v2 counts microseconds in cpu.stat, v1 nanoseconds in cpuacct.usage. */
  async cpuMs() {
    const texts = await Promise.all(this.cpuFiles.map(file => readFile(file, "utf8")));
    return texts.reduce((sum, text) => sum + (text.startsWith("usage_usec") ? Number(text.match(/^usage_usec (\d+)$/m)[1]) / 1e3 : Number(text) / 1e6), 0);
  }

  /**
   * Waits after the warm-up, does the one ANALYZE of each suite with a PostgreSQL store, and waits until each backend of the
   * server reported its counts, which takes an idle one 10 s. Then it starts the statement statistics again.
   */
  async settle() {
    const [{ end }] = await this.sql("SELECT clock_timestamp()::text AS end");
    await sleep(contract.settle_ms);
    await this.sql("ANALYZE");
    let stale;
    await until(async () => (stale = await this.sql(`
      SELECT pid, state FROM pg_stat_activity WHERE backend_type = 'client backend' AND datname = current_database() AND application_name <> 'bench-driver'
        AND (state = 'idle' AND (state_change > $1::timestamptz + interval '1 second' OR clock_timestamp() - state_change > interval '10.5 seconds')) IS NOT TRUE`,
      [end])).length === 0, 30_000, () => `${stale.length} backends did not report their warm-up counts`);
    await this.sql("SELECT pg_stat_statements_reset()");
  }

  async counters() {
    await this.sql(FLUSH);
    const queries = this.queries;
    const [{ evicted, ...row }] = await this.sql(`
      SELECT (SELECT xact_commit FROM pg_stat_database WHERE datname = current_database())::float8 AS commits,
             coalesce(sum(calls), 0)::float8 AS stmts, coalesce(sum(total_exec_time + total_plan_time), 0)::float8 AS db_ms,
             coalesce(sum(wal_bytes), 0)::float8 AS wal_b, (SELECT ${this.walSyncs})::float8 AS wal_syncs,
             (SELECT dealloc FROM pg_stat_statements_info)::int AS evicted
      FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())`);
    if (evicted !== 0) throw new Error(`pg_stat_statements dropped entries ${evicted} times, so the statement totals are not complete`);
    const info = await this.redis("INFO", "persistence");
    row.commits -= queries;
    row.wal_b += Number(info.match(/^aof_current_size:(\d+)/m)[1]);
    return row;
  }

  /** Stops the server, so that its PostgreSQL backends report their last counters and its last records are written. */
  async stopServer() {
    await this.container("stop", this.containers.server);
    await until(async () => (await this.sql(`SELECT count(*)::int AS n FROM pg_stat_activity
      WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()`))[0].n === 0);
  }
}

async function until(check, deadlineMs = Infinity, failure = () => "") {
  const start = now();
  while (!await check()) {
    if (now() - start > deadlineMs) throw new Error(failure());
    await sleep(contract.client_poll_ms);
  }
}

/** The number of worker CPUs. The driver has the CPU mask of its workers. */
const PROCESSES = availableParallelism();

/**
 * The workers of one cell. A cell that kills its worker has one spare for each kill. A worker has one Node process for each
 * worker CPU, because a process runs JavaScript on one thread. The server opens a new connection for each request, and the
 * driver gives each connection to the next process of the active worker, as the cluster module of Node does. So the address
 * stays the same after a kill. Options of the caller for Node do not reach the workers.
 */
class Workers {
  static async start(cell, store, { count, gated = false, log = false }) {
    const workers = new Workers();
    const { base_url, event_key, signing_key } = store.inngest;
    workers.returned = new Set();
    workers.waiting = 0;
    workers.onReturn = () => {};
    workers.failure = new Promise((_, reject) => { workers.fail = reject; });
    workers.failure.catch(() => {});
    workers.gates = [];
    const start = async worker => {
      const child = fork(new URL("./suite-worker.mjs", import.meta.url), { serialization: "advanced", execArgv: [], env: { ...process.env, NODE_OPTIONS: undefined } });
      const member = { worker, child, cpuMs: 0, exited: once(child, "exit") };
      child.on("exit", () => { if (!member.stopped) workers.fail(new Error("A worker process stopped")); });
      child.send({ arm: cell.arm, params: cell.params, server: { base_url, event_key, signing_key }, log: log && harness(store.inngest.postgres_url), gated, worker, clock: now() - Number(process.hrtime.bigint()) / 1e6 });
      const [ready] = await Promise.race([once(child, "message"), workers.failure]);
      if (ready.sha256 !== sha256) throw new Error("The worker read another profile");
      child.on("message", message => workers.receive(member, message));
      return member;
    };
    workers.all = await Promise.all(Array.from({ length: count }, (_, worker) => Promise.all(Array.from({ length: PROCESSES }, () => start(worker)))));
    workers.active = 0;
    let turn = 0;
    workers.entrance = createServer({ pauseOnConnect: true }, socket => {
      workers.all[workers.active][turn++ % PROCESSES].child.send({ type: "connection" }, socket);
    });
    workers.entrance.listen(0, "127.0.0.1");
    await once(workers.entrance, "listening");
    const sync = await fetch(`http://127.0.0.1:${workers.entrance.address().port}/api/inngest`, { method: "PUT" });
    if (!sync.ok) throw new Error(`Registration failed: ${await sync.text()}`);
    return workers;
  }

  get members() {
    return this.all.flat();
  }

  receive(member, message) {
    if (message.type === "failed") this.fail(new Error(`Handler failed: ${message.error}`));
    if (message.type === "gate") this.gates.push({ ...message, member });
    if (message.type === "waiting") this.waiting += message.runs.length;
    if (message.type === "dump") member.dump(message.handlers);
    if (message.type !== "returned") return;
    for (const [scope, index] of message.runs) {
      const key = `${scope}/${index}`;
      if (this.returned.has(key)) this.fail(new Error(`Run ${key} returned twice`));
      this.returned.add(key);
    }
    this.onReturn(message.runs);
  }

  /** User and system time of a process, at the 10 ms resolution of the kernel. */
  async readCpu(member) {
    const stat = await readFile(`/proc/${member.child.pid}/stat`, "utf8");
    const [user, system] = stat.slice(stat.lastIndexOf(")") + 2).split(" ").slice(11, 13);
    member.cpuMs = (Number(user) + Number(system)) * 10;
  }

  async cpuMs() {
    await Promise.all(this.members.filter(m => !m.stopped).map(m => this.readCpu(m)));
    return this.members.reduce((sum, m) => sum + m.cpuMs, 0);
  }

  /** Ends a process and returns the signal that ended it. */
  async stop(member) {
    member.stopped = true;
    member.child.kill("SIGKILL");
    return (await member.exited)[1];
  }

  /** Kills all processes of the active worker while the next worker is ready, and returns the time of the kill. */
  async takeOver() {
    const victims = this.all[this.active];
    await Promise.all(victims.map(async member => {
      member.last = await this.memory(member);
      await this.readCpu(member);
    }));
    this.active++;
    const at = now();
    const signals = await Promise.all(victims.map(member => {
      member.killedAt = at;
      return this.stop(member);
    }));
    if (signals.some(signal => signal !== "SIGKILL")) throw new Error(`The worker ended by ${signals} and not by SIGKILL`);
    return at;
  }

  /** Leaves the warm-up out of the handlers and of the count of waiting runs. */
  reset() {
    this.waiting = 0;
    for (const { child } of this.members) child.send({ type: "reset" });
  }

  /** The handlers that a process holds in its memory. */
  memory(member) {
    return new Promise(resolve => {
      member.dump = resolve;
      member.child.send({ type: "dump" });
    });
  }

  /**
   * The handlers of all processes. A handler that a kill ended has the time of the kill. `entries` holds the first entry of each
   * step and the number of its entries, or the numbers of the table if the driver killed a worker.
   */
  async dump(logged) {
    const dumps = await Promise.all(this.members.map(async member => (member.last ?? await this.memory(member)).map(
      handler => ({ ...handler, member, end: Math.min(handler.end, member.killedAt ?? Infinity) }))));
    const all = dumps.flat();
    const entries = new Map(logged ? logged.map(({ run, step, count }) => [`run/${run}/${step}`, { count }]) : []);
    if (!logged) {
      for (const { scope, index, step, begin, took } of all) {
        const key = `${scope}/${index}/${step}`;
        const { at = Infinity, end = Infinity, count = 0 } = entries.get(key) ?? {};
        entries.set(key, { at: Math.min(at, begin), end: Math.min(end, begin + (took ?? Infinity)), count: count + 1 });
      }
    }
    const code = all.filter(handler => handler.step === "#code");
    const tenants = [...new Set(all.map(handler => handler.tenant))];
    const used = new Set(all.map(handler => handler.member));
    return {
      all, entries, peak: mostAtOnce(code.length > 0 ? activeRuns(code) : all),
      tenantPeak: Math.max(0, ...tenants.map(tenant => mostAtOnce(all.filter(handler => handler.tenant === tenant)))),
      idle: this.all.filter(processes => processes.some(m => used.has(m))).flat().filter(m => !used.has(m)).length,
    };
  }

  async close() {
    this.entrance?.close();
    await Promise.all(this.members.map(member => this.stop(member)));
  }
}

/**
 * The time of each run in the code that holds its steps. The SDK can leave a request at its time limit and start the code again
 * in another one. The first request then has no end, so the end is the one of the last request in the same worker.
 */
function activeRuns(code) {
  const runs = new Map();
  for (const { member, index, begin, end } of code) {
    const key = `${member.worker}/${index}`;
    const run = runs.get(key) ?? { begin: Infinity, end: -Infinity };
    runs.set(key, { begin: Math.min(run.begin, begin), end: end < Infinity ? Math.max(run.end, end) : run.end });
  }
  return [...runs.values()];
}

/** One cell: sends events and signals, applies the load shape and keeps what the driver itself knows about each run. */
class Cell {
  constructor(cell, workload, stack, workers) {
    Object.assign(this, { cell, workload, stack, workers, params: strict(cell.params, "params"), sent: [], warm: [] });
    this.client = new Inngest({ id: "bench-driver", baseUrl: stack.server.base_url, eventKey: stack.server.event_key, isDev: false, fetch: clientFetch });
  }

  /** Starts one run. `run` holds what the driver knows about it: its due time and the worker that must not finish it. */
  async send(run = {}, scope = "run", index = (scope === "run" ? this.sent : this.warm).length) {
    run.calledAt = now();
    (scope === "run" ? this.sent : this.warm)[index] = run;
    const { victim } = run;
    const tenant = this.workload.tenant?.(index, this.quietRuns, this.params);
    const input = this.workload.input?.(index, this.params, contract.seed, run);
    const { ids } = await this.client.send({ name: "bench/run", data: { index, scope, victim, tenant, ...input } });
    Object.assign(run, { event: ids[0], acceptedAt: now() });
  }

  async signal(index, scope = "run") {
    const response = await clientFetch(`${this.stack.server.base_url}/v1/signals`, {
      method: "POST",
      headers: { authorization: `Bearer ${this.stack.server.signing_key}`, "content-type": "application/json" },
      body: JSON.stringify({ signal: `${scope}-${index}`, data: this.workload.signal(index) }),
    });
    if (response.status !== 200) throw new Error(`Signal ${scope}-${index} was refused: ${response.status} ${await response.text()}`);
  }

  /** Runs `work` in each client. An open or parked load has `producers` clients. */
  clients(work, count = contract.producers) {
    return Promise.all(Array.from({ length: count }, work));
  }

  /** Calls `work(i)` for each due time `start + i * 1000 / rate`. */
  async paced(count, start, rate, work, clients) {
    let next = 0;
    await this.clients(async () => {
      while (next < count) {
        const index = next++;
        const due = start + index * 1000 / rate;
        if (due > now()) await sleep(due - now());
        await work(due, index);
      }
    }, clients);
  }

  /** Keeps `depth` runs in flight until `stop` or, for a fixed count, until `count` runs were started, with one client for each of them. A client that ends passes on a wake-up that it holds. */
  async refill(depth, stop, count = Infinity) {
    const waiting = [];
    let free = depth;
    this.workers.onReturn = runs => {
      free += runs.length;
      for (const wake of waiting.splice(0, runs.length)) wake();
    };
    const waitForSeat = () => new Promise(resolve => waiting.push(resolve));
    const timer = stop < Infinity && setTimeout(() => waiting.splice(0).forEach(wake => wake()), stop - now());
    await this.clients(async () => {
      while (now() < stop && this.sent.length < count) {
        if (free > 0) {
          free--;
          await this.send();
        } else {
          await waitForSeat();
        }
      }
      waiting.shift()?.();
    }, depth);
    clearTimeout(timer);
    this.workers.onReturn = () => {};
  }

  /** Starts runs as fast as the clients can. */
  burst(count, run = () => ({}), scope = "run", first = 0, clients = contract.producers) {
    let next = first;
    return this.clients(async () => {
      while (next < first + count) {
        const index = next++;
        await this.send(run(index), scope, index);
      }
    }, clients);
  }

  /** Waits for the last handler of each started run, then polls the store until all runs are terminal. */
  async drain() {
    const children = runs => this.workload.child ? runs.filter((_, i) => this.expected(i).child).length : 0;
    await until(() => this.workers.returned.size === this.sent.length + this.warm.length);
    const finishes = this.workers.returned.size + children(this.sent) + children(this.warm);
    await until(async () => {
      const rows = await this.stack.sql("SELECT status, count(*)::int AS n FROM function_finishes GROUP BY status");
      const failed = rows.filter(row => row.status !== "Completed");
      if (failed.length > 0) throw new Error(`Runs did not complete: ${JSON.stringify(failed)}`);
      return (rows[0]?.n ?? 0) >= finishes;
    });
  }

  /**
   * Names the runs that the driver started and that are not terminal in the store. It has its own connection, because a query
   * of the cell can still wait.
   */
  async missing() {
    const runs = [["warm", this.warm], ["run", this.sent]].flatMap(([scope, all]) => all.map((run, i) => ({ name: `${scope}-${i}`, ...run })));
    const db = new pg.Client({ ...harness(this.stack.server.postgres_url), connectionTimeoutMillis: 5000, query_timeout: 5000 });
    try {
      await db.connect();
      const { rows } = await db.query("SELECT encode(r.event_id, 'hex') AS event FROM function_finishes JOIN function_runs r USING (run_id)");
      const finished = new Set(rows.map(row => row.event));
      const open = runs.filter(run => !run.event || !finished.has(ulidHex(run.event)));
      if (open.length === 0) return `all ${runs.length} started runs are terminal`;
      const names = open.slice(0, 20).map(run => run.event ? run.name : `${run.name} (its start call did not return)`).join(" ");
      return `${open.length} of ${runs.length} started runs are not terminal: ${names}${open.length > 20 ? ` and ${open.length - 20} more` : ""}`;
    } catch (error) {
      return `the store did not name the terminal ones of ${runs.length} started runs: ${error.message}`;
    } finally {
      await db.end().catch(() => {});
    }
  }

  expected(index) {
    return this.workload.expected(index, this.params, contract);
  }

  /**
   * Proves from PostgreSQL that `count` runs wait now, and from Redis that no execution slot is held. The worker first counts
   * the runs that got to their wait, so that these queries take no store CPU while the runs start.
   */
  async parked(count, deadline = Infinity) {
    await until(() => this.workers.waiting === count, deadline - now(), () => `${this.workers.waiting} of ${count} runs got to their wait`);
    let waiting = 0;
    await until(async () => {
      [{ waiting }] = await this.stack.sql(`
        SELECT count(*)::int AS waiting FROM spans s WHERE s.name = 'executor.step' AND s.status IN ('Sleeping', 'Waiting')
          AND NOT EXISTS (SELECT FROM spans x WHERE x.run_id = s.run_id AND x.dynamic_span_id = s.dynamic_span_id
                          AND x.name = 'EXTEND' AND x.status = 'Completed')`);
      return waiting === count;
    }, contract.lease_s * 1000, () => `${waiting} of ${count} runs are parked`);
    let slots = 0;
    await until(async () => { ({ slots } = await this.stack.open()); return slots === 0; }, contract.lease_s * 1000, () => `Parked runs hold ${slots} slots`);
    return { waiting, slots };
  }

  /**
   * The server keeps the slots of a killed request for its own fixed lease, so the shorter `lease_s` of a kill workload does not
   * apply. In all other cells a slot that only its lease gives back is an error.
   */
  async idle() {
    let open;
    await until(async () => Object.values(open = await this.stack.open()).every(n => n === 0), (this.workload.hold ? 2 : 0.5) * contract.lease_s * 1000,
      () => `Work is still open after the drain: ${JSON.stringify(open)}`);
  }

  async warmUp() {
    const signalWarmRun = (_, i) => this.signal(i, "warm");
    for (const worker of this.workers.all.keys()) {
      this.workers.active = worker;
      await this.burst(this.params.warmup_runs, () => ({ due: now() + 1000 }), "warm", this.warm.length);
      if (this.workload.signal) {
        await this.parked(this.params.warmup_runs);
        await Promise.all(Array.from({ length: this.params.warmup_runs }, signalWarmRun));
      }
      await this.drain();
    }
    this.workers.active = 0;
    await this.idle();
    this.workers.reset();
  }

  /** The quiet runs of a noisy-neighbor cell. They have the indexes below this number. */
  get quietRuns() {
    return this.planned(this.params.quiet_tenants * this.params.quiet_rate_per_s);
  }

  /** The number of runs of an open load. */
  planned(rate) {
    return Math.ceil((this.params.ramp_s + this.params.window_s) * rate);
  }

  /** The measured part of the window after the ramp. */
  window(start) {
    const from = start + this.params.ramp_s * 1000;
    return { from, to: from + this.params.window_s * 1000 };
  }

  async load() {
    const { cell, params } = this;
    const start = now();
    if (cell.entry === "noisy-neighbor") return this.noisyNeighbor();
    if (cell.load === "closed") {
      const window = this.window(start);
      await this.refill(cell.depth, window.to);
      return { window };
    }
    if (cell.load === "open") {
      const window = this.window(start);
      await this.paced(this.planned(cell.depth), start, cell.depth, due => this.send({ due }));
      return { window };
    }
    if (cell.load === "parked") return this.workload.signal ? this.signals() : this.timers(start);
    if (cell.entry === "memo-write") {
      await this.refill(cell.depth, Infinity, Math.max(cell.depth, params.min_samples));
      return { start };
    }
    return this.kills(start, cell.entry === "crash-takeover" ? params.trials : 1);
  }

  async timers(start) {
    const { depth } = this.cell;
    const first = start + this.params.lead_s * 1000;
    const due = i => first + i * 1000 / this.params.release_per_s;
    await this.burst(depth, i => ({ due: due(i) }));
    const proof = await this.parked(depth, first);
    if (now() >= first) throw new Error("The first timer was due before all runs were parked");
    return { proof, window: { from: first, to: due(depth) } };
  }

  async signals() {
    const { depth } = this.cell;
    await this.burst(depth);
    const proof = await this.parked(depth);
    const from = now();
    await this.paced(depth, from, this.params.release_per_s, async (due, index) => {
      this.sent[index].due = due;
      await this.signal(index);
    });
    return { proof, window: { from, to: from + depth * 1000 / this.params.release_per_s } };
  }

  /** Half of the producers send the quiet runs on an open loop. The others refill the backlog of the noisy tenant between its two marks. */
  async noisyNeighbor() {
    const { params, cell, quietRuns: quiet } = this;
    const quietProducers = Math.ceil(contract.producers / 2);
    let started = 0;
    let handled = 0;
    this.workers.onReturn = runs => { handled += runs.filter(([, index]) => index >= quiet).length; };
    const noisy = () => this.send({}, "run", quiet + started++);
    await this.clients(async () => { while (started < cell.depth) await noisy(); });
    const start = now();
    const window = this.window(start);
    let filling = false;
    await Promise.all([
      this.paced(quiet, start, params.quiet_tenants * params.quiet_rate_per_s, (due, index) => this.send({ due }, "run", index), quietProducers),
      this.clients(async () => {
        while (now() < window.to) {
          filling = started - handled < (filling ? cell.depth : params.noisy_low_water);
          await (filling ? noisy() : sleep(contract.client_poll_ms));
        }
      }, contract.producers - quietProducers),
    ]);
    this.workers.onReturn = () => {};
    return { window };
  }

  /** Kills the active worker each time that `depth` runs are at the held place. Each run names the worker that must not finish it. A trial
   * begins after the slots that the killed worker left behind are free. */
  async kills(start, trials) {
    const { depth } = this.cell;
    const { workers, stack, workload: { hold } } = this;
    const takeovers = [];
    const replays = [];
    const allReturned = () => this.sent.every((_, i) => workers.returned.has(`run/${i}`));
    for (let trial = 0; trial < trials; trial++) {
      const first = this.sent.length;
      await this.burst(depth, () => ({ victim: workers.active }), "run", first, depth);
      const held = () => stack.sql("SELECT extract(epoch FROM at)::float8 * 1000 AS at, elapsed_ms FROM bench_entries WHERE worker = $1 AND step = $2 AND run >= $3",
        [workers.active, hold, first]);
      await until(async () => (await held()).length === depth);
      const leases = await stack.leases();
      const killedAt = await workers.takeOver();
      if (leases.length !== depth || leases.some(end => end <= killedAt)) throw new Error(`${leases.filter(end => end > killedAt).length} of ${depth} runs had a lease at the kill`);
      const survivors = this.sent.slice(first).filter((_, i) => workers.returned.has(`run/${first + i}`));
      if (survivors.length > 0) throw new Error(`${survivors.length} runs finished before the kill`);
      await until(allReturned);
      const resumed = await held();
      takeovers.push(Math.min(...resumed.map(entry => entry.at)) - killedAt);
      replays.push(...resumed.map(entry => entry.elapsed_ms));
      if (trial < trials - 1) await this.idle();
    }
    return { start, takeovers, replays };
  }

  /**
   * Compares each run in the stopped store and in the worker memory with the value that its index implies. A request that the
   * server lost and repeated is a retry, even if no step ran twice.
   */
  async census(handlers) {
    const problems = [];
    const check = (ok, text) => { if (!ok) problems.push(text); };
    const same = (actual, expected, text) => check(isDeepStrictEqual(actual, expected), `${text}: ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
    const rows = await this.stack.sql(`
      SELECT r.run_id, encode(r.event_id, 'hex') AS event, fn.slug, d.data ->> 'scope' AS scope, (d.data ->> 'index')::int AS index, d.data ->> 'tenant' AS tenant,
             left(encode(sha256(convert_to(d.data ->> 'payload', 'UTF8')), 'hex'), 16) AS payload,
             f.status, f.output, extract(epoch FROM f.created_at)::float8 * 1000 AS finished
      FROM function_runs r LEFT JOIN functions fn ON fn.id = r.function_id LEFT JOIN events e ON e.internal_id = r.event_id
           LEFT JOIN function_finishes f ON f.run_id = r.run_id CROSS JOIN LATERAL (SELECT e.event_data::jsonb AS data) d`);
    const steps = new Map((await this.stack.sql(`
      SELECT run_id, array_agg(concat_ws('|', attributes ->> '_inngest.step.name', status, CASE
          WHEN jsonb_typeof(output -> 'data') = 'object'
            THEN concat(output -> 'data' ->> 'step', ':', left(encode(sha256(convert_to(output -> 'data' ->> 'payload', 'UTF8')), 'hex'), 16))
          ELSE coalesce(output ->> 'data', '') END)) AS steps
      FROM spans WHERE name = 'executor.step' AND attributes ->> '_inngest.step.op' IS DISTINCT FROM 'StepPlanned' GROUP BY run_id`)).map(r => [r.run_id, r.steps]));
    const requests = new Map((await this.stack.sql(`
      SELECT run_id, array_agg(attributes ->> '_inngest.step.attempt' ORDER BY start_time) AS attempts
      FROM spans WHERE name = 'executor.execution' GROUP BY run_id`)).map(r => [r.run_id, r.attempts]));
    const waits = new Map((await this.stack.sql(`
      SELECT s.run_id, array_agg(extract(epoch FROM x.start_time)::float8 * 1000) AS woken, array_agg(x.output #>> '{data,data}') AS signals
      FROM spans s JOIN spans x ON x.run_id = s.run_id AND x.dynamic_span_id = s.dynamic_span_id AND x.name = 'EXTEND' AND x.status = 'Completed'
      WHERE s.name = 'executor.step' AND s.status IN ('Sleeping', 'Waiting') GROUP BY s.run_id`)).map(r => [r.run_id, r]));

    const runs = [];
    const children = [];
    for (const row of rows) {
      const kind = row.slug === `${this.cell.arm}-child` ? children : runs;
      check(kind === children || row.slug === `${this.cell.arm}-run`, `Unknown function ${row.slug}`);
      if (row.scope === "warm") continue;
      const name = `${kind === children ? "Child" : "Run"} ${row.index}`;
      check(row.scope === "run", `${name} has the scope ${row.scope}`);
      check(!kind[row.index], `${name} is there twice`);
      kind[row.index] = Object.assign(row, { steps: steps.get(ulid(row.run_id)) ?? [], wait: waits.get(ulid(row.run_id)), attempts: requests.get(ulid(row.run_id)) ?? [] });
    }

    let retries = 0;
    const wanted = new Map();
    const verify = (row, expected, name, index) => {
      if (!row) return void problems.push(`${name} is missing`);
      same(row.status, "Completed", `${name} status`);
      same(row.output, JSON.stringify(expected.result), `${name} result`);
      same([...row.steps].sort(), expected.steps.map(s => [s.name, s.status, s.output].join("|")).sort(), `${name} steps`);
      const repeated = row.attempts.filter(attempt => attempt !== "0");
      check(row.attempts.length > 0, `${name} has no stored request`);
      retries += repeated.length;
      same(repeated, this.workload.hold ? ["1"] : [], `${name} repeated requests`);
      for (const s of expected.steps) if (s.entries > 0) wanted.set(`run/${index}/${s.name}`, s.entries);
    };
    for (const [index, sent] of this.sent.entries()) {
      const name = `Run ${index}`;
      const row = runs[index];
      const expected = this.expected(index);
      verify(row, expected, name, index);
      if (expected.child || children[index]) verify(children[index], expected.child ?? { steps: [] }, `Child ${index}`, index);
      if (!row) continue;
      same(row.event, ulidHex(sent.event), `${name} event`);
      same(row.tenant, this.workload.tenant?.(index, this.quietRuns, this.params) ?? null, `${name} tenant`);
      const { payload } = this.workload.input?.(index, this.params, contract.seed, sent) ?? {};
      same(row.payload, payload === undefined ? null : checksum(payload), `${name} stored payload`);
      if (this.workload.hold === "#code") same(handlers.entries.get(`run/${index}/#code`)?.count, 2, `${name} times at the held place`);
      if (!this.workload.wakes) continue;
      same(row.wait?.woken.length, 1, `${name} wakes`);
      if (this.workload.signal) same(JSON.parse(row.wait?.signals[0] ?? null), this.workload.signal(index), `${name} signal`);
      else check(row.wait?.woken[0] >= sent.due - MAX_EARLY_MS, `${name} woke at ${row.wait?.woken[0]}, but it was due at ${sent.due}`);
    }
    for (const [kind, name] of [[runs, "Run"], [children, "Child"]]) check(kind.length <= this.sent.length, `${name} ${kind.length - 1} was never started`);

    const entered = [...handlers.entries].filter(([key]) => key.startsWith("run/") && !key.includes("#"));
    for (const [key, { count }] of entered) check(count === wanted.get(key), `Handler ${key} was entered ${count} times, expected ${wanted.get(key) ?? 0}`);
    same(entered.length, wanted.size, "Number of entered handlers");
    check(handlers.peak <= contract.max_executing_handlers, `${handlers.peak} handlers ran at the same time`);
    for (const { index, step, took } of handlers.all) {
      const setting = this.workload.waits?.[step];
      if (setting && took < this.params[setting] - 1) problems.push(`Handler run/${index}/${step} took ${took} ms, but its ${setting} is ${this.params[setting]}`);
    }
    check(handlers.idle === 0 || this.sent.length < PROCESSES, `${handlers.idle} processes of a worker ran no handler`);
    if (this.cell.entry === "noisy-neighbor") check(handlers.tenantPeak <= this.params.per_tenant_cap, `${handlers.tenantPeak} handlers of one tenant ran at the same time`);
    if (problems.length > 0) throw new Error(`The census of ${this.cell.arm} found ${problems.length} problems:\n${problems.slice(0, 10).join("\n")}`);
    return {
      runs, retries,
      compensations: runs.flatMap(row => row.steps).filter(text => text.startsWith("release|Completed|")).length,
      children: children.filter(Boolean).length,
      re_executions: entered.reduce((sum, [, { count }]) => sum + count - 1, 0),
    };
  }
}

const ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
/** The SDK and the spans name a run by its ULID text, the other tables by its 16 bytes. */
function ulid(bytes) {
  let value = BigInt(`0x${bytes.toString("hex")}`);
  let text = "";
  for (let i = 0; i < 26; i++, value /= 32n) text = ALPHABET[Number(value % 32n)] + text;
  return text;
}
const ulidHex = text => [...text].reduce((value, char) => value * 32n + BigInt(ALPHABET.indexOf(char)), 0n).toString(16).padStart(32, "0");

/**
 * The columns that depend on the load shape, from the store timestamps of the census. A refused signal fails the cell, so
 * there are no resends. The open load of a noisy-neighbor cell is the quiet one, and its noisy runs have no due time. The
 * fairness index has no value if no quiet run finished in the window.
 */
function measure(cell, load, runs, handlers) {
  const { params, sent } = cell;
  const summary = values => percentiles(values, session.min_p99_samples);
  const latency = (values, prefix = "") => {
    const p = summary(values);
    return { [`${prefix}p50_ms`]: p.p50, [`${prefix}p95_ms`]: p.p95, [`${prefix}p99_ms`]: p.p99, ...(prefix === "" && { max_ms: p.max, samples: values.length }) };
  };
  const entered = (i, name) => handlers.entries.get(`run/${i}/${name}`).at;

  if (cell.cell.load === "fixed") {
    const overhead = (_, i) => (handlers.entries.get(`run/${i}/#code`).end - entered(i, "#code")) / params.turns;
    const [metric, values] = cell.cell.entry === "crash-takeover" ? ["takeover_ms", load.takeovers]
      : ["overhead_ms", cell.workload.hold ? load.replays : sent.map(overhead)];
    return {
      units: values.length, window_s: ((runs.reduce((last, run) => Math.max(last, run.finished), 0) - load.start) / 1000).toFixed(3),
      ...latency(values), [metric]: summary(values).p50, work_verified: values.length >= params.min_samples,
    };
  }
  const { from, to } = load.window;
  const seconds = (to - from) / 1000;
  const inWindow = run => run.finished >= from && run.finished < to;
  if (cell.cell.load === "closed") {
    const finished = runs.filter(inWindow).length;
    const inFlight = runs.reduce((sum, run, i) => sum + Math.max(0, Math.min(run.finished, to) - Math.max(sent[i].calledAt, from)), 0) / (to - from);
    return { units: finished, window_s: seconds, runs_per_s: (finished / seconds).toFixed(3), work_verified: inFlight >= 0.9 * cell.cell.depth };
  }
  if (cell.cell.load === "parked") {
    const wakes = summary(sent.map((run, i) => entered(i, cell.workload.wakes) - run.due));
    const timers = cell.workload.signal ? undefined : summary(sent.map((run, i) => runs[i].wait.woken[0] - run.due));
    return {
      units: sent.length, window_s: seconds, ...latency(sent.map((run, i) => runs[i].finished - run.due)),
      ...(timers && { timer_lag_p50_ms: timers.p50, timer_lag_p99_ms: timers.p99 }),
      wake_lag_p50_ms: wakes.p50, wake_lag_p99_ms: wakes.p99,
      ...(cell.workload.signal && { resends: 0 }),
      parked_peak: load.proof.waiting, parked_slots: load.proof.slots, work_verified: true,
    };
  }
  const paced = sent.filter(run => run.due !== undefined);
  const due = [...paced.entries()].filter(([, run]) => run.due >= from && run.due < to);
  const values = due.map(([i, run]) => runs[i].finished - run.due);
  const onTime = paced.filter(run => run.calledAt - run.due <= 100).length;
  const open = due.filter(([i]) => runs[i].finished >= to).length;
  const saturated = isSaturated({ onTime, calls: paced.length, open, due: due.length });
  if (saturated) console.error(`The arm did not sustain the load: ${onTime} of ${paced.length} start calls began within 100 ms of their due time, and ${open} of ${due.length} runs were open at the end of the window`);
  const result = {
    units: due.length, window_s: seconds, runs_per_s: (runs.slice(0, paced.length).filter(inWindow).length / seconds).toFixed(3),
    saturated, ...latency(values), work_verified: true,
  };
  if (cell.cell.entry !== "noisy-neighbor") return result;
  const served = Array(params.quiet_tenants).fill(0);
  for (const [i] of due) if (runs[i].finished < to) served[i % served.length]++;
  const noisy = runs.slice(paced.length);
  const backlog = smallestBacklog(load.window, noisy.map((run, i) => ({ finished: run.finished, acceptedAt: sent[paced.length + i].acceptedAt })));
  return {
    ...result, ...latency(values, "quiet_"), noisy_per_s: (noisy.filter(inWindow).length / seconds).toFixed(3),
    ...(served.some(n => n > 0) && { jain: (served.reduce((a, b) => a + b, 0) ** 2 / (served.length * served.reduce((a, b) => a + b * b, 0))).toFixed(4) }),
    work_verified: backlog >= params.per_tenant_cap,
  };
}

/** The harness kills a driver 30 s after the cell timeout, so the clean-up has less time than that. */
const CLEAN_UP_MS = 15_000;

/** Runs one cell or probe until the cell timeout. The error then names the missing runs. */
async function within(cell, work) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(async () => {
      const late = `The cell passed session.cell_timeout_s: ${await cell.missing()}`;
      setTimeout(() => {
        console.error(`${late}. The clean-up did not end`);
        process.exit(1);
      }, CLEAN_UP_MS).unref();
      reject(new Error(late));
    }, session.cell_timeout_s * 1000);
  });
  try {
    return await Promise.race([work(), cell.workers.failure, deadline]);
  } finally {
    clearTimeout(timer);
  }
}

/** The connections of the driver, of the query that names missing runs and of `psql` in compare.py. */
const HARNESS_SESSIONS = 3;

async function runAndClose(cell, work) {
  try {
    return await within(cell, work);
  } finally {
    await cell.workers.close();
    await cell.stack.db.end();
  }
}

/** Runs one cell. If the driver kills its worker, the handler entries go to a table of the store. */
async function runCell(spec, store) {
  const workload = ARMS.get(spec.arm);
  const kills = workload.hold !== undefined;
  const stack = await Stack.open(store);
  const count = !kills ? 1 : spec.entry === "crash-takeover" ? spec.params.trials + 1 : 2;
  await stack.settings(spec, kills, HARNESS_SESSIONS + (kills ? count * PROCESSES : 0));
  const [{ n }] = await stack.sql("SELECT count(*)::int AS n FROM function_runs");
  if (n > 0) throw new Error("The cell needs a new Inngest stack, but this one already has runs");
  if (kills) await stack.sql("CREATE TABLE bench_entries (run integer NOT NULL, step text NOT NULL, worker integer NOT NULL, elapsed_ms float8 NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp())");
  const workers = await Workers.start(spec, store, { log: kills, count });
  const cell = new Cell(spec, workload, stack, workers);
  return runAndClose(cell, async () => {
    await stack.limits(spec);
    await cell.warmUp();
    await stack.settle();
    const before = { ...await stack.counters(), store_cpu_ms: await stack.cpuMs(), worker_cpu_ms: await workers.cpuMs() };
    const load = await cell.load();
    if (load.window) await sleep(Math.max(0, load.window.to - now()));
    await cell.drain();
    const cpu = { store_cpu_ms: await stack.cpuMs(), worker_cpu_ms: await workers.cpuMs() };
    await cell.idle();
    const handlers = await workers.dump(kills && await stack.sql("SELECT run, step, count(*)::int AS count FROM bench_entries GROUP BY run, step"));
    await workers.close();
    await stack.stopServer();
    const after = { ...await stack.counters(), ...cpu };
    if (kills) after.commits -= (await stack.sql("SELECT count(*)::int AS n FROM bench_entries"))[0].n;
    const { runs, ...counted } = await cell.census(handlers);
    const costs = Object.fromEntries(Object.keys(after).map(key => [`${key}_per_unit`, ((after[key] - before[key]) / cell.sent.length).toFixed(4)]));
    return {
      arm: spec.arm, entry: spec.entry, engine: "inngest", store: "redis+postgres", depth: spec.depth, variant: spec.variant, started: cell.sent.length,
      ...costs, ...counted, peak_handlers: handlers.peak, ...measure(cell, load, runs, handlers), census_verified: true, profile_sha256: sha256,
    };
  });
}

/**
 * Proves for one run that a step starts only after the results before it are stored. The worker holds each step. The probe
 * then reads the stored results from Redis, freezes Redis, lets the step return and checks that nothing follows until Redis runs again. It checks before the unpause
 * command, which returns only some time after the store runs again.
 */
async function probeArm(spec, store) {
  const workload = ARMS.get(spec.arm);
  const stack = await Stack.open(store);
  await stack.settings(spec, false, HARNESS_SESSIONS);
  const workers = await Workers.start(spec, store, { count: 1, gated: true });
  const cell = new Cell(spec, workload, stack, workers);
  return runAndClose(cell, async () => {
    const { index } = workload.probe;
    const applied = await stack.limits(spec);
    await cell.send({ due: now() + 1000 }, "run", index);
    const finish = async () => (await stack.sql("SELECT f.output FROM function_finishes f JOIN function_runs r USING (run_id) WHERE r.event_id = $1",
      [Buffer.from(ulidHex(cell.sent[index].event), "hex")]))[0]?.output;
    const expected = cell.expected(index);
    const outputs = new Map([...expected.steps, ...(expected.child?.steps ?? [])].map(s => [s.name, s]));
    const groups = workload.probe.groups(cell.params);
    const passed = new Map();
    let checked = 0;
    for (const group of groups) {
      await until(() => workers.gates.length >= group.length);
      const gates = workers.gates.splice(0);
      const names = gates.map(gate => gate.name).sort();
      if (!isDeepStrictEqual(names, [...group].sort())) return { applied, verified: false, evidence: `${names} started, expected ${group}` };
      const [{ runId }] = gates;
      const stored = await stack.results(runId);
      const before = passed.get(runId) ?? [];
      const missing = before.filter(name => stored.get(createHash("sha1").update(name).digest("hex")) !== outputs.get(name).output);
      if (missing.length > 0) return { applied, verified: false, evidence: `${group} started before the store had the result of ${missing}` };
      checked += before.length;
      passed.set(runId, [...before, ...group]);
      const early = await releaseWhileFrozen(stack, workers, gates, finish);
      if (early) return { applied, verified: false, evidence: `${early} while the store was frozen after ${group}` };
      if (!workload.signal || group !== groups[0]) continue;
      await cell.parked(1);
      await cell.signal(index);
    }
    await until(async () => await finish() !== undefined);
    if (await finish() !== JSON.stringify(expected.result)) return { applied, verified: false, evidence: `The run returned ${await finish()}` };
    const cap = spec.entry === "noisy-neighbor" ? await probeTenantCap(cell, workers) : { verified: true, evidence: "" };
    if (!cap.verified) return { applied, ...cap };
    return { applied, verified: true, evidence: `${cap.evidence}${groups.length} freezes of the store stopped the run, ${checked} earlier results were stored before a step started` };
  });
}

async function releaseWhileFrozen(stack, workers, gates, finish) {
  await stack.container("pause", stack.containers.redis);
  try {
    for (const { gate, member } of gates) member.child.send({ type: "open", gate });
    await sleep(contract.settle_ms);
    return [...workers.gates.map(gate => `${gate.name} started`), ...(await finish() === undefined ? [] : ["the run finished"])].join();
  } finally {
    await stack.container("unpause", stack.containers.redis);
  }
}

/**
 * Proves the tenant cap with bodies that the driver holds: of twice as many noisy runs exactly `per_tenant_cap` enter, and a
 * quiet run that starts after them enters too. Then all runs must end, and never more noisy bodies may run at the same time.
 */
async function probeTenantCap(cell, workers) {
  const { per_tenant_cap: cap, quiet_tenants: tenants } = cell.params;
  const { quietRuns } = cell;
  const noisy = () => workers.gates.filter(gate => gate.tenant === "tenant-0").length;
  const quiet = () => workers.gates.length - noisy();
  await cell.burst(2 * cap, undefined, "run", quietRuns);
  await until(() => noisy() >= cap, contract.lease_s * 1000, () => `Only ${noisy()} of ${cap} noisy bodies started`);
  await cell.send({}, "run", tenants);
  await until(() => quiet() === 1, contract.lease_s * 1000, () => `No quiet body started next to ${noisy()} noisy ones`);
  await sleep(contract.settle_ms);
  if (noisy() !== cap) return { verified: false, evidence: `${noisy()} noisy bodies ran at the same time, but the tenant cap is ${cap}` };
  for (const { child } of workers.members) child.send({ type: "ungate" });
  await until(() => workers.returned.size === 2 * cap + 2);
  const { tenantPeak } = await workers.dump();
  if (tenantPeak !== cap) return { verified: false, evidence: `At most ${tenantPeak} noisy bodies ran at the same time, but the tenant cap is ${cap}` };
  return { verified: true, evidence: `the driver held ${cap} of ${2 * cap} noisy bodies while a quiet body entered, ` };
}

/**
 * The driver commands of CONTRACT.md. The strict view of a cell rejects a missing key. A probe that fails in any way gives a
 * false verdict with the reason. The applied limits come from the server, and the first two settings from the load generator.
 */
export async function main(mode, args) {
  const option = name => {
    const value = args[args.indexOf(name) + 1];
    if (!args.includes(name) || value === undefined) throw new Error(`Missing ${name}`);
    return value;
  };
  const out = option("--out");
  const store = strict(JSON.parse(await readFile(option("--store"))), "store");
  const cells = JSON.parse(await readFile(option("--cells")));
  for (const [i, cell] of cells.entries()) {
    const { arm, entry, load, depth, variant } = strict(cell, `cells.${i}`);
    if (ARMS.get(arm)?.entry !== entry) throw new Error(`Unknown arm ${arm} for ${entry}`);
    if (!["closed", "open", "parked", "fixed"].includes(load) || !(depth > 0)) throw new Error(`Cell ${arm} ${variant} has the load ${load} and the depth ${depth}`);
  }
  if (mode === "suite-run") {
    if (cells.length !== 1) throw new Error("One Inngest stack runs one cell, because each cell needs a new database, Redis and server");
    const row = await runCell(cells[0], store);
    await writeFile(out, `${ROW_COLUMNS.join(",")}\n${csvLine(row)}\n`);
    return;
  }
  if (mode !== "suite-probe") throw new Error(`Unknown command ${mode}`);
  checkPayloadVectors();
  const arms = {};
  let effective = { producers: contract.producers, client_poll_ms: contract.client_poll_ms };
  for (const cell of new Map(cells.map(cell => [cell.arm, cell])).values()) {
    const { verified, evidence, applied } = await probeArm(cell, store).catch(error => ({ verified: false, evidence: error.message }));
    arms[cell.arm] = { step_barrier_verified: verified, evidence };
    effective = { ...effective, ...applied };
  }
  await writeFile(out, `${JSON.stringify({ profile_sha256: sha256, effective, arms }, null, 2)}\n`);
  const failed = Object.keys(arms).filter(arm => !arms[arm].step_barrier_verified);
  if (failed.length > 0) throw new Error(`No step barrier: ${failed}`);
}
