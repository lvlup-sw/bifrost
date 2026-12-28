// Exercise the real controllers on the same deterministic, synthetic 24-hour clock.
// These counts exclude provider billing and startup delay. Neither is observable locally.
import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { fixture, memory } from "../../../contracts/sdk/test/fixtures/controller.mjs";

const day = 86_400_000;
const tasks = (times, people = 1) => times.flatMap(at => Array.from({ length: people }, () => at));
const schedules = {
  empty: [],
  sparse: tasks([61_987, 2_703_999, 23_103_000, 56_250_007, 81_108_013]),
  burst: tasks([51_001, 54_334, 55_901, 77_100, 91_881, 2_001_345], 5),
  sustained: tasks(Array.from({ length: 300 }, (_, i) => 6_000_111 + i * 12_123)),
  heldOut: tasks([300_001, 300_700, 330_701, 332_002, 601_003, 601_004, 18_003_999, 18_004_099], 5),
};

async function run(cloud, due, policy, interval, grace) {
  const storage = memory();
  let transactions = 0;
  const original = storage.transaction.bind(storage);
  storage.transaction = operation => { transactions++; return original(operation); };
  const f = fixture(cloud, storage);
  const controller = f.open();
  f.now = day;
  let index = 0, nextProbe = 0, sleep = Infinity, activeSince = null, activeMs = 0;
  let alarms = 0, dropped = 0, reads = 0, confirmations = 0, checkAt = Infinity;
  const lags = [];
  const plan = t => index === due.length ? {kind: "idle"}
    : due[index] <= t ? {kind: "ready"} : {kind: "scheduled", wakeAfterMs: due[index] - t};
  f.sample = async () => { reads++; return plan(f.now - day); };

  const receiveAlarm = async () => {
    await storage.deleteAlarm();
    alarms++;
    if (policy !== "probe" && !(policy === "loss" && alarms % 3 === 1)) return true;
    dropped++;
    return false;
  };

  for (let turn = 0; ; turn++) {
    assert.ok(turn < 20000, "unbounded probe loop");
    const armed = (await storage.getAlarm() ?? Infinity) - day;
    const t = Math.min(armed, nextProbe, sleep, checkAt);
    if (t >= day) break;
    f.now = day + t;
    let probe = t === armed && await receiveAlarm();
    if (t === nextProbe) {
      nextProbe += interval;
      probe = true;
    }
    if (probe) await controller.probe();
    if (!f.running) continue;
    if (probe && activeSince === null) activeSince = t;
    while (index < due.length && due[index] <= t) {
      lags.push(t - due[index++]);
      sleep = t + grace;
    }
    checkAt = due[index] ?? Infinity;
    if (sleep !== t) continue;
    const ticket = await controller.ticket(f.generation);
    assert.ok(ticket);
    confirmations++;
    const current = plan(t);
    assert.ok(await controller.suspend(f.generation, ticket, current.wakeAfterMs ?? null));
    f.running = false;
    activeMs += t - activeSince;
    activeSince = null;
    sleep = checkAt = Infinity;
    await controller.exited(f.generation);
  }
  assert.equal(index, due.length);
  assert.ok(!f.running);
  const maxLagMs = Math.max(0, ...lags);
  assert.ok(maxLagMs <= interval);
  if (policy === "alarm") assert.equal(maxLagMs, 0);
  if (!due.length) assert.equal(f.starts, 0);
  return { policy, interval, grace, workloads: due.length, starts: f.starts, activeMs, reads,
    confirmations, transactions, alarms, dropped, maxLagMs, lags };
}

const output = process.argv[2];
if (!output) throw new Error("usage: node wake-workload.mjs OUTPUT.json");
const trials = [];
async function compareSchedule(name, values, interval) {
  for (const policy of ["alarm","loss","probe"]) {
    for (const grace of [0, 30_000, 120_000]) {
      const row = await run(false, values, policy, interval, grace);
      assert.deepEqual(await run(true, values, policy, interval, grace), row);
      trials.push({name,...row});
    }
  }
}

for (const [name, values] of Object.entries(schedules)) {
  for (const interval of [60_000, 300_000, 900_000]) {
    await compareSchedule(name, values, interval);
  }
}
await writeFile(output, JSON.stringify({ clock: "virtual", readinessMs: 0, serviceMs: 0, schedules, trials })+"\n", {flag:"wx"});
console.log(`${trials.length} paired controller schedules passed.`);
