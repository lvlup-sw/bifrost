// Each workload states its input, its Inngest function and the exact records that one run must leave.
import { NonRetriableError } from "inngest";
import { setTimeout as rawSleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { checksum, payload } from "./contract.mjs";

/** Libuv schedules timers from its cached loop tick (`uv_now`), so `setTimeout` can wake >1 ms early on `hrtime`. */
async function sleep(ms) {
  const deadline = process.hrtime.bigint() + BigInt(ms) * 1_000_000n;
  for (let left = ms; left > 0; left = Number(deadline - process.hrtime.bigint()) / 1e6) {
    await rawSleep(Math.ceil(left));
  }
}

const range = (count, make) => Array.from({ length: count }, (_, i) => make(i));
const step = (name, output, status = "Completed") => ({ name, output: String(output), status, entries: 1 });
const wait = (name, status) => ({ name, output: "", status, entries: 0 });
/** One stored step output: a number, or the checksum of a payload with the number of its step. */
const carried = (number, text) => `${number}:${checksum(text)}`;

/** A doomed run stays where it is until the driver kills its worker, however long the other runs need to get there. */
const killed = new Promise(() => {});

const fork = arms => ({
  async run({ index, body, last }) {
    const base = await body("prepare", () => index * arms);
    const parts = await Promise.all(range(arms, a => body(`arm-${a}`, () => base + a)));
    return last("finalize", () => parts.reduce((sum, value) => sum + value, arms));
  },
  expected(index) {
    const parts = range(arms, a => index * arms + a);
    const result = parts.reduce((sum, value) => sum + value, arms);
    return { result, steps: [step("prepare", index * arms), ...parts.map((value, a) => step(`arm-${a}`, value)), step("finalize", result)] };
  },
  probe: { index: 1, groups: () => [["prepare"], range(arms, a => `arm-${a}`), ["finalize"]] },
});

const escalated = index => index % 10 >= 7;
const branchLoop = {
  async run({ data, index, body, last, step, child }) {
    let value = await body("validate", () => index * 10);
    const [name, turns] = escalated(index) ? ["review", 3] : ["process", 2];
    for (let turn = 0; turn < turns; turn++) {
      value = await (turn < turns - 1 || escalated(index) ? body : last)(`${name}-${turn}`, () => value + 1);
    }
    return escalated(index) ? step.invoke("escalate", { function: child, data: { index, scope: data.scope, value } }) : value;
  },
  async child({ data, body, last }) {
    const value = await body("audit", () => data.value + 1);
    return last("approve", () => value + 1);
  },
  expected(index) {
    const [name, turns] = escalated(index) ? ["review", 3] : ["process", 2];
    const value = index * 10 + turns;
    const steps = [step("validate", index * 10), ...range(turns, turn => step(`${name}-${turn}`, index * 10 + turn + 1))];
    if (!escalated(index)) return { result: value, steps };
    return {
      result: value + 2,
      steps: [...steps, wait("escalate", "Invoking")],
      child: { result: value + 2, steps: [step("audit", value + 1), step("approve", value + 2)] },
    };
  },
  probe: { index: 7, groups: () => [["validate"], ["review-0"], ["review-1"], ["review-2"], ["audit"], ["approve"]] },
};

const saga = compensates => ({
  async run({ index, body, last, contract }) {
    await body("reserve", () => 1000 + index);
    try {
      await body("charge", () => {
        if (compensates && index % contract.retry.fault_every === 0) throw new NonRetriableError("charge declined");
        return 2000 + index;
      });
    } catch {
      return last("release", () => -(1000 + index));
    }
    return last("fulfill", () => 3000 + index);
  },
  expected(index, params, contract) {
    const reserve = step("reserve", 1000 + index);
    return compensates && index % contract.retry.fault_every === 0
      ? { result: -(1000 + index), steps: [reserve, step("charge", "", "Failed"), step("release", -(1000 + index))] }
      : { result: 3000 + index, steps: [reserve, step("charge", 2000 + index), step("fulfill", 3000 + index)] };
  },
  probe: { index: 0, groups: () => [["reserve"], ["charge"], [compensates ? "release" : "fulfill"]] },
});

/** The server rounds the delay to the nearest second. Without the half second a run could wake before it is due. */
const sleepTimers = {
  input: (_index, _params, _seed, { due }) => ({ due }),
  async run({ data, index, body, last, step }) {
    const value = await body("before", () => index);
    await step.sleepUntil("sleep", new Date(Math.ceil(data.due) + 500));
    return last("after", () => value + 1);
  },
  expected: index => ({ result: index + 1, steps: [step("before", index), wait("sleep", "Sleeping"), step("after", index + 1)] }),
  probe: { index: 1, groups: () => [["before"], ["after"]] },
  wakes: "after",
};

const signalled = (signal, apply) => ({
  signal,
  async run({ data, index, body, last, step, session }) {
    const requested = await body("request", () => index);
    const { data: decision } = await step.waitForSignal("wait", {
      signal: `${data.scope}-${index}`, timeout: `${session.cell_timeout_s}s`, onConflict: "fail",
    });
    return last("apply", () => apply(requested, decision, index));
  },
  expected: index => {
    const result = apply(index, signal(index), index);
    return { result, steps: [step("request", index), wait("wait", "Waiting"), step("apply", result)] };
  },
  probe: { index: 1, groups: () => [["request"], ["apply"]] },
  wakes: "apply",
});

/** Quiet runs have the lowest indexes. Tenant 0 is the noisy one. */
const noisyNeighbor = {
  tenant: (index, quietRuns, params) => `tenant-${index < quietRuns ? 1 + index % params.quiet_tenants : 0}`,
  input: (index, params, seed) => ({ payload: payload(params.payload_kind, seed, index, params.payload_bytes) }),
  concurrency: params => [{ key: "event.data.tenant", limit: params.per_tenant_cap }],
  async run({ index, last, params }) {
    return last("work", async () => {
      await sleep(params.handler_delay_ms);
      return index;
    });
  },
  expected: index => ({ result: index, steps: [step("work", index)] }),
  waits: { work: "handler_delay_ms" },
  probe: { index: 1, groups: () => [["work"]] },
};

async function payloadStep(number, carry, delay) {
  if (delay > 0) await sleep(delay);
  return { step: number, payload: carry.payload };
}

const payloadMatrix = {
  input: (index, params, seed) => ({ payload: payload(params.payload_kind, seed, index, params.payload_bytes) }),
  async run({ data, body, last, params }) {
    let carry = { step: 0, payload: data.payload };
    for (let number = 1; number <= 3; number++) {
      carry = await (number < 3 ? body : last)(`step-${number}`, () =>
        payloadStep(number, carry, params.handler_delay_ms));
    }
    return carry.step;
  },
  expected(index, params, contract) {
    const text = payload(params.payload_kind, contract.seed, index, params.payload_bytes);
    return { result: 3, steps: range(3, i => step(`step-${i + 1}`, carried(i + 1, text))) };
  },
  waits: { "step-1": "handler_delay_ms", "step-2": "handler_delay_ms", "step-3": "handler_delay_ms" },
  probe: { index: 1, groups: () => [["step-1"], ["step-2"], ["step-3"]] },
};

const crashTakeover = {
  hold: "hold",
  async run({ index, body, last, params, doomed }) {
    const value = await body("prepare", () => index);
    const held = await body("hold", async () => {
      if (doomed) await killed;
      await sleep(params.hold_ms);
      return value + 1;
    });
    return last("finish", () => held + 1);
  },
  expected: index => ({ result: index + 2, steps: [step("prepare", index), { ...step("hold", index + 1), entries: 2 }, step("finish", index + 2)] }),
  waits: { hold: "hold_ms" },
  probe: { index: 1, groups: () => [["prepare"], ["hold"], ["finish"]] },
};

/** `turns` memoized steps. The code that holds them is the handler. For the replay it holds the run after the last turn until the kill. */
const memo = replays => ({
  ...(replays && { hold: "#code" }),
  run: ({ index, body, code, params, contract }) => code(async () => {
    for (let turn = 0; turn < params.turns; turn++) {
      await body(`turn-${turn}`, () => payload("json", contract.seed, index * params.turns + turn, params.result_bytes));
    }
    return params.turns;
  }),
  expected: (index, params, contract) => ({
    result: params.turns,
    steps: range(params.turns, turn => step(`turn-${turn}`, payload("json", contract.seed, index * params.turns + turn, params.result_bytes))),
  }),
  probe: { index: 1, groups: params => range(params.turns, turn => [`turn-${turn}`]) },
});

const approval = index => ({ id: `decision-${index}`, approver: `reviewer-${index}`, approved: true });
const decide = (requested, decision, index) => {
  if (!isDeepStrictEqual(decision, approval(index))) throw new NonRetriableError("Wrong decision");
  return requested + 1;
};

const entries = {
  "fork4": fork(4),
  "fork8": fork(8),
  "branch-loop": branchLoop,
  "saga-0": saga(false),
  "saga-compensate": saga(true),
  "fork4-paced": fork(4),
  "branch-loop-paced": branchLoop,
  "saga-0-paced": saga(false),
  "sleep-timers": sleepTimers,
  "signal-late": signalled(index => 100 + index, (requested, value) => requested + value),
  "approval": signalled(approval, decide),
  "payload-io-matrix": payloadMatrix,
  "memo-write": memo(false),
  "memo-replay": memo(true),
};

export const ARMS = new Map([
  ...Object.entries(entries).map(([entry, workload]) => [`inngest-wf-${entry}`, { entry, ...workload }]),
  ["inngest-c1-tenant-key-noisy-neighbor", { entry: "noisy-neighbor", ...noisyNeighbor }],
  ["inngest-stock-wf-saga-0", { entry: "saga-0", ...saga(false) }],
  ["inngest-c3-crash-takeover", { entry: "crash-takeover", ...crashTakeover }],
]);
