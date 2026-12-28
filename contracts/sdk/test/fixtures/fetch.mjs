import assert from "node:assert/strict";
import { createFetchHandler } from "../../dist/fetch.js";
import { signedHeaders } from "../../dist/wire.js";
import corpus from "./worker-protocol/cases.json" with {type:"json"};

export const keys = { signingKey: new Uint8Array(32).fill(34), signingKeyId:"current" };
export const active = corpus.attempt;
export const execute = "/bifrost/v1/steps:execute";

/** Builds a fresh, private test deployment with a deterministic replay store. */
export function testHandler(overrides = {}) {
  const used = new Set();
  const run = {
    echo: input => input,
    fail: () => { throw new Error("case"); },
    yield: (_, context) => context.yieldUntil(new Date("2100-01-01T00:00:00Z"), "later"),
    memo: async (_, context) => ({value: await context.memo("sub", () => "computed")}),
  };
  return createFetchHandler({
    tenant: active.tenant, deploymentName: "fetch-tests", transport: keys,
    jobs: corpus.contracts.map(contract => ({contract,run:run[contract.jobName]})),
    async reserveAttempt(key, expiresAt) {
      assert.ok(expiresAt > Date.now());
      assert.match(key, /^[0-9a-f]{64}$/);
      if (used.has(key)) return false;
      used.add(key);
      return true;
    },
    ...overrides,
  });
}

/** Creates the signed request the coordinator sends to the private binding. */
export function sign(binding, body = active, route = execute, transport = keys, method = "POST", signal, lease = "a".repeat(64)) {
  const path = route + "?binding=" + binding + (method === "POST" ? "&lease=" + lease : "");
  const data = method === "GET" ? undefined : typeof body === "string" ? body : JSON.stringify(body);
  const headers = signedHeaders(transport, method, path, new TextEncoder().encode(data ?? ""));
  return new Request("https://handler.internal" + path, {method, headers, body:data, signal});
}

async function checkFrames(reply, expected, name) {
  assert.equal(reply.headers.get("content-type"), "application/x-ndjson");
  const text = new TextDecoder("utf-8",{fatal:true}).decode(await reply.arrayBuffer());
  assert.ok(text.endsWith("\n"));
  const actual = text.trimEnd().split("\n").map(line => JSON.parse(line)).filter(frame => frame.kind !== "heartbeat");
  assert.equal(actual.length, expected.length);
  for (const [index, frame] of expected.entries()) {
    checkFrame(actual[index], frame, name);
  }
}

function checkFrame(actual, expected, name) {
  for (const [field,value] of Object.entries(expected)) {
    const observed = actual[field];
    if (field.endsWith("AtUtc")) assert.equal(Date.parse(observed), Date.parse(value));
    else assert.deepEqual(observed, value, name + ": " + field);
  }
}

/** Runs identical request bodies through the in-process and workerd Fetch bindings. */
export async function exercise(send, binding) {
  for (const [i, entry] of corpus.cases.entries()) {
    const request = sign(binding, entry.raw ?? {...active, ...entry.with, workId: String(i+1).padStart(8,"0") + active.workId.slice(8)},
      entry.path, keys, entry.method);
    const reply = await send(request);
    const expected = entry.expect;
    if (entry.path.endsWith(":session")) {
      assert.equal(reply.status, 404);
      continue;
    }
    assert.equal(reply.status, expected.status, entry.name);
    if (expected.jobs) {
      const manifest = await reply.json();
      assert.deepEqual(manifest.jobs, expected.jobs);
      assert.deepEqual(manifest.capabilities, ["portable-jobs.v1","fetch-step.v1"]);
      assert.equal(manifest.jobContracts.length, expected.jobContracts);
    }
    if (expected.frames) await checkFrames(reply, expected.frames, entry.name);
  }
  const replay = sign(binding);
  const changed = replay.clone();
  changed.headers.set("x-bifrost-signature","bad");
  assert.equal((await send(changed)).status,401);
  assert.equal((await send(sign(binding,{...active,tenant:"other"}))).status,403);
  const first = replay.clone();
  assert.equal((await send(first)).status,200);
  assert.equal((await send(replay)).status,409);
}

const handler = testHandler();
export default { fetch(request) { return handler.fetch(request); } };
export const binding = handler.binding;
