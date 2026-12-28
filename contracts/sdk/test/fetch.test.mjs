import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { test } from "node:test";
import { AttemptEndedError, createFetchHandler, defineJob } from "@lvlup-sw/bifrost/fetch";
import { Handler } from "../dist/handler.js";
import { verifyTransport } from "../dist/wire.js";
import { active, execute, exercise, keys, sign, testHandler } from "./fixtures/fetch.mjs";
import { contractOf } from "./fixtures/host.mjs";

test("Fetch serves the shared single-attempt corpus and refuses sessions", async () => {
  const worker = testHandler();
  await exercise(request => worker.fetch(request), worker.binding);
});

test("wrong tenant, contract, duplicate, expired, bad key, overload and replay-store outage cannot launch a job", async () => {
  let calls = 0;
  const jobs = [{contract:contractOf("echo"), run() { calls++; return true; }}];
  const prior = { signingKey: new Uint8Array(32).fill(13), signingKeyId:"prior" };
  const worker = testHandler({jobs,transport:{...keys,verificationKeys:{prior:prior.signingKey}},maxInboundBytes:1024});
  assert.throws(() => createFetchHandler({ tenant:"a",jobs,deploymentName:"a",transport:keys }), /replay guard/);
  assert.throws(() => testHandler({jobs:[...jobs,...jobs]}), /declared twice/);
  const altered = testHandler({jobs:[{...jobs[0],contract:contractOf("echo", "new")}]});
  const status = async (request, handler = worker) => (await handler.fetch(request)).status;
  assert.equal(await status(sign(altered.binding)),401);
  assert.equal(await status(sign(worker.binding,{...active, tenant:"other"})),403);
  assert.equal(await status(sign(worker.binding,{...active, deadlineUtc:"2020-01-01T00:00:00Z"})),409);
  assert.equal(await status(sign(worker.binding,{...active, deadlineUtc:"invalid"})),400);
  assert.equal(await status(sign(worker.binding,active,execute,{...prior,signingKeyId:"retired"})),401);
  assert.equal(await status(sign(worker.binding,{...active,input:"x".repeat(1024)})),413);
  const offline = testHandler({jobs,reserveAttempt:async () => {throw new Error("offline");}});
  assert.equal(await status(sign(offline.binding),offline),503);
  assert.equal(calls,0);
  const responses = await Promise.all([prior,keys].map(k => worker.fetch(sign(worker.binding,active,execute,k))));
  assert.deepEqual(responses.map(r=>r.status).sort(),[200,409]);
  assert.equal(JSON.parse(await responses.find(r=>r.ok).text()).result,true);
  assert.equal(calls,1);
});

test("a new callback credential cannot replay a lease and a new lease can execute", async () => {
  for (const callbacks of [undefined, async () => { throw new Error("Unexpected callback"); }]) {
    let runs = 0;
    const worker = testHandler({callbacks, jobs:[{contract:contractOf("echo"),run() { return ++runs; }}]});
    const send = (nonce, lease) => sign(worker.binding,{...active,leaseToken:nonce},execute,keys,"POST",undefined,lease);
    const first = send("first","1".repeat(64));
    const forged = new Request(first.url.replace("&lease=1","&lease=2"),first.clone());
    assert.equal((await worker.fetch(forged)).status,401);
    assert.equal((await worker.fetch(send("malformed","invalid"))).status,401);
    assert.equal(JSON.parse(await (await worker.fetch(first)).text()).result,1);
    assert.equal((await worker.fetch(send("refreshed","1".repeat(64)))).status,409);
    assert.equal(JSON.parse(await (await worker.fetch(send("next","2".repeat(64)))).text()).result,2);
    assert.equal(runs,2);
  }
});

test("a fresh transport timestamp cannot outlive a long attempt reservation", async () => {
  let retainedUntil;
  const worker = testHandler({
    async reserveAttempt(_key, expiresAt) {
      retainedUntil = expiresAt;
      return true;
    },
  });
  const deadline = Date.now() + 30 * 60 * 1000;
  const response = await worker.fetch(sign(worker.binding, {
    ...active, deadlineUtc:new Date(deadline).toISOString(),
  }));
  assert.equal(response.status, 200);
  await response.arrayBuffer();
  assert.equal(retainedUntil, deadline);
});

test("typed handlers validate both sides of the job and never start on invalid input", async () => {
  let starts = 0;
  const positive = {parse(n){ if (!Number.isInteger(n) || n<0) throw new TypeError("input"); return n; }};
  const worker = testHandler({jobs:[defineJob({contract:contractOf("echo"),input:positive,result:positive,
    run(input){starts++;return input-1;}})]});
  for (const [i,input] of [-3,0,10].entries()) {
    const response = await worker.fetch(sign(worker.binding,{...active,input,attempt:i+1}));
    const frame = JSON.parse(await response.text());
    assert.equal(frame.outcome,input === 10?"succeeded":"failed");
    if (input===10) assert.equal(frame.result,9);
  }
  assert.equal(starts,2);
});

test("private signed callbacks coalesce memos and quarantine an unconfirmed provider mutation", async () => {
  let effects = 0;
  const seen = [];
  const worker = testHandler({
    jobs:[{contract:contractOf("echo"),async run(_,context){
      const values = await Promise.all([1,2].map(n => context.memo("one",()=>n)));
      assert.deepEqual(values,[1,1]);
      return context.effect("write","provider",{},()=> ++effects);
    }}],
    async callbacks(request) {
      const url = new URL(request.url);
      const bytes = new Uint8Array(await request.arrayBuffer());
      assert.equal(url.hostname,"coordinator.internal");
      assert.equal(request.redirect,"manual");
      assert.equal(url.search,"?binding="+worker.binding);
      assert.ok(verifyTransport(keys,Object.fromEntries(request.headers),request.method,url.pathname+url.search,bytes));
      const body = JSON.parse(new TextDecoder().decode(bytes));
      for (const field of ["tenant","leaseToken","effectScope"]) assert.equal(body[field],active[field]);
      if (url.pathname.includes("effects:")) {
        assert.equal(body.invocationId,active.invocationId);
        assert.equal(body.workId,active.workId);
      }
      const name = url.pathname.split("/").pop();
      seen.push(name);
      if (name === "memos:write") return Response.json({value:body.value});
      if (name === "effects:authorize") return Response.json({disposition:"granted",permitId:"p",fenceRevision:1});
      throw new Error("receipt lost");
    },
  });
  const reply=await worker.fetch(sign(worker.binding));
  const frame=JSON.parse(await reply.text());
  assert.equal(frame.failureCode,"EffectQuarantinedError");
  assert.equal(frame.retryable,false);
  assert.deepEqual(seen,["memos:write","effects:authorize","effects:observe"]);
  assert.equal(effects,1);
  assert.equal((await worker.fetch(sign(worker.binding))).status,409);
  assert.equal(effects,1);
});

test("disconnect aborts an active attempt and closes the stream", async () => {
  const stopped = Promise.withResolvers();
  const worker = testHandler({jobs:[{contract:contractOf("echo"),async run(_,context){
    context.heartbeat("ready");
    return new Promise((_,reject)=>context.signal.addEventListener("abort",()=>{stopped.resolve();reject(context.signal.reason);}));
  }}]});
  const controller = new AbortController();
  const response = await worker.fetch(sign(worker.binding,active,execute,keys,"POST",controller.signal));
  const reader = response.body.getReader();
  assert.match(new TextDecoder().decode((await reader.read()).value),/heartbeat/);
  controller.abort();
  await assert.rejects(reader.read(),/cancel/i);
  await stopped.promise;
});

test("a callback redirect cannot authorize an external write", async () => {
  let mutations = 0;
  let callbacks = 0;
  const worker = testHandler({
    jobs: [{contract:contractOf("echo"), async run(_, context) {
      return context.effect("write","provider",{},() => ++mutations);
    }}],
    async callbacks(request) {
      callbacks++;
      assert.equal(request.redirect, "manual");
      return new Response(JSON.stringify({disposition:"granted",permitId:"test",fenceRevision:1}), {
        status:307, headers:{location:"https://other.invalid/"},
      });
    },
  });
  const response = await worker.fetch(sign(worker.binding));
  assert.equal(JSON.parse(await response.text()).outcome,"failed");
  assert.equal(callbacks,1);
  assert.equal(mutations,0);
});

test("an abort that lands before the attempt subscribes still cancels the attempt", async () => {
  let runs = 0;
  let reserved = false;
  let readsAfterReserve = 0;
  const subscribed = [];
  const worker = testHandler({
    jobs: [{contract:contractOf("echo"), run() { runs++; return true; }}],
    async reserveAttempt() { reserved = true; return true; },
  });
  const landed = {
    reason: new Error("client went away"),
    get aborted() { return reserved && readsAfterReserve++ > 0; },
    addEventListener(type) { subscribed.push(type); },
    removeEventListener() {},
  };
  const signed = sign(worker.binding);
  const request = new Proxy(signed, {
    get(target, member) {
      if (member === "signal") return landed;
      const value = Reflect.get(target, member, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  const response = await worker.fetch(request);
  assert.equal(response.status, 200);
  await assert.rejects(response.text(), /cancel/i);
  assert.equal(runs, 0);
  assert.deepEqual(subscribed, []);
});

test("a running attempt holds one request abort listener and detaches it on completion", async () => {
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const worker = testHandler({jobs:[{contract:contractOf("echo"), async run() {
    started.resolve();
    await release.promise;
    return true;
  }}]});
  const request = sign(worker.binding);
  const before = getEventListeners(request.signal, "abort").length;
  const response = await worker.fetch(request);
  await started.promise;
  assert.equal(getEventListeners(request.signal, "abort").length, before + 1);
  release.resolve();
  assert.equal(JSON.parse(await response.text()).result, true);
  assert.equal(getEventListeners(request.signal, "abort").length, before);
});

test("an attempt schedules a heartbeat only for positive intervals", async (t) => {
  const timer = t.mock.method(globalThis, "setInterval");
  const stop = t.mock.method(globalThis, "clearInterval");
  const job = {contract:contractOf("echo"), run: input => input};
  for (const heartbeatIntervalMs of [0, -1, Number.NaN, 1000]) {
    const handler = new Handler({deploymentName:"heartbeat", jobs:[job], heartbeatIntervalMs}, []);
    const result = await handler.attempt(active, job, {write() {}}, new AbortController().signal);
    assert.equal(result.outcome, "succeeded");
    assert.equal(timer.mock.callCount(), heartbeatIntervalMs > 0 ? 1 : 0);
    assert.equal(stop.mock.callCount(), timer.mock.callCount());
  }
});

test("an attempt detaches from its cancellation signal on every outcome, and an aborted one never runs", async () => {
  const jobs = [
    {contract:contractOf("echo"), run: input => input},
    {contract:contractOf("fail"), run() { throw new Error("case"); }},
  ];
  const handler = new Handler({deploymentName:"listeners", jobs, heartbeatIntervalMs:0}, []);
  const stream = new AbortController();
  const frames = [];
  const sink = {write(frame) { frames.push(frame); }};
  for (const [jobName, outcome] of [["echo","succeeded"],["fail","failed"]]) {
    const terminal = await handler.attempt({...active, jobName}, handler.jobs.get(jobName+"@1"), sink, stream.signal);
    assert.equal(terminal.outcome, outcome);
    assert.equal(getEventListeners(stream.signal, "abort").length, 0);
  }
  let runs = 0;
  let listenersWhileRunning = 0;
  let own;
  const counting = {contract:contractOf("echo"), run(_, context) {
    runs++;
    own = context.signal;
    listenersWhileRunning = getEventListeners(stream.signal, "abort").length + getEventListeners(own, "abort").length;
    return true;
  }};
  await handler.attempt(active, counting, sink, stream.signal);
  assert.equal(listenersWhileRunning, 2);
  assert.equal(getEventListeners(own, "abort").length, 0);
  stream.abort(new Error("reset"));
  assert.equal(await handler.attempt(active, counting, sink, stream.signal), undefined);
  assert.equal(runs, 1);
  assert.equal(handler.tally.cancelledAttempts, 1);
  assert.equal(frames.length, 3);
  assert.equal(getEventListeners(stream.signal, "abort").length, 0);
});

test("setup and serialization failures close the attempt before writing the failure frame", async () => {
  const stream = new AbortController();
  const frames = [];
  let context;
  const job = {
    contract: contractOf("echo"),
    run(_, attempt) {
      context = attempt;
      return { toJSON() { throw new Error("cannot encode"); } };
    },
  };
  const handler = new Handler({deploymentName:"failed", jobs:[job]}, []);
  const sink = {
    write(frame) {
      assert.equal(frame.kind, "completed");
      assert.equal(getEventListeners(stream.signal, "abort").length, 0);
      if (context) {
        assert.equal(getEventListeners(context.signal, "abort").length, 0);
        assert.throws(() => context.heartbeat("late"), AttemptEndedError);
      }
      frames.push(frame);
    },
  };
  const metered = {...active, memoSnapshot:[{stepKey:"billing", metered:true}]};
  await handler.attempt(metered, job, sink, stream.signal);
  assert.equal(context, undefined);
  await handler.attempt(active, job, sink, stream.signal);
  assert.deepEqual(frames.map(frame => frame.outcome), ["failed", "failed"]);
  assert.match(frames[0].failureMessage, /metered operation/);
  assert.equal(frames[1].failureMessage, "cannot encode");
});

test("one resolver answers each binding: a served job, an unknown job and a metered operation", () => {
  const handler = new Handler({deploymentName:"resolver", jobs:[{contract:contractOf("echo"), run: input => input}]}, []);
  const served = handler.resolveRunnableJob(active);
  assert.equal(served.status, 200);
  assert.equal(served.job, handler.jobs.get("echo@1"));
  assert.deepEqual(handler.resolveRunnableJob({...active, jobName:"absent"}), {status:404});
  assert.deepEqual(handler.resolveRunnableJob({...active, jobVersion:2}), {status:404});
  assert.deepEqual(handler.resolveRunnableJob({...active, operationActivationId:"activation"}), {status:409});
  assert.deepEqual(handler.resolveRunnableJob({...active, operationPolicy:{}}), {status:409});
  const body = (overrides) => new TextEncoder().encode(JSON.stringify({...active, ...overrides}));
  assert.equal(handler.prepare(body({})).status, 200);
  assert.equal(handler.prepare(body({jobName:"absent"})).status, 404);
  assert.equal(handler.prepare(new TextEncoder().encode("\uFEFF"+JSON.stringify(active))).status, 200);
  assert.equal(handler.prepare(new TextEncoder().encode("{")).status, 400);
});
