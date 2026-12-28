import assert from "node:assert/strict";
import { createServer, connect } from "node:http2";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import * as sdk from "../dist/index.js";
import { caseJobs, contractOf } from "./fixtures/host.mjs";

const cases = JSON.parse(await readFile(new URL("./fixtures/worker-protocol/cases.json", import.meta.url), "utf8"));

/** Sends one request over HTTP/2 and reads the status and the NDJSON frames or the JSON body. */
const exchange = (url, method, path, { body, headers = {}, resetAfterFirstFrame = false } = {}) =>
  new Promise((resolve, reject) => {
    const session = connect(url);
    session.on("error", reject);
    const stream = session.request({ ":method": method, ":path": path, ...headers }, { endStream: body === undefined });
    let status = 0;
    let text = "";
    stream.on("response", (response) => (status = response[":status"]));
    stream.on("data", (chunk) => {
      text += chunk.toString("utf8");
      if (resetAfterFirstFrame && text.includes("\n")) {
        stream.close(0x8);
      }
    });
    const finish = () => {
      session.close();
      const lines = text.split("\n").filter((line) => line.trim().length > 0);
      resolve({ status, text, frames: lines.flatMap((line) => (line.startsWith("{") ? [JSON.parse(line)] : [])) });
    };
    stream.on("end", finish);
    stream.on("close", finish);
    stream.on("error", () => undefined);
    if (body !== undefined) {
      stream.end(body);
    }
  });

/** The body of a case. */
const caseBody = (entry) => {
  const one = (overrides) => JSON.stringify("$replace" in overrides ? overrides.$replace : { ...cases.attempt, ...overrides });
  if ("raw" in entry) return entry.raw;
  if ("lines" in entry) return entry.lines.map(one).join("\n") + "\n";
  if ("with" in entry) return one(entry.with);
  return undefined;
};

/** True when each expected member of a frame is equal. Members that end in `AtUtc` are instants. */
const matches = (actual, expected) =>
  Object.entries(expected).every(([member, value]) =>
    member.endsWith("AtUtc") ? Date.parse(actual[member]) === Date.parse(value) : JSON.stringify(actual[member]) === JSON.stringify(value),
  );

/** Checks one case against the answer of a worker. */
const checkCase = (entry, answer) => {
  assert.equal(answer.status, entry.expect.status, entry.name);
  if (entry.expect.frames !== undefined) {
    const frames = answer.frames.filter((frame) => frame.kind !== "heartbeat");
    assert.equal(frames.length, entry.expect.frames.length, `${entry.name}: ${answer.text}`);
    entry.expect.frames.forEach((expected, index) => assert.ok(matches(frames[index], expected), `${entry.name}: frame ${index} is ${JSON.stringify(frames[index])}`));
  }
  if (entry.expect.jobs === undefined) return;
  const manifest = JSON.parse(answer.text);
  assert.deepEqual(manifest.jobs, entry.expect.jobs);
  for (const capability of entry.expect.capabilities) assert.ok(manifest.capabilities.includes(capability), capability);
  assert.equal(manifest.jobContracts.length, entry.expect.jobContracts);
};

/** Starts a worker for the duration of one test. */
const withWorker = async (options, body) => {
  const worker = sdk.createWorker({ deploymentName: "ts-test", heartbeatIntervalMs: 0, ...options });
  const url = await worker.listen();
  try {
    return await body(url, worker);
  } finally {
    await worker.close();
  }
};

/** A fake `Bifrost.Server` that answers memo and effect callbacks from a table of handlers. */
const withServer = async (routes, body) => {
  const calls = [];
  const server = createServer();
  server.on("stream", (stream, headers) => {
    let text = "";
    stream.on("data", (chunk) => (text += chunk));
    stream.on("end", () => {
      const route = headers[":path"].split("/").pop();
      const request = text.length > 0 ? JSON.parse(text) : undefined;
      calls.push({ route, request, headers });
      const [status, answer] = (routes[route] ?? (() => [404, undefined]))(request, calls);
      stream.respond({ ":status": status, "content-type": "application/json" });
      stream.end(answer === undefined ? "" : JSON.stringify(answer));
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    return await body(`http://127.0.0.1:${server.address().port}`, calls);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
};

const attempt = (overrides) => JSON.stringify({ ...cases.attempt, ...overrides });

test("the worker passes every handler-protocol case", async () => {
  await withWorker({ jobs: caseJobs() }, async (url) => {
    for (const entry of cases.cases) {
      checkCase(entry, await exchange(url, entry.method, entry.path, { body: caseBody(entry) }));
    }
  });
});

test("a broken worker fails the cases: one that ignores the memo snapshot", async () => {
  const jobs = caseJobs().map((job) =>
    job.contract.jobName === "memo" ? { ...job, run: async () => ({ value: "computed" }) } : job,
  );
  await withWorker({ jobs }, async (url) => {
    const entry = cases.cases.find((item) => item.name.startsWith("a memo in the snapshot"));
    const answer = await exchange(url, entry.method, entry.path, { body: caseBody(entry) });
    assert.throws(() => checkCase(entry, answer));
  });
});

test("a memo is written under the lease once, and a refused write loses the lease", async () => {
  let computed = 0;
  const jobs = [
    {
      contract: contractOf("memo"),
      run: async (_, context) => ({ value: await context.memo("sub", () => ++computed, { schemaId: "count.v1" }) }),
    },
  ];
  await withServer(
    { "memos:write": (request, calls) => (calls.length === 1 ? [200, { value: request.value, schemaId: "count.v1" }] : [409, undefined]) },
    async (serverUrl, calls) => {
      await withWorker({ jobs, serverUrl }, async (url) => {
        const first = await exchange(url, "POST", "/bifrost/v1/steps:execute", { body: attempt({ jobName: "memo" }) });
        assert.deepEqual(first.frames.at(-1).result, { value: 1 });
        assert.equal(calls[0].request.leaseToken, cases.attempt.leaseToken);
        assert.equal(calls[0].request.stepKey, "sub");
        const second = await exchange(url, "POST", "/bifrost/v1/steps:execute", { body: attempt({ jobName: "memo" }) });
        assert.equal(second.frames.at(-1).outcome, "failed");
        assert.equal(second.frames.at(-1).failureCode, "LeaseLostError");
        assert.equal(second.frames.at(-1).retryable, false);
      });
    },
  );
});

test("an effect runs only with a granted permit, replays an observed result and stops in review", async () => {
  let performed = 0;
  const jobs = [
    {
      contract: contractOf("effect"),
      run: (_, context) => context.effect("notify", "mail", { order: 1 }, () => ({ performed: ++performed })),
    },
  ];
  const dispositions = ["granted", "already_observed", "quarantined_review_required"];
  await withServer(
    {
      "effects:authorize": (_, calls) => {
        const disposition = dispositions[calls.filter((call) => call.route === "effects:authorize").length - 1];
        return [200, { disposition, permitId: "permit-1", fenceRevision: 1, recordedObservation: { performed: 41 } }];
      },
      "effects:observe": () => [200, { acknowledged: true, quarantined: false, recordedRevision: 2 }],
    },
    async (serverUrl, calls) => {
      await withWorker({ jobs, serverUrl }, async (url) => {
        const run = () => exchange(url, "POST", "/bifrost/v1/steps:execute", { body: attempt({ jobName: "effect" }) });
        assert.deepEqual((await run()).frames.at(-1).result, { performed: 1 });
        assert.deepEqual((await run()).frames.at(-1).result, { performed: 41 });
        const held = (await run()).frames.at(-1);
        assert.equal(held.failureCode, "EffectQuarantinedError");
        assert.equal(held.retryable, false);
        assert.equal(performed, 1);
        const authorize = calls.find((call) => call.route === "effects:authorize").request;
        assert.match(authorize.payloadDigest, /^sha256:[0-9a-f]{64}$/);
        assert.equal(calls.filter((call) => call.route === "effects:observe")[0].request.outcome, "applied");
      });
    },
  );
});

test("a failed effect is observed as uncertain", async () => {
  const jobs = [
    {
      contract: contractOf("effect"),
      run: (_, context) =>
        context.effect("notify", "mail", {}, () => {
          throw new Error("no answer");
        }),
    },
  ];
  await withServer(
    {
      "effects:authorize": () => [200, { disposition: "granted", permitId: "permit-2", fenceRevision: 1 }],
      "effects:observe": () => [200, { acknowledged: true, quarantined: true, recordedRevision: 2 }],
    },
    async (serverUrl, calls) => {
      await withWorker({ jobs, serverUrl }, async (url) => {
        const answer = await exchange(url, "POST", "/bifrost/v1/steps:execute", { body: attempt({ jobName: "effect" }) });
        assert.equal(answer.frames.at(-1).outcome, "failed");
        const observe = calls.find((call) => call.route === "effects:observe").request;
        assert.equal(observe.outcome, "uncertain");
        assert.equal(observe.reason, "no answer");
      });
    },
  );
});

test("the deadline aborts the attempt, also when the handler ignores the signal", async () => {
  const reasons = [];
  const jobs = [
    {
      contract: contractOf("slow"),
      run: (_, context) => {
        context.signal.addEventListener("abort", () => reasons.push(context.signal.reason.name));
        return new Promise((resolve) => setTimeout(() => resolve({ late: true }), 2000));
      },
    },
  ];
  await withWorker({ jobs }, async (url, worker) => {
    const deadlineUtc = new Date(Date.now() + 300).toISOString();
    const started = Date.now();
    const answer = await exchange(url, "POST", "/bifrost/v1/steps:execute", { body: attempt({ jobName: "slow", deadlineUtc }) });
    assert.ok(Date.now() - started < 1500, "the frame came at the deadline, not when the handler finished");
    assert.equal(answer.frames.at(-1).failureCode, "DeadlineExceededError");
    assert.equal(answer.frames.at(-1).retryable, false);
    assert.deepEqual(reasons, ["DeadlineExceededError"]);
    assert.equal(worker.counters.expiredAttempts, 1);
  });
});

test("a stream reset cancels the attempt and writes no terminal frame", async () => {
  let aborted;
  const entered = Promise.withResolvers();
  const jobs = [
    {
      contract: contractOf("hold"),
      run: (_, context) => {
        context.heartbeat("started");
        entered.resolve();
        return new Promise((_, reject) =>
          context.signal.addEventListener("abort", () => {
            aborted = context.signal.reason;
            reject(aborted);
          }),
        );
      },
    },
  ];
  await withWorker({ jobs }, async (url, worker) => {
    const answer = await exchange(url, "POST", "/bifrost/v1/steps:execute", { body: attempt({ jobName: "hold" }), resetAfterFirstFrame: true });
    await entered.promise;
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.ok(aborted instanceof sdk.AttemptCancelledError);
    assert.deepEqual(answer.frames.map((frame) => frame.kind), ["heartbeat"]);
    assert.equal(worker.counters.cancelledAttempts, 1);
  });
});

test("only a complete continue command takes precedence over a valid session execution", async () => {
  const body = [
    attempt({ kind: "extension" }),
    attempt({ kind: "continue" }),
    attempt({ kind: "continue", currentNode: "next", expectedRunRevision: 1 }),
  ].join("\n");
  await withWorker({ jobs: caseJobs() }, async (url) => {
    const answer = await exchange(url, "POST", "/bifrost/v1/steps:session", { body });
    assert.equal(answer.status, 200);
    assert.deepEqual(answer.frames.map((frame) => frame.outcome), ["succeeded", "succeeded", "failed"]);
    assert.equal(answer.frames[2].failureCode, "InvalidSessionCommand");
    assert.match(answer.frames[2].failureMessage, /speculative continuation/);
  });
});

test("a context of an ended attempt sends nothing on its session stream", async () => {
  let kept;
  const outcomes = [];
  const jobs = [
    {
      contract: contractOf("keep"),
      run: (_, context) => {
        if (kept === undefined) {
          kept = context;
          return { step: 1 };
        }
        try {
          kept.heartbeat("stale-from-attempt-1");
          outcomes.push("sent");
        } catch (error) {
          outcomes.push(error.name);
        }
        context.heartbeat("live-attempt-2");
        return { step: 2 };
      },
    },
  ];
  await withWorker({ jobs }, async (url, worker) => {
    const body = attempt({ jobName: "keep" }) + "\n" + attempt({ jobName: "keep" }) + "\n";
    const answer = await exchange(url, "POST", "/bifrost/v1/steps:session", { body });
    assert.equal(answer.status, 200);
    assert.equal(worker.counters.sessionStreams, 1);
    assert.deepEqual(answer.frames.filter((frame) => frame.kind === "completed").map((frame) => frame.result.step), [1, 2]);
    assert.deepEqual(answer.frames.filter((frame) => frame.kind === "heartbeat").map((frame) => frame.progressDetail), ["live-attempt-2"]);
    assert.deepEqual(outcomes, ["AttemptEndedError"]);
    await assert.rejects(kept.memo("late", () => 1), sdk.AttemptEndedError);
    await assert.rejects(kept.effect("late", "mail", {}, () => 1), sdk.AttemptEndedError);
  });
});

test("with HMAC keys each request is signed, keys rotate by id, and no session is served", async () => {
  const active = Buffer.alloc(32, 1);
  const previous = Buffer.alloc(32, 2);
  const transport = { signingKey: active, signingKeyId: "k2", verificationKeys: { k1: previous } };
  await withWorker({ jobs: caseJobs(), transport }, async (url, worker) => {
    const path = "/bifrost/v1/discovery";
    const signed = (key, id) => {
      const seconds = Math.floor(Date.now() / 1000);
      const headers = { "x-bifrost-timestamp": String(seconds), "x-bifrost-signature": sdk.transportSignature(key, seconds, "GET", path, new Uint8Array()) };
      return id === undefined ? headers : { ...headers, "x-bifrost-key-id": id };
    };
    assert.equal((await exchange(url, "GET", path)).status, 401);
    assert.equal((await exchange(url, "GET", path, { headers: signed(active) })).status, 200);
    assert.equal((await exchange(url, "GET", path, { headers: signed(previous, "k1") })).status, 200);
    assert.equal((await exchange(url, "GET", path, { headers: signed(previous) })).status, 401);
    assert.equal((await exchange(url, "GET", path, { headers: signed(active, "k9") })).status, 401);
    assert.ok(!worker.manifest.capabilities.includes(sdk.reusableSessionCapability));
    assert.equal((await exchange(url, "POST", "/bifrost/v1/steps:session", { body: attempt({}) + "\n" })).status, 400);
  });
});

test("the client checks each answer with the contract schema and reports a refusal", async () => {
  await withServer(
    {
      "workflows:start": () => [201, { runId: "not-a-snapshot" }],
      "workflows:signal": () => [409, { error: "conflict" }],
    },
    async (serverUrl) => {
      const client = new sdk.BifrostClient({ url: serverUrl, tenant: "tenant-a" });
      try {
        const start = { workflowName: "w", scope: "s", initialState: { schemaId: "x", schemaVersion: 1, digest: "sha256:" + "0".repeat(64), encoding: "inline", maxInlineBytes: 1024, payload: {} } };
        await assert.rejects(client.startWorkflow(start), (error) => error.name === "ZodError");
        await assert.rejects(client.signalWorkflow({ workflowName: "w", scope: "s", signalName: "go", deduplicationId: "d1" }), (error) => error instanceof sdk.BifrostRequestError && error.status === 409);
        assert.throws(() => client.decideApproval("a1", { decisionId: "d1", outcome: "Maybe" }));
      } finally {
        client.close();
      }
    },
  );
});

test("inbound body limits reject oversized execute and session payloads with 413", async () => {
  const jobs = [{ contract: contractOf("echo"), run: (input) => input }];
  await withWorker({ jobs, maxInboundBytes: 128 }, async (url) => {
    const oversized = attempt({ jobName: "echo", input: { pad: "x".repeat(256) } });
    const execReply = await exchange(url, "POST", "/bifrost/v1/steps:execute", { body: oversized });
    assert.equal(execReply.status, 413);
    const sessReply = await exchange(url, "POST", "/bifrost/v1/steps:session", { body: oversized });
    assert.equal(sessReply.status, 413);
  });
});

test("session streams preserve multi-byte UTF-8 characters split across chunks", async () => {
  const jobs = [{ contract: contractOf("echo"), run: (input) => input }];
  await withWorker({ jobs }, async (url) => {
    const line = Buffer.from(attempt({ jobName: "echo", input: { greeting: "héllo 🚀 世界" } }) + "\n", "utf8");
    const splitAt = line.indexOf(Buffer.from("🚀", "utf8")) + 2;
    const reply = await new Promise((resolve, reject) => {
      const session = connect(url);
      session.on("error", reject);
      const stream = session.request({ ":method": "POST", ":path": "/bifrost/v1/steps:session" });
      let status = 0;
      let text = "";
      stream.on("response", (response) => (status = response[":status"]));
      stream.on("data", (chunk) => (text += chunk.toString("utf8")));
      stream.on("end", () => {
        session.close();
        resolve({ status, frames: text.trim().split("\n").map((item) => JSON.parse(item)) });
      });
      stream.write(line.subarray(0, splitAt));
      setTimeout(() => stream.end(line.subarray(splitAt)), 10);
    });
    assert.equal(reply.status, 200);
    assert.deepEqual(reply.frames.at(-1).result, { greeting: "héllo 🚀 世界" });
  });
});

test("an expired deadline does not invoke job.run", async () => {
  let invoked = 0;
  const jobs = [
    {
      contract: contractOf("late"),
      run: () => {
        invoked += 1;
        return { ok: true };
      },
    },
  ];
  await withWorker({ jobs }, async (url, worker) => {
    const expired = new Date(Date.now() - 5000).toISOString();
    const reply = await exchange(url, "POST", "/bifrost/v1/steps:execute", {
      body: attempt({ jobName: "late", deadlineUtc: expired }),
    });
    assert.equal(reply.status, 200);
    assert.equal(reply.frames.at(-1).outcome, "failed");
    assert.equal(reply.frames.at(-1).failureCode, "DeadlineExceededError");
    assert.equal(invoked, 0);
    assert.equal(worker.counters.expiredAttempts, 1);
  });
});

test("concurrent memo calls share one in-flight computation, clear failures, and work with a root server prefix", async () => {
  let callsToCompute = 0;
  let failFirst = true;
  const jobs = [
    {
      contract: contractOf("shared"),
      run: async (_, context) => {
        await assert.rejects(
          context.memo("once", async () => {
            callsToCompute += 1;
            if (!failFirst) return 99;
            failFirst = false;
            throw new Error("transient");
          }),
          /transient/,
        );
        const [a, b] = await Promise.all([
          context.memo("once", async () => {
            callsToCompute += 1;
            await new Promise((resolve) => setTimeout(resolve, 15));
            return 42;
          }, { schemaId: "n.v1" }),
          context.memo("once", async () => {
            callsToCompute += 1;
            return 77;
          }, { schemaId: "n.v1" }),
        ]);
        return { a, b, callsToCompute };
      },
    },
  ];
  await withServer(
    { "memos:write": (request) => [200, { value: request.value, schemaId: request.schemaId }] },
    async (serverUrl, serverCalls) => {
      await withWorker({ jobs, serverUrl, serverApiPrefix: "/" }, async (url) => {
        const reply = await exchange(url, "POST", "/bifrost/v1/steps:execute", {
          body: attempt({ jobName: "shared" }),
        });
        assert.equal(reply.status, 200);
        assert.deepEqual(reply.frames.at(-1).result, { a: 42, b: 42, callsToCompute: 2 });
        assert.equal(serverCalls.length, 1);
        assert.equal(serverCalls[0].headers[":path"], "/memos:write");
      });
    },
  );
});

test("oversized execute and session requests receive HTTP 413 or refusal frames, and cyclic results emit a failure frame", async () => {
  const cyclic = {};
  cyclic.self = cyclic;
  const jobs = [
    {
      contract: contractOf("echo"),
      run: async (input) => ({ echoed: input }),
    },
    {
      contract: contractOf("cyclic"),
      run: async () => cyclic,
    },
  ];
  await withWorker({ jobs, maxInboundBytes: 512 }, async (url) => {
    const bigBody = attempt({ jobName: "echo", input: { blob: "x".repeat(2048) } });
    const execReply = await exchange(url, "POST", "/bifrost/v1/steps:execute", { body: bigBody });
    assert.equal(execReply.status, 413);

    const firstLineReply = await exchange(url, "POST", "/bifrost/v1/steps:session", { body: bigBody + "\n" });
    assert.equal(firstLineReply.status, 413);

    const smallFirst = attempt({ jobName: "echo", input: { ok: 1 } });
    const midSessionReply = await exchange(url, "POST", "/bifrost/v1/steps:session", {
      body: `${smallFirst}\n${bigBody}\n`,
    });
    assert.equal(midSessionReply.status, 200);
    assert.equal(midSessionReply.frames.length, 2);
    assert.equal(midSessionReply.frames[0].outcome, "succeeded");
    assert.equal(midSessionReply.frames[1].outcome, "failed");
    assert.equal(midSessionReply.frames[1].failureCode, "SessionCommandTooLarge");

    const cyclicReply = await exchange(url, "POST", "/bifrost/v1/steps:execute", {
      body: attempt({ jobName: "cyclic", input: {} }),
    });
    assert.equal(cyclicReply.status, 200);
    assert.equal(cyclicReply.frames.at(-1).outcome, "failed");
    assert.equal(cyclicReply.frames.at(-1).failureCode, "TypeError");
  });
});

test("transport key validation rejects ambiguous or non-positive settings and truncated callback streams fail", async () => {
  const keyA = Buffer.alloc(32, 1);
  const keyB = Buffer.alloc(32, 2);
  assert.throws(
    () =>
      sdk.createWorker({
        deploymentName: "bad-keys-1",
        jobs: [],
        transport: { signingKey: keyA, verificationKeys: { k2: keyB } },
      }),
    RangeError,
  );
  assert.throws(
    () =>
      sdk.createWorker({
        deploymentName: "bad-keys-2",
        jobs: [],
        transport: { signingKey: keyA, signingKeyId: "k1", verificationKeys: { k1: keyB } },
      }),
    RangeError,
  );
  assert.throws(
    () =>
      sdk.createWorker({
        deploymentName: "bad-keys-3",
        jobs: [],
        transport: { signingKey: keyA, replayWindowSeconds: 0 },
      }),
    RangeError,
  );

  const truncatingServer = createServer();
  truncatingServer.on("stream", (stream) => {
    stream.respond({ ":status": 200, "content-type": "application/json" });
    stream.write('{"partial":');
    stream.close();
  });
  const serverUrl = await new Promise((resolve) => {
    truncatingServer.listen(0, "127.0.0.1", () => {
      const addr = truncatingServer.address();
      resolve(new URL(`http://127.0.0.1:${addr.port}/`));
    });
  });
  const jobs = [
    {
      contract: contractOf("memo-trunc"),
      run: async (_, context) => context.memo("m1", () => 123),
    },
  ];
  try {
    await withWorker({ jobs, serverUrl }, async (url) => {
      const reply = await exchange(url, "POST", "/bifrost/v1/steps:execute", {
        body: attempt({ jobName: "memo-trunc" }),
      });
      assert.equal(reply.status, 200);
      assert.equal(reply.frames.at(-1).outcome, "failed");
    });
  } finally {
    await new Promise((resolve) => truncatingServer.close(resolve));
  }
});
