// A process that tests/Bifrost.Server.Tests starts to run the SDK against a real server.
//
//   node host.mjs worker '<options>'   serves a worker and writes one JSON event per line
//   node host.mjs client '<command>'   runs one client call and writes its result as one JSON line
//   node host.mjs author '<command>'   authors the invoice program, publishes and activates it, then exits
//
// The worker writes {"event":"listening","url":...} first. It stops when its standard input closes.
import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import * as sdk from "../../dist/index.js";

const cases = JSON.parse(await readFile(new URL("./worker-protocol/cases.json", import.meta.url), "utf8"));

/** The contract of a job whose schema digests are the SHA-256 of `<seed>/request` and `<seed>/result`. */
export const contractOf = (jobName, seed = jobName) => ({
  jobName,
  jobVersion: 1,
  requestSchemaId: `${jobName}.request`,
  requestSchemaDigest: createHash("sha256").update(`${seed}/request`).digest("hex"),
  resultSchemaId: `${jobName}.result`,
  resultSchemaDigest: createHash("sha256").update(`${seed}/result`).digest("hex"),
});

/** The four jobs of the handler-protocol cases. */
export const caseJobs = () => {
  const run = {
    echo: (input) => input,
    fail: () => {
      throw new Error("The case job fails.");
    },
    yield: (_, context) => context.yieldUntil(new Date("2100-01-01T00:00:00Z"), "later"),
    memo: async (_, context) => ({ value: await context.memo("sub", () => "computed") }),
  };
  return cases.contracts.map((contract) => ({ contract, run: run[contract.jobName] }));
};

/** Writes one event line. */
const emit = (event) => process.stdout.write(JSON.stringify(event) + "\n");

/** Waits until the signal aborts, and reports the reason. */
const held = (context) =>
  new Promise((_, reject) => {
    context.signal.addEventListener(
      "abort",
      () => {
        emit({ event: "aborted", attempt: context.attempt, reason: context.signal.reason?.name, at: new Date().toISOString() });
        reject(context.signal.reason);
      },
      { once: true },
    );
  });

/** The context of the attempt before, which the `stale-heartbeat` behaviour keeps. */
let lastContext;

/**
 * The behaviours of the `ship` job, which a C# coordinator routes to this worker by its contract. The option
 * `contract` replaces the contract of the job, so that the worker can state the contract that a published program pins.
 */
const shipBehaviours = {
  echo: (input) => input,
  bump: (input) => ({ ...input, count: input.count + 100 }),
  "stale-heartbeat": (input, context) => {
    if (lastContext !== undefined) {
      try {
        lastContext.heartbeat("stale");
        emit({ event: "stale", outcome: "sent" });
      } catch (error) {
        emit({ event: "stale", outcome: error.name });
      }
    }
    lastContext = context;
    return input;
  },
  "memo-effect": async (input, context) => {
    const charge = await context.memo("charge-id", () => {
      emit({ event: "memo-computed", attempt: context.attempt });
      return randomUUID();
    });
    const receipt = await context.effect("notify", "mail", { charge }, () => {
      emit({ event: "effect-performed", attempt: context.attempt });
      return { receipt: randomUUID() };
    });
    emit({ event: "values", attempt: context.attempt, charge, receipt });
    if (context.attempt === 1) {
      throw new Error("A transient failure after the memo and the effect.");
    }
    return { charge, receipt };
  },
  "effect-uncertain": async (input, context) => {
    try {
      return await context.effect("notify", "mail", { order: 1 }, () => {
        emit({ event: "effect-performed", attempt: context.attempt });
        throw new Error("The mail service did not answer.");
      });
    } catch (error) {
      emit({ event: "failed", attempt: context.attempt, name: error.name, message: error.message });
      throw error;
    }
  },
  hold: async (input, context) => held(context),
  "hold-ignore": async (input, context) => {
    void held(context).catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 3000));
    emit({ event: "late-finish", attempt: context.attempt, at: new Date().toISOString() });
    return input;
  },
};

/** Holds attempt 1 of the payment of a `crash` invoice until its stream is closed. */
const payHeld = new Set();

/**
 * The payment of the invoice acceptance test. The payment provider is an effect. The provider of a `lost` invoice
 * gets the request but sends no reply, so the effect is uncertain. The first attempt of a `crash` invoice pays and
 * then waits until its server stops; the next attempt gets the recorded receipt and calls the provider no more.
 */
const payInvoice = async (input, context) => {
  emit({ event: "pay-attempt", id: input.id, attempt: context.attempt });
  const receipt = await context.effect("charge", "payments", { id: input.id, amount: input.amount }, () => {
    emit({ event: "provider-call", id: input.id, attempt: context.attempt });
    if (input.id.includes("lost")) {
      throw new Error("The payment provider sent no reply.");
    }
    return { receipt: `r-${input.id}-${context.attempt}` };
  });
  if (input.id.includes("crash") && !payHeld.has(input.id)) {
    payHeld.add(input.id);
    emit({ event: "pay-held", id: input.id, attempt: context.attempt });
    await held(context);
  }
  emit({ event: "paid", id: input.id, attempt: context.attempt, receipt: receipt.receipt });
  return { ...input, status: "paid", receipt: receipt.receipt };
};

shipBehaviours["invoice-pay"] = payInvoice;

/** The schema of the invoice state of the TypeScript author. */
const invoiceShape = {
  type: "object",
  closed: true,
  required: ["id", "amount", "status", "receipt"],
  properties: {
    id: { type: "string" },
    amount: { type: "integer", minimum: 0, maximum: 1000000 },
    status: { type: "string" },
    receipt: { type: "string" },
  },
};

/** The payment step of both versions. A payment whose effect is uncertain holds the run for review. */
const payStep = () =>
  sdk.dispatch("pay", {
    job: { name: "pay", version: 1 },
    request: sdk.state(),
    operation: sdk.text("pay-", sdk.state("id")),
    deadline: sdk.instantValue(sdk.instant("9000-01-01T00:00:00.000Z")),
    then: {
      target: "done",
      reduce: sdk.update(sdk.state(), sdk.assign("status", sdk.read("result", "status")), sdk.assign("receipt", sdk.read("result", "receipt"))),
    },
    ifFailed: { target: "reject", reduce: sdk.update(sdk.state(), sdk.assign("status", "failed")) },
    ifCancelled: {},
    ifSuperseded: {},
    ifReviewRequired: { reduce: sdk.update(sdk.state(), sdk.assign("status", "held")) },
  });

/** The last two steps of both versions. */
const closingSteps = () => [
  sdk.step("done", { expression: sdk.update(sdk.state(), sdk.assign("status", sdk.text("closed-", sdk.state("status")))), then: {} }),
  sdk.step("reject", { expression: sdk.update(sdk.state(), sdk.assign("status", "rejected")), then: {} }),
];

/**
 * The invoice service of the TypeScript author. Version 1 submits, asks for an approval with a long timeout and pays.
 * Version 2 pays a small invoice at once and asks for an approval of a large one, with a timeout of one second. The
 * program of `version: 2` replaces the workflow of version 1, so a run of version 1 can only go on with its pinned program.
 */
export const invoiceProgram = (version) => {
  const first = sdk.defineWorkflow({
    name: "invoice",
    version: 1,
    stateSchema: "invoice.v1",
    entry: "submit",
    steps: [
      sdk.step("submit", { expression: sdk.update(sdk.state(), sdk.assign("status", "submitted")), then: "ask" }),
      sdk.approval("ask", { grant: "invoices.approve", ifApproved: "pay", ifRejectedOrTimedOut: "reject", timeout: sdk.seconds(600) }),
      payStep(),
      ...closingSteps(),
    ],
  });
  const second = sdk.defineWorkflow({
    name: "invoice",
    version: 2,
    stateSchema: "invoice.v1",
    entry: "submit",
    steps: [
      sdk.step("submit", { expression: sdk.update(sdk.state(), sdk.assign("status", "submitted-v2")), then: "decide" }),
      sdk.branch("decide", { cases: [{ label: "small", when: sdk.lessThanOrEqual(sdk.state("amount"), 100), target: "pay" }], otherwise: "ask" }),
      sdk.approval("ask", { grant: "invoices.approve", ifApproved: "pay", ifRejectedOrTimedOut: "reject", timeout: sdk.seconds(1) }),
      payStep(),
      ...closingSteps(),
    ],
  });
  return sdk.defineService({
    serviceKey: "invoices",
    schemas: [sdk.schema("invoice.v1", invoiceShape)],
    pools: [{ key: "payments", ordering: "FirstInFirstOut", capacity: 8, perTenantConcurrency: 8, minimumCapacity: 1, maximumCapacity: 8 }],
    jobs: [{ key: { name: "pay", version: 1 }, pool: "payments", inputSchema: "invoice.v1", resultSchema: "invoice.v1", recovery: "Idempotent", handler: "pay" }],
    workflows: version === 1 ? [first] : [second],
  });
};

/** Authors the invoice program, publishes and activates it, writes the result and exits. */
const runAuthor = async (command) => {
  const program = invoiceProgram(command.version);
  const client = new sdk.BifrostClient({ url: command.url, bearerToken: command.bearerToken });
  try {
    const published = await client.publishProgram(program);
    const activated = await client.activateProgram({
      serviceSchema: "invoices",
      serviceKey: "invoices",
      digest: program.digest,
      ...(command.expectedActivationId ? { expectedActivationId: command.expectedActivationId } : {}),
    });
    emit({ ok: { digest: program.digest, document: program.text, disposition: published.disposition, activationId: activated.activationId } });
  } catch (error) {
    emit({ error: { name: error.name, status: error.status, message: error.message } });
    process.exitCode = 1;
  } finally {
    client.close();
  }
};

async function startFetchWorker(options) {
  const {createServer} = await import("node:http");
  const {testHandler} = await import("./fetch.mjs");
  const handler = testHandler(options.contract ? {
    tenant: options.tenant,
    jobs: [{ contract: options.contract, run: ({ count }) => ({ count: count + 1, tags: [] }) }],
  } : {});
  const server = createServer(async (incoming,outgoing) => {
    const body = [];
    for await (const part of incoming) body.push(part);
    const request = new Request("http://localhost"+incoming.url, {
      method:incoming.method, headers:incoming.headers,
      ...(body.length > 0 ? {body:Buffer.concat(body)} : {}),
    });
    const result = await handler.fetch(request);
    outgoing.writeHead(result.status,Object.fromEntries(result.headers));
    if (result.body) {
      for await (const chunk of result.body) outgoing.write(chunk);
    }
    outgoing.end();
  });
  await new Promise(resolve=>server.listen(0,"127.0.0.1",resolve));
  emit({event:"listening", url:"http://127.0.0.1:"+server.address().port+"/"});
  process.stdin.resume();
  process.stdin.on("end",()=>server.close(()=>process.exit(0)));
}

/** Starts a worker from its options. */
const startWorker = async (options) => {
  const behaviour = shipBehaviours[options.behaviour ?? "echo"];
  const jobs =
    options.jobs === "cases"
      ? caseJobs()
      : [
          {
            contract: options.contract ?? contractOf("ship"),
            run: async (input, context) => {
              emit({ event: "attempt", attempt: context.attempt, at: new Date().toISOString(), deadline: context.deadline.toISOString(), counters: worker.counters });
              try {
                return await behaviour(input, context);
              } catch (error) {
                emit({ event: "error", attempt: context.attempt, name: error?.name, message: error?.message });
                throw error;
              }
            },
          },
        ];
  if (options.fetch) return startFetchWorker(options);
  const worker = sdk.createWorker({
    deploymentName: options.deploymentName ?? "ts-worker",
    jobs,
    serverUrl: options.serverUrl,
    sessions: options.sessions ?? true,
    heartbeatIntervalMs: 200,
    transport: options.signingKeyHex === undefined ? undefined : { signingKey: Buffer.from(options.signingKeyHex, "hex"), signingKeyId: options.signingKeyId },
  });
  const url = await worker.listen();
  emit({ event: "listening", url: url.href });
  if (options.register !== undefined) {
    const client = new sdk.BifrostClient({ url: options.serverUrl, tenant: options.register.tenant });
    const status = await client.registerDeployment({ baseUri: url.href, deploymentId: options.register.deploymentId });
    emit({ event: "registered", status });
    client.close();
  }
  process.stdin.resume();
  process.stdin.on("end", async () => {
    emit({ event: "closing", counters: worker.counters });
    await worker.close();
    process.exit(0);
  });
};

/** Runs one client call. */
const runClient = async (command) => {
  const client = new sdk.BifrostClient({ url: command.url, tenant: command.tenant, bearerToken: command.bearerToken });
  try {
    const call = {
      publish: async () => {
        const { samples } = await import("../samples.mjs");
        return client.publishProgram(samples()[command.program]);
      },
      activate: () => client.activateProgram(command.request),
      start: () => client.startWorkflow(command.request),
      signal: () => client.signalWorkflow(command.request),
      decide: () => client.decideApproval(command.approvalId, command.request),
      attach: () => client.attachWorkflow(command.workflowName, command.workflowVersion, command.scope),
      digest: async () => {
        const { samples } = await import("../samples.mjs");
        return { digest: samples()[command.program].digest };
      },
    }[command.op];
    emit({ ok: await call() });
  } catch (error) {
    emit({ error: { name: error.name, status: error.status, message: error.message } });
  } finally {
    client.close();
  }
};

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [mode, raw] = process.argv.slice(2);
  const options = JSON.parse(raw ?? "{}");
  if (mode === "worker") {
    await startWorker(options);
  } else if (mode === "client") {
    await runClient(options);
  } else if (mode === "author") {
    await runAuthor(options);
  } else {
    throw new Error(`Unknown mode ${mode}.`);
  }
}
