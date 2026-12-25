import * as b from "../dist/index.js";

/** The schema of the order state. */
const orderShape = {
  type: "object",
  closed: true,
  required: ["total", "count", "status"],
  properties: {
    total: { type: "string", format: "decimal" },
    count: { type: "integer", minimum: 0 },
    status: { type: "string", values: ["new", "charged", "approved", "rejected", "done"] },
    tags: { type: "array", items: { type: "string" }, maxItems: 8 },
    attempts: { type: "integer" },
    note: { type: "string", nullable: true, maxLength: 64 },
  },
};

/** The schema of a review signal. */
const reviewShape = {
  type: "object",
  closed: false,
  required: ["approved"],
  properties: { approved: { type: "boolean" }, reviewer: { type: "string" } },
};

/** The schema of the input that the pool selectors read. */
const routeShape = {
  type: "object",
  closed: false,
  required: ["tenant", "customer"],
  properties: { tenant: { type: "string" }, customer: { type: "string" } },
};

/** The schema of the terminal message. */
const messageShape = {
  type: "object",
  closed: true,
  required: ["order", "end"],
  properties: { order: orderShape, end: { type: "string" } },
};

/** The child workflow, which marks the order as done. */
const settle = () =>
  b.defineWorkflow({
    name: "settle",
    version: 1,
    stateSchema: "order.v1",
    entry: "mark",
    steps: [b.step("mark", { expression: b.update(b.state(), b.assign("status", "done")), then: "finish" }), b.end("finish")],
  });

/** The parent workflow. It uses every kind of step and every expression form. */
const fulfil = () =>
  b.defineWorkflow({
    name: "fulfil",
    version: 2,
    stateSchema: "order.v1",
    entry: "prepare",
    steps: [
      b.step("prepare", {
        expression: b.update(
          b.state(),
          b.assign("status", "new"),
          b.assign("attempts", b.add(b.state("attempts"), 1)),
          b.assign("tags", b.array("web", b.integerToString(b.lengthOf(b.state("tags"))))),
        ),
        then: "route",
        retry: { maxAttempts: 2, delay: b.milliseconds(1500) },
        timeout: b.seconds(30),
      }),
      b.branch("route", {
        cases: [
          { label: "large", when: b.greaterThan(b.state("total"), b.decimalValue("1000.5")), target: "review" },
          { label: "empty", when: b.all(b.equal(b.state("count"), 0), b.not(b.notEqual(b.state("note"), null))), target: "finish" },
          {
            label: "flagged",
            when: b.any(b.greaterThanOrEqual(b.state("attempts"), b.integerValue(2n ** 60n)), b.equal(b.constant(true), b.state("flagged"))),
            target: "review",
          },
        ],
        otherwise: "charge",
      }),
      b.approval("review", { grant: "orders.approve", ifApproved: "charge", ifRejectedOrTimedOut: "rejected", timeout: b.seconds(86400) }),
      b.dispatch("charge", {
        job: { name: "charge", version: 1 },
        request: b.object({ total: b.state("total"), reference: b.text("order-", b.integerToString(b.state("count"))) }),
        operation: b.text("charge-", b.integerToString(b.state("attempts"))),
        deadline: b.instantValue(b.instant("2027-01-01T00:00:00.000Z")),
        then: { target: "split", reduce: b.update(b.state(), b.assign("status", "charged")) },
        ifFailed: { target: "pause", reduce: b.state() },
        ifCancelled: "rejected",
        ifSuperseded: {},
        ifReviewRequired: { label: "needs-review", target: "rejected" },
        compensation: {
          key: "refund",
          dispatch: {
            job: { name: "refund", version: 1 },
            request: b.read("compensation"),
            operation: b.constant("refund-1"),
            onSuccess: b.state(),
          },
        },
        action: { domainName: "orders", objectTypeName: "Order", actionName: "charge" },
      }),
      b.fork("split", { arms: ["notify", "audit"] }),
      b.step("notify", { expression: b.state(), then: "gather" }),
      b.step("audit", { expression: b.state(), then: "gather" }),
      b.join("gather", { sources: ["notify", "audit"], merge: b.memberOf(b.elementAt(b.read("arms"), 0), "state"), then: "poll" }),
      b.loop("poll", {
        maxIterations: 5,
        iterate: { when: b.lessThan(b.state("attempts"), 3), target: "wait" },
        exitTo: "settle",
      }),
      b.sleep("wait", { duration: b.choose(b.lessThanOrEqual(b.state("attempts"), 1), b.durationValue(b.seconds(1)), b.durationValue(b.milliseconds(250))), then: "poll" }),
      b.subworkflow("settle", {
        call: b.singleChild({ workflow: { name: "settle", version: 1 }, input: b.state(), completion: b.read("child", "state") }),
        then: "finish",
      }),
      b.signal("pause", {
        name: "review",
        payloadSchema: "review.v1",
        timeout: b.seconds(3600),
        ifSignaled: {
          target: "charge",
          reduce: b.choose(b.read("payload", "approved"), b.state(), b.update(b.state(), b.assign("status", "rejected"))),
        },
        ifTimedOut: "rejected",
      }),
      b.end("rejected"),
      b.end("finish", {
        emit: { projection: b.object({ order: b.state(), end: b.read("receipt", "end") }), messageSchema: "order.message.v1", messageVersion: 1 },
      }),
    ],
  });

/** A workflow that selects the first eligible child of a bounded set. */
const race = () =>
  b.defineWorkflow({
    name: "race",
    version: 1,
    stateSchema: "order.v1",
    entry: "first",
    steps: [
      b.subworkflow("first", {
        call: b.firstChild({
          workflow: { name: "settle", version: 1 },
          maxOutstanding: 4,
          select: b.object({ starts: b.array(b.object({ key: "a", input: b.state() })), eligible: b.array("a", "b"), complete: false }),
          completion: b.read("child", "state"),
        }),
        then: "finish",
      }),
      b.end("finish"),
    ],
    migrations: [
      {
        source: { graphDigest: "0".repeat(64), workflow: { name: "race", version: 1 } },
        target: "first",
        state: b.update(b.state(), b.assign("count", b.subtract(b.state("count"), 1))),
      },
    ],
  });

/**
 * The options of the sample services. `reverse` reverses each set, which must not
 * change the program.
 */
const serviceOptions = reverse => {
  const order = items => (reverse ? [...items].reverse() : items);
  return {
    orders: {
      serviceKey: "orders",
      schemas: order([
        b.schema("order.v1", orderShape),
        b.schema("review.v1", reviewShape),
        b.schema("route.v1", routeShape),
        b.schema("order.message.v1", messageShape),
      ]),
      pools: order([
        {
          key: "main",
          ordering: "TenantRotation",
          capacity: 8,
          perTenantConcurrency: 2,
          minimumCapacity: 1,
          maximumCapacity: 8,
          routing: { inputSchema: "route.v1", tenant: b.read("input", "tenant"), fairnessKey: b.read("input", "customer") },
        },
        { key: "batch", ordering: "FirstInFirstOut", capacity: 2, perTenantConcurrency: 1, minimumCapacity: 0, maximumCapacity: 2 },
      ]),
      jobs: order([
        {
          key: { name: "charge", version: 1 },
          pool: "main",
          inputSchema: "order.v1",
          resultSchema: "order.v1",
          recovery: "Idempotent",
          handler: "orders.charge",
          operationDependencies: order(["payments", "ledger"]),
        },
        { key: { name: "refund", version: 1 }, pool: "batch", inputSchema: "order.v1", resultSchema: "order.v1", recovery: "Reconcile" },
      ]),
      workflows: order([fulfil(), settle(), race()]),
      schedules: [
        {
          key: "nightly",
          generation: 1,
          target: "Workflow",
          job: { name: "fulfil", version: 2 },
          cadence: { kind: "Cron", cron: "0 2 * * *" },
          timeZone: "Europe/Oslo",
          missed: "Coalesce",
          input: b.object({ total: "0", count: 0, status: "new" }),
        },
      ],
      requiredCapabilities: order(["portable-jobs.v1", "first-child.v1"]),
      roleContracts: order([
        { role: "Worker", schemaVersion: 1, requiredCapabilities: [] },
        { role: "Coordinator", schemaVersion: 4, requiredCapabilities: order(["portable-jobs.v1", "first-child.v1"]) },
      ]),
      imports: [{ key: { name: "billing", version: 1 }, digest: "a".repeat(64) }],
    },
    minimal: {
      serviceKey: "minimal",
      schemas: [b.schema("empty.v1", { type: "object", closed: true, properties: {} })],
      workflows: [b.defineWorkflow({ name: "noop", version: 1, stateSchema: "empty.v1", entry: "finish", steps: [b.end("finish")] })],
    },
  };
};

/** Builds each sample program. */
export function samples({ reverse = false } = {}) {
  return Object.fromEntries(Object.entries(serviceOptions(reverse)).map(([name, options]) => [name, b.defineService(options)]));
}
