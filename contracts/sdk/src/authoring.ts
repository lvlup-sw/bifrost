import {
  ServiceDefinitionV4Schema,
  type ActionReferenceV1,
  type PortableDurationV1,
  type PortableExpressionV1,
  type ServiceDefinitionV4,
  type ServiceJobV4,
  type ServiceModuleReferenceV4,
  type ServicePoolV4,
  type ServiceRetryPolicyV4,
  type ServiceRoleContractV4,
  type ServiceScheduleV4,
  type ServiceSchemaShapeV4,
  type ServiceSchemaV4,
  type ServiceVersionedKeyV4,
  type ServiceWorkflowV4,
  type WorkflowChildCallV4,
  type WorkflowCompensationV4,
  type WorkflowMigrationV4,
  type WorkflowRouteKindV4,
  type WorkflowRouteV4,
  type WorkflowStepV4,
} from "@lvlup-sw/bifrost-contracts/platform";
import { canonicalProgram, type CanonicalProgram, type CanonicalValue } from "./canonical.js";
import { AuthoringError, toExpression, type Operand } from "./expressions.js";

/** The settings that every kind of step can carry. A sleep has no timeout. */
export interface StepSettings {
  /** The bounded retry policy of one visit. */
  readonly retry?: ServiceRetryPolicyV4;

  /** The longest time that one visit can take. */
  readonly timeout?: PortableDurationV1;

  /** The named compensation of the step. */
  readonly compensation?: WorkflowCompensationV4;

  /** The ontology action that the step performs. */
  readonly action?: ActionReferenceV1;

  /** The identifier of the step context. */
  readonly context?: string;

  /** The identifier that diagnostics use for the step. */
  readonly diagnostic?: string;
}

/** Where a path goes next: a step key, or a label with an optional step key. No target ends the path. */
export type Destination = string | { readonly target?: string; readonly label?: string };

/** Where an outcome goes, and the reducer that folds the outcome into the state. */
export type Outcome =
  | string
  | { readonly target?: string; readonly label?: string; readonly reduce?: Operand };

/** A step of a workflow, as the format 4 contract defines it. */
export type WorkflowStep = WorkflowStepV4;

/** A program: its format 4 document, its canonical bytes and its digest. */
export interface ServiceProgram extends CanonicalProgram {
  /** The document, frozen. */
  readonly document: ServiceDefinitionV4;
}

/** An object type whose members that may be `undefined` become optional members that are never `undefined`. */
type Present<T> = { [K in keyof T as undefined extends T[K] ? never : K]: T[K] } & {
  [K in keyof T as undefined extends T[K] ? K : never]?: Exclude<T[K], undefined>;
};

/** Copies the members whose value is not `undefined`, so that an absent member stays absent. */
function present<T extends object>(members: T): Present<T> {
  return Object.fromEntries(
    Object.entries(members).filter(([, value]) => value !== undefined),
  ) as Present<T>;
}

/** Compares two strings by their UTF-16 code units, the order of RFC 8785. */
function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

/** Compares two versioned keys by name, then by version. */
function compareKeys(left: ServiceVersionedKeyV4, right: ServiceVersionedKeyV4): number {
  return compareText(left.name, right.name) || left.version - right.version;
}

/** Sorts a set by its identity, and refuses two members with the same identity. */
function sortedSet<T>(items: readonly T[], identity: (item: T) => string, what: string): T[] {
  const sorted = [...items].sort((left, right) => compareText(identity(left), identity(right)));
  sorted.forEach((item, index) => {
    const previous = sorted[index - 1];
    if (previous !== undefined && identity(previous) === identity(item)) {
      throw new AuthoringError(`${what} ${identity(item)} is declared twice`);
    }
  });
  return sorted;
}

/** Sorts a set of versioned keys, and refuses a key that is declared twice. */
function sortedByKey<T extends { readonly key: ServiceVersionedKeyV4 }>(
  items: readonly T[],
  what: string,
): T[] {
  const sorted = [...items].sort((left, right) => compareKeys(left.key, right.key));
  sorted.forEach((item, index) => {
    const previous = sorted[index - 1];
    if (previous !== undefined && compareKeys(previous.key, item.key) === 0) {
      throw new AuthoringError(
        `${what} ${item.key.name} version ${item.key.version} is declared twice`,
      );
    }
  });
  return sorted;
}

/** Sorts a set of strings, and refuses a string that is listed twice. */
function sortedNames(names: readonly string[], what: string): string[] {
  return sortedSet(names, (name) => name, what);
}

/** Gives one route. A default label names the route kind. */
function route(kind: WorkflowRouteKindV4, label: string, destination: Outcome): WorkflowRouteV4 {
  if (typeof destination === "string") {
    return { kind, label, target: destination };
  }
  const reduce =
    "reduce" in destination && destination.reduce !== undefined
      ? toExpression(destination.reduce)
      : undefined;
  return present({
    kind,
    label: destination.label ?? label,
    target: destination.target,
    expression: reduce,
  });
}

/** Gives the routes of the outcomes that are declared, in the given order. */
function routes(
  entries: ReadonlyArray<readonly [WorkflowRouteKindV4, string, Outcome | undefined]>,
): WorkflowRouteV4[] {
  return entries.flatMap(([kind, label, destination]) =>
    destination === undefined ? [] : [route(kind, label, destination)],
  );
}

/** Gives the declared settings of a step. */
function settingsOf(settings: StepSettings): StepSettings {
  return present({
    retry: settings.retry,
    timeout: settings.timeout,
    compensation: settings.compensation,
    action: settings.action,
    context: settings.context,
    diagnostic: settings.diagnostic,
  });
}

/** Applies a local state change. The expression reads `state` and gives the new state. */
export function step(
  key: string,
  options: StepSettings & { readonly expression: Operand; readonly then?: Destination },
): WorkflowStep {
  return present({
    kind: "Step" as const,
    key,
    routes: routes([["Next", "next", options.then]]),
    expression: toExpression(options.expression),
    ...settingsOf(options),
  });
}

/** The options of a job dispatch. Each expression reads `state`. */
export interface DispatchOptions extends StepSettings {
  /** The job to dispatch. */
  readonly job: ServiceVersionedKeyV4;

  /** The request. It gives the job input. */
  readonly request?: Operand;

  /** The operation key. It gives a string. */
  readonly operation?: Operand;

  /** The deadline. It gives an instant. */
  readonly deadline?: Operand;

  /** The successful outcome. Its reducer reads `state` and `result`. */
  readonly then?: Outcome;

  /** The failed outcome. Its reducer reads `state` and `failure`. */
  readonly ifFailed?: Outcome;

  /** The cancelled outcome. Its reducer reads `state` and `cancellation`. */
  readonly ifCancelled?: Outcome;

  /** The superseded outcome. Its reducer reads `state` and `supersession`. */
  readonly ifSuperseded?: Outcome;

  /** The outcome that needs review. Its reducer reads `state` and `review`. */
  readonly ifReviewRequired?: Outcome;
}

/** Gives an expression when the operand is present. */
function optionalExpression(operand: Operand | undefined): PortableExpressionV1 | undefined {
  return operand === undefined ? undefined : toExpression(operand);
}

/** Dispatches a typed job and waits for its outcome. */
export function dispatch(key: string, options: DispatchOptions): WorkflowStep {
  return present({
    kind: "Dispatch" as const,
    key,
    routes: routes([
      ["Success", "success", options.then],
      ["Failure", "failure", options.ifFailed],
      ["Cancelled", "cancelled", options.ifCancelled],
      ["Superseded", "superseded", options.ifSuperseded],
      ["ReviewRequired", "review", options.ifReviewRequired],
    ]),
    dispatch: present({
      job: options.job,
      request: optionalExpression(options.request),
      operation: optionalExpression(options.operation),
      deadline: optionalExpression(options.deadline),
    }),
    ...settingsOf(options),
  });
}

/** One case of a branch. Its guard reads `state` and gives a Boolean. */
export interface BranchCase {
  /** The label of the case. It is required, because cases are told apart by it. */
  readonly label: string;

  /** The guard. */
  readonly when: Operand;

  /** The step that the case goes to. No target ends the path. */
  readonly target?: string;
}

/** Routes by ordered case guards and a fallback. */
export function branch(
  key: string,
  options: StepSettings & {
    readonly cases: readonly BranchCase[];
    readonly otherwise: Destination;
  },
): WorkflowStep {
  if (options.cases.length === 0) {
    throw new AuthoringError(`branch ${key} needs at least one case`);
  }
  const cases = options.cases.map((entry) =>
    present({
      kind: "Case" as const,
      label: entry.label,
      target: entry.target,
      expression: toExpression(entry.when),
    }),
  );
  return present({
    kind: "Branch" as const,
    key,
    routes: [...cases, route("Otherwise", "otherwise", options.otherwise)],
    ...settingsOf(options),
  });
}

/** Starts one arm for each target step. The label of an arm is its target. */
export function fork(
  key: string,
  options: StepSettings & { readonly arms: readonly string[] },
): WorkflowStep {
  if (options.arms.length === 0) {
    throw new AuthoringError(`fork ${key} needs at least one arm`);
  }
  return present({
    kind: "Fork" as const,
    key,
    routes: options.arms.map((target) => route("Next", target, target)),
    ...settingsOf(options),
  });
}

/** Waits for its declared arrivals. The merge reads `state` and `arms` and gives the new state. */
export function join(
  key: string,
  options: StepSettings & {
    readonly sources: readonly string[];
    readonly merge?: Operand;
    readonly then?: Destination;
  },
): WorkflowStep {
  return present({
    kind: "Join" as const,
    key,
    routes: routes([["Next", "next", options.then]]),
    joinSources: sortedNames(options.sources, `join ${key} source`),
    merge: optionalExpression(options.merge),
    ...settingsOf(options),
  });
}

/** The options of a bounded loop. The guard reads `state` and gives a Boolean. */
export interface LoopOptions extends StepSettings {
  /** The largest number of iterations. */
  readonly maxIterations: number;

  /** The body of the loop, taken while the guard is true. */
  readonly iterate: { readonly when: Operand; readonly target: string; readonly label?: string };

  /** Where the loop goes when the guard is false. */
  readonly exitTo: Destination;
}

/** A bounded iteration and its exit. */
export function loop(key: string, options: LoopOptions): WorkflowStep {
  const body = options.iterate;
  return present({
    kind: "Loop" as const,
    key,
    routes: [
      {
        kind: "Iterate" as const,
        label: body.label ?? "iterate",
        target: body.target,
        expression: toExpression(body.when),
      },
      route("Exit", "exit", options.exitTo),
    ],
    maxIterations: options.maxIterations,
    ...settingsOf(options),
  });
}

/** Waits for an authorized decision. A timeout takes the rejected path. */
export function approval(
  key: string,
  options: StepSettings & {
    readonly grant: string;
    readonly ifApproved: Destination;
    readonly ifRejectedOrTimedOut: Destination;
  },
): WorkflowStep {
  return present({
    kind: "Approval" as const,
    key,
    routes: [
      route("Approved", "approved", options.ifApproved),
      route("Rejected", "rejected", options.ifRejectedOrTimedOut),
    ],
    approvalGrant: options.grant,
    ...settingsOf(options),
  });
}

/** Calls one child workflow. The input reads `state`, and the completion reads `state` and `child`. */
export function singleChild(options: {
  readonly workflow: ServiceVersionedKeyV4;
  readonly input: Operand;
  readonly completion: Operand;
}): WorkflowChildCallV4 {
  return {
    kind: "Single",
    workflow: options.workflow,
    input: toExpression(options.input),
    completion: toExpression(options.completion),
  };
}

/**
 * Calls a bounded set of child workflows and continues with the first eligible child
 * outcome. The selection reads `state`, and the completion reads `state` and `child`.
 */
export function firstChild(options: {
  readonly workflow: ServiceVersionedKeyV4;
  readonly maxOutstanding: number;
  readonly select: Operand;
  readonly completion: Operand;
}): WorkflowChildCallV4 {
  return {
    kind: "FirstChild",
    workflow: options.workflow,
    maxOutstanding: options.maxOutstanding,
    select: toExpression(options.select),
    completion: toExpression(options.completion),
  };
}

/** Runs a child workflow, or a bounded set of them. */
export function subworkflow(
  key: string,
  options: StepSettings & { readonly call: WorkflowChildCallV4; readonly then?: Destination },
): WorkflowStep {
  return present({
    kind: "Subworkflow" as const,
    key,
    routes: routes([["Next", "next", options.then]]),
    subworkflow: options.call,
    ...settingsOf(options),
  });
}

/**
 * Completes the workflow. The emission reads `state` and `receipt` and gives the message
 * in the pinned schema `messageSchema`.
 */
export function end(
  key: string,
  options: StepSettings & {
    readonly emit?: {
      readonly projection: Operand;
      readonly messageSchema: string;
      readonly messageVersion: number;
    };
  } = {},
): WorkflowStep {
  const emission = options.emit;
  return present({
    kind: "End" as const,
    key,
    emit:
      emission === undefined
        ? undefined
        : {
            projection: toExpression(emission.projection),
            messageSchema: emission.messageSchema,
            messageVersion: emission.messageVersion,
          },
    ...settingsOf(options),
  });
}

/**
 * Waits until a duration passes or until a target instant is reached.
 * A fixed sleep is `durationValue(seconds(n))`.
 */
export function sleep(
  key: string,
  options: Omit<StepSettings, "timeout"> &
    (
      | { readonly duration: PortableExpressionV1; readonly until?: undefined }
      | { readonly until: PortableExpressionV1; readonly duration?: undefined }
    ) & {
      readonly then?: Destination;
    },
): WorkflowStep {
  const { timeout: _timeout, ...settings } = settingsOf(options);
  return present({
    kind: "Sleep" as const,
    key,
    routes: routes([["Next", "next", options.then]]),
    duration: options.duration,
    until: options.until,
    ...settings,
  });
}

/** The options of a signal wait. */
export interface SignalOptions extends StepSettings {
  /** The name of the signal. */
  readonly name: string;

  /** The pinned schema of the payload. */
  readonly payloadSchema: string;

  /** The path when the signal arrives. Its reducer reads `state` and `payload`. */
  readonly ifSignaled: Outcome;

  /** The path when the timeout passes first. Its reducer reads `state`. */
  readonly ifTimedOut?: Outcome;
}

/** Waits for a named external signal, or until the timeout passes. */
export function signal(key: string, options: SignalOptions): WorkflowStep {
  return present({
    kind: "Signal" as const,
    key,
    routes: routes([
      ["Signaled", "signaled", options.ifSignaled],
      ["TimedOut", "timed-out", options.ifTimedOut],
    ]),
    signal: { signalName: options.name, payloadSchema: options.payloadSchema },
    ...settingsOf(options),
  });
}

/** The options of a workflow. */
export interface WorkflowOptions {
  /** The name of the workflow. */
  readonly name: string;

  /** The explicit version of the workflow. */
  readonly version: number;

  /** The pinned schema of the state. */
  readonly stateSchema: string;

  /** The first step. It is required, because the host does not guess it. */
  readonly entry: string;

  /** The steps, in the order of the document. */
  readonly steps: readonly WorkflowStep[];

  /** The run migrations that the workflow accepts. */
  readonly migrations?: readonly WorkflowMigrationV4[];
}

/** Gives the step keys that the routes and arrivals of one step name. */
function namedTargets(item: WorkflowStep): string[] {
  const targets =
    "routes" in item
      ? item.routes.flatMap((entry) => (entry.target === undefined ? [] : [entry.target]))
      : [];
  return item.kind === "Join" ? [...targets, ...item.joinSources] : targets;
}

/**
 * Defines a versioned workflow. It refuses a repeated step key, and an entry, a route
 * target, a join source or a migration target that names no step.
 */
export function defineWorkflow(options: WorkflowOptions): ServiceWorkflowV4 {
  const keys = new Set<string>();
  for (const item of options.steps) {
    if (keys.has(item.key)) {
      throw new AuthoringError(`workflow ${options.name} declares step ${item.key} twice`);
    }
    keys.add(item.key);
  }
  const named = [
    options.entry,
    ...options.steps.flatMap(namedTargets),
    ...(options.migrations ?? []).map((migration) => migration.target),
  ];
  const missing = named.find((target) => !keys.has(target));
  if (missing !== undefined) {
    throw new AuthoringError(
      `workflow ${options.name} names step ${missing}, which it does not declare`,
    );
  }
  return present({
    key: { name: options.name, version: options.version },
    stateSchema: options.stateSchema,
    entry: options.entry,
    steps: [...options.steps],
    migrations: options.migrations === undefined ? undefined : [...options.migrations],
  });
}

/** Sorts the `required` lists of a shape and of every nested shape. */
function sortShape(shape: ServiceSchemaShapeV4): ServiceSchemaShapeV4 {
  switch (shape.type) {
    case "object":
      return present({
        ...shape,
        properties: Object.fromEntries(
          Object.entries(shape.properties).map(([name, member]) => [name, sortShape(member)]),
        ),
        required:
          shape.required === undefined ? undefined : sortedNames(shape.required, "required member"),
      });
    case "array":
      return { ...shape, items: sortShape(shape.items) };
    case "string":
    case "integer":
    case "number":
    case "boolean":
      return shape;
    default:
      return unhandledShape(shape);
  }
}

/** Fails the build when the closed set of shapes gains a member that `sortShape` does not handle. */
function unhandledShape(shape: never): never {
  throw new AuthoringError(`unhandled schema shape ${JSON.stringify(shape)}`);
}

/** Pins a schema. The digest is the SHA-256 of the RFC 8785 bytes of the shape. */
export function schema(id: string, shape: ServiceSchemaShapeV4): ServiceSchemaV4 {
  const sorted = sortShape(shape);
  return { id, digest: canonicalProgram(sorted as CanonicalValue).digest, shape: sorted };
}

/** The options of a service. Each list is a set: the program sorts it, and refuses a repeated member. */
export interface ServiceOptions {
  /** The key of the service. */
  readonly serviceKey: string;

  /** The pinned schemas. Make each one with `schema`. */
  readonly schemas?: readonly ServiceSchemaV4[];

  /** The pools. */
  readonly pools?: readonly ServicePoolV4[];

  /** The jobs. */
  readonly jobs?: readonly ServiceJobV4[];

  /** The workflows. Make each one with `defineWorkflow`. */
  readonly workflows?: readonly ServiceWorkflowV4[];

  /** The schedules. */
  readonly schedules?: readonly ServiceScheduleV4[];

  /** The capabilities that a host needs. */
  readonly requiredCapabilities?: readonly string[];

  /** The role contracts. */
  readonly roleContracts?: readonly ServiceRoleContractV4[];

  /** The imported modules. */
  readonly imports?: readonly ServiceModuleReferenceV4[];
}

/** Sorts the set members of one job. */
function sortJob(job: ServiceJobV4): ServiceJobV4 {
  const dependencies = job.operationDependencies;
  return present({
    ...job,
    operationDependencies:
      dependencies === undefined ? undefined : sortedNames(dependencies, "operation dependency"),
  });
}

/** Freezes a value and every value in it. */
function deepFreeze<T>(value: T): T {
  if (value !== null && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    Object.values(value).forEach(deepFreeze);
  }
  return value;
}

/**
 * Defines a format 4 service and gives its program. It sorts each set, checks the
 * document against the contract validator, and gives the canonical bytes and digest.
 */
export function defineService(options: ServiceOptions): ServiceProgram {
  const document: ServiceDefinitionV4 = {
    serviceKey: options.serviceKey,
    formatVersion: 4,
    schemas: sortedSet(options.schemas ?? [], (item) => item.id, "schema"),
    pools: sortedSet(options.pools ?? [], (item) => item.key, "pool"),
    jobs: sortedByKey((options.jobs ?? []).map(sortJob), "job"),
    workflows: sortedByKey(options.workflows ?? [], "workflow"),
    schedules: sortedSet(options.schedules ?? [], (item) => item.key, "schedule"),
    requiredCapabilities: sortedNames(options.requiredCapabilities ?? [], "capability"),
    roleContracts: sortedSet(
      (options.roleContracts ?? []).map((entry) => ({
        ...entry,
        requiredCapabilities: sortedNames(entry.requiredCapabilities, "capability"),
      })),
      (item) => item.role,
      "role contract",
    ),
    imports: sortedByKey(options.imports ?? [], "import"),
  };
  const checked = ServiceDefinitionV4Schema.safeParse(document);
  if (!checked.success) {
    const issues = checked.error.issues.map(
      (issue) => `/${issue.path.join("/")}: ${issue.message}`,
    );
    throw new AuthoringError(
      `the service ${options.serviceKey} is not a valid format 4 document:\n${issues.join("\n")}`,
    );
  }
  const program = canonicalProgram(document as CanonicalValue);
  return {
    document: deepFreeze(structuredClone(document)),
    text: program.text,
    bytes: program.bytes,
    digest: program.digest,
  };
}
