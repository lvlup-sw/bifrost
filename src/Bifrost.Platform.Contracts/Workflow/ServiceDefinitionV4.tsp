import "@typespec/json-schema";
import "../family.tsp";
import "./ActionReference.tsp";
import "./PortableExpressionV1.tsp";

using JsonSchema;
using LevelUp.Bifrost.Contracts.PortableExpressions;

namespace LevelUp.Bifrost.Contracts;

/**
 * Format 4 of the executable service contract (DR-1).
 *
 * A format 4 document is a whole portable service: pools, jobs, schedules,
 * workflows, role contracts, imports and the pinned schemas. Each function
 * position holds a `PortableExpressionV1` (DR-3), so a host runs the service
 * without the author's process.
 *
 * The digest of a program is the lowercase SHA-256 of the RFC 8785 bytes of
 * the document as submitted (DR-2). The host does not sort, fill in or strip
 * a member before it hashes. A member that is absent is left out. It is never
 * `null`.
 *
 * Each member of the format 1 `ServiceDefinition` is kept, replaced by an
 * expression, or excluded by name:
 *
 * - `NormalizationVersion` is excluded. Format 4 hashes the submitted bytes,
 *   so it has no normalization.
 * - Each `BindingReference` of a function position is replaced by an
 *   expression. The position gives its inputs and result type.
 * - `JobDefinition.Handler` keeps only its identifier. Its schemas are the
 *   input and result schemas of the job.
 * - `BatchPolicy.KeySelector` stays a host identifier. It is the one function
 *   that is not an expression position.
 * - `NodeDefinition` becomes one step arm for each `NodeKind`, and
 *   `EdgeDefinition` becomes a route. `Sleep` puts its fixed or computed
 *   duration in one expression.
 * - `CadenceDefinition` becomes one cadence arm for each `CadenceKind`.
 * - `SubworkflowDefinition` becomes a single-child call or a first-child
 *   call, so the first-child selection has its own position.
 */
@family("ServiceDefinitionV4")
namespace ServiceDefinitions {
  /**
   * A portable identifier: an ASCII letter or digit, then at most 127 ASCII
   * letters, digits, periods, underscores, colons and hyphens.
   */
  @pattern("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
  scalar ServiceIdentifierV4 extends string;

  /** A lowercase hexadecimal SHA-256 digest. */
  @pattern("^[0-9a-f]{64}$")
  scalar ServiceDigestV4 extends string;

  /** A declaration name and its explicit version. */
  @extension("additionalProperties", false)
  model ServiceVersionedKeyV4 {
    name: ServiceIdentifierV4;

    @minValue(1)
    version: int32;
  }

  /** A versioned dependency on a portable service module of any format. */
  @extension("additionalProperties", false)
  model ServiceModuleReferenceV4 {
    key: ServiceVersionedKeyV4;

    /** The digest of the module, computed with the rule of its own format. */
    digest: ServiceDigestV4;
  }

  /** The independently deployed programs that consume a service. */
  enum ServiceRoleV4 {
    /** Resumes workflows and records dispatch intent. */
    Coordinator,

    /** Allocates and dispatches work. */
    Dispatcher,

    /** Runs a bound job. */
    Worker,
  }

  /** The schema version and the required capabilities of one host role. */
  @extension("additionalProperties", false)
  model ServiceRoleContractV4 {
    role: ServiceRoleV4;

    @minValue(1)
    schemaVersion: int32;

    requiredCapabilities: ServiceIdentifierV4[];
  }

  /** How a pool selects its next item. */
  enum ServicePoolOrderingV4 {
    /** Rotates eligible tenants and their ready fairness keys, then selects by exact priority in the turn. */
    TenantRotation,

    /** Selects eligible items in admission order. */
    FirstInFirstOut,

    /** Rotates eligible tenants and their ready fairness keys, then samples priority stripes in the turn. */
    TenantRotationRelaxedPriority,

    /** Selects the smallest virtual time across all eligible tenants and fairness keys. */
    PoolWidePriority,
  }

  /**
   * The routing selectors of a pool and the pinned schema of their input.
   * A pool serves jobs with different request schemas, so the selectors do
   * not read a job request directly. They read `input` in `inputSchema`.
   * Each job of the pool declares each member that a selector reads, with
   * the same type, in its own input schema. The validator reports a job that
   * does not with `BF105`.
   */
  @extension("additionalProperties", false)
  model ServicePoolRoutingV4 {
    /** The pinned schema of the `input` that both selectors read. */
    inputSchema: ServiceIdentifierV4;

    /** Pool tenant selector. Input `input`, result string. */
    tenant?: PortableExpressionV1;

    /** Pool fairness selector. Input `input`, result string. */
    fairnessKey?: PortableExpressionV1;
  }

  /** The ordering, routing selectors and capacity bounds of a pool. */
  @extension("additionalProperties", false)
  model ServicePoolV4 {
    key: ServiceIdentifierV4;
    ordering: ServicePoolOrderingV4;

    @minValue(1)
    capacity: int32;

    @minValue(1)
    perTenantConcurrency: int32;

    @minValue(0)
    minimumCapacity: int32;

    @minValue(1)
    maximumCapacity: int32;

    /** The routing selectors. Absent routes by the tenant of the call and no fairness key. */
    routing?: ServicePoolRoutingV4;
  }

  /** Whether an ambiguous attempt may be sent again. */
  enum ServiceJobRecoveryV4 {
    /** Reconciles an ambiguous outcome before another attempt. */
    Reconcile,

    /** The effect accepts repeated requests with the same effect identity. */
    Idempotent,
  }

  /** A bounded retry policy for one visit. */
  @extension("additionalProperties", false)
  model ServiceRetryPolicyV4 {
    /** The number of attempts, including the first call. */
    @minValue(1)
    @maxValue(32)
    maxAttempts: int32;

    /** The fixed pause between two calls. */
    delay: PortableDurationV1;
  }

  /** The limits that form one batch from independent producers of a job. */
  @extension("additionalProperties", false)
  model ServiceBatchPolicyV4 {
    /** The versioned host identifier of the item projection. It is not an expression position. */
    keySelector: ServiceIdentifierV4;

    @minValue(1)
    @maxValue(10000)
    maxItems: int32;

    /** The time from the oldest acceptance to eligibility. */
    maxAge: PortableDurationV1;

    /** The time kept for dispatch before the earliest member deadline. Absent keeps age-only timers. */
    flushBeforeDeadline?: PortableDurationV1;

    @minValue(1)
    maxBytes: int32;

    @minValue(1)
    @maxValue(1000)
    maxAttempts: int32;
  }

  /** A typed job, its schemas, its pool and its runtime requirements. */
  @extension("additionalProperties", false)
  model ServiceJobV4 {
    key: ServiceVersionedKeyV4;
    pool: ServiceIdentifierV4;

    /** The pinned schema of the request. */
    inputSchema: ServiceIdentifierV4;

    /** The pinned schema of the result. */
    resultSchema: ServiceIdentifierV4;

    recovery: ServiceJobRecoveryV4;

    /** The logical resource that one launch of the job charges. */
    dependency?: ServiceIdentifierV4;

    receiptRetention?: PortableDurationV1;

    /** The identifier of the worker function that runs the job. */
    handler?: ServiceIdentifierV4;

    batch?: ServiceBatchPolicyV4;

    /** The logical resources that each explicit metered operation charges. */
    operationDependencies?: ServiceIdentifierV4[];

    /** The retry policy of a durable standalone invocation. */
    standaloneRetry?: ServiceRetryPolicyV4;
  }

  /** What a schedule occurrence reaches. */
  enum ServiceScheduleTargetV4 {
    /** The occurrence dispatches one job request. */
    Job,

    /** The occurrence starts one workflow run. */
    Workflow,
  }

  /** What a scheduler does when it falls behind. */
  enum ServiceMissedOccurrencePolicyV4 {
    /** Discards missed occurrences. */
    Skip,

    /** Delivers one eligible missed occurrence. */
    Coalesce,

    /** Delivers missed occurrences up to `replayLimit`. */
    Replay,
  }

  /** A five-field cron cadence. */
  @extension("additionalProperties", false)
  model ServiceCronCadenceV4 {
    kind: "Cron";

    @minLength(1)
    cron: string;
  }

  /** A bounded deterministic spread and a minimum gap between due instants. */
  @extension("additionalProperties", false)
  model ServiceIntervalJitterV4 {
    /** The spread as a fraction of the interval, from 0 to 1. */
    fraction: PortableDecimalV1;

    minimumSpacing: PortableDurationV1;
  }

  /** A positive duration between occurrences. */
  @extension("additionalProperties", false)
  model ServiceIntervalCadenceV4 {
    kind: "Interval";
    interval: PortableDurationV1;
    jitter?: ServiceIntervalJitterV4;
  }

  /** One occurrence at an absolute instant. */
  @extension("additionalProperties", false)
  model ServiceOneShotCadenceV4 {
    kind: "OneShot";
    at: PortableInstantV1;
  }

  /** An application calendar, pinned by name, version, JSON payload and minimum spacing. */
  @extension("additionalProperties", false)
  model ServiceRegisteredCadenceV4 {
    key: ServiceVersionedKeyV4;

    /** The JSON payload as text. It is part of the program identity. */
    payloadJson: string;

    minimumSpacing: PortableDurationV1;
  }

  /** A registered, versioned application calendar. */
  @extension("additionalProperties", false)
  model ServiceCustomCadenceV4 {
    kind: "Custom";
    registration: ServiceRegisteredCadenceV4;
  }

  /** A cadence. The `kind` is a closed set: `Cron`, `Interval`, `OneShot` and `Custom`. */
  union ServiceCadenceV4 {
    cron: ServiceCronCadenceV4,
    interval: ServiceIntervalCadenceV4,
    oneShot: ServiceOneShotCadenceV4,
    custom: ServiceCustomCadenceV4,
  }

  /** A schedule of a job or a workflow, with a stable generation and a missed-occurrence policy. */
  @extension("additionalProperties", false)
  model ServiceScheduleV4 {
    key: ServiceIdentifierV4;

    @minValue(0)
    @maxValue(9007199254740991)
    generation: safeint;

    target: ServiceScheduleTargetV4;

    /** The job, or the workflow when `target` is `Workflow`. */
    job: ServiceVersionedKeyV4;

    cadence: ServiceCadenceV4;

    /** The IANA time zone. It is required, because the host does not guess it. */
    @minLength(1)
    timeZone: string;

    missed: ServiceMissedOccurrencePolicyV4;

    @minValue(1)
    replayLimit?: int32;

    /**
     * Schedule input. Input `occurrence` (`PortableOccurrenceV1`), result the
     * job input in the `inputSchema` of the job, or the workflow state in the
     * `stateSchema` of the workflow.
     */
    input?: PortableExpressionV1;
  }

  /** The meaning of a string in the closed schema profile. */
  enum ServiceStringFormatV4 {
    /** An exact decimal string. */
    Decimal: "decimal",

    /** An integer string. */
    Integer: "integer",

    /** A duration string. */
    Duration: "duration",

    /** An instant string. */
    Instant: "instant",
  }

  /** The members of an object schema, by member name. */
  model ServiceSchemaPropertiesV4 is Record<ServiceSchemaShapeV4>;

  /** An object. A closed object refuses a member that it does not declare. */
  @extension("additionalProperties", false)
  model ServiceObjectShapeV4 {
    type: "object";
    nullable?: boolean;
    properties: ServiceSchemaPropertiesV4;
    required?: string[];

    /** True when the object refuses an undeclared member. */
    closed: boolean;
  }

  /** An array with one item schema and optional size bounds. */
  @extension("additionalProperties", false)
  model ServiceArrayShapeV4 {
    type: "array";
    nullable?: boolean;
    items: ServiceSchemaShapeV4;

    @minValue(0)
    minItems?: int32;

    @minValue(0)
    maxItems?: int32;
  }

  /**
   * A string. `format` says when the string holds a decimal, an integer, a
   * duration or an instant. `values` makes the string an enum.
   */
  @extension("additionalProperties", false)
  model ServiceStringShapeV4 {
    type: "string";
    nullable?: boolean;
    format?: ServiceStringFormatV4;
    values?: string[];

    @minValue(0)
    minLength?: int32;

    @minValue(0)
    maxLength?: int32;
  }

  /** An integer that is a JSON number. */
  @extension("additionalProperties", false)
  model ServiceIntegerShapeV4 {
    type: "integer";
    nullable?: boolean;

    @minValue(-9007199254740991)
    @maxValue(9007199254740991)
    minimum?: safeint;

    @minValue(-9007199254740991)
    @maxValue(9007199254740991)
    maximum?: safeint;
  }

  /** A JSON number. The evaluator reads the token exactly and writes it back in the same form. */
  @extension("additionalProperties", false)
  model ServiceNumberShapeV4 {
    type: "number";
    nullable?: boolean;
  }

  /** A Boolean. */
  @extension("additionalProperties", false)
  model ServiceBooleanShapeV4 {
    type: "boolean";
    nullable?: boolean;
  }

  /**
   * One node of the closed schema profile: types, required, nullable, enum,
   * open or closed objects, array items and size bounds.
   */
  union ServiceSchemaShapeV4 {
    object: ServiceObjectShapeV4,
    array: ServiceArrayShapeV4,
    string: ServiceStringShapeV4,
    integer: ServiceIntegerShapeV4,
    number: ServiceNumberShapeV4,
    boolean: ServiceBooleanShapeV4,
  }

  /**
   * A pinned schema: its identifier, its shape and the digest of the shape.
   * The digest is the lowercase SHA-256 of the RFC 8785 bytes of `shape`.
   */
  @extension("additionalProperties", false)
  model ServiceSchemaV4 {
    id: ServiceIdentifierV4;
    digest: ServiceDigestV4;
    shape: ServiceSchemaShapeV4;
  }

  /** The identifier and digest of one pinned schema. */
  @extension("additionalProperties", false)
  model ServiceSchemaReferenceV4 {
    id: ServiceIdentifierV4;
    digest: ServiceDigestV4;
  }

  /**
   * A schema adapter: it moves a payload from the source schema to the target
   * schema. An adapter is published on its own, with the body
   * `SchemaAdapterPublishRequestV1`, and is keyed by the two digests.
   */
  @extension("additionalProperties", false)
  model ServiceSchemaAdapterV4 {
    source: ServiceSchemaReferenceV4;
    target: ServiceSchemaReferenceV4;

    /** Schema adapter. Input `payload` in the source schema, result the payload in the target schema. */
    expression: PortableExpressionV1;
  }

  /** The kind of a route. These are the format 1 `EdgeKind` values. */
  enum WorkflowRouteKindV4 {
    /** The next step, or one arm of a fork. */
    Next,

    /** A conditional branch case, in declaration order. Its expression is a guard. */
    Case,

    /** The branch fallback. */
    Otherwise,

    /** The bounded body of a loop. Its expression is a guard. */
    Iterate,

    /** The exit of a loop. */
    Exit,

    /** A successful job. Its reducer reads `state` and `result`. */
    Success,

    /** A failed job. Its reducer reads `state` and `failure`. */
    Failure,

    /** A cancelled job. Its reducer reads `state` and `cancellation`. */
    Cancelled,

    /** A job superseded by another generation. Its reducer reads `state` and `supersession`. */
    Superseded,

    /** A job that needs reconciliation. Its reducer reads `state` and `review`. */
    ReviewRequired,

    /** A positive authorized approval decision. */
    Approved,

    /** A negative authorized approval decision, or an approval timeout. */
    Rejected,

    /** A signal arrived. Its reducer reads `state` and `payload`. */
    Signaled,

    /** A signal wait passed its deadline. Its reducer reads `state`. */
    TimedOut,
  }

  /**
   * A labelled transition from one step. An absent `target` ends the selected
   * path, unless the route keeps a review suspended.
   *
   * The kind decides the `expression` member. `Case` and `Iterate` require a
   * guard. `Success`, `Failure`, `Cancelled`, `Superseded`, `ReviewRequired`,
   * `Signaled` and `TimedOut` allow a reducer, and an absent reducer keeps the
   * state. `Next`, `Otherwise`, `Exit`, `Approved` and `Rejected` evaluate
   * nothing, so the validator refuses an expression on them with `BF108`, and
   * refuses a `Case` or an `Iterate` without a guard with `BF108`.
   */
  @extension("additionalProperties", false)
  model WorkflowRouteV4 {
    kind: WorkflowRouteKindV4;

    @minLength(1)
    label: string;

    target?: ServiceIdentifierV4;

    /** The guard of a case or an iteration, or the reducer of an outcome. Its kind sets its inputs. */
    expression?: PortableExpressionV1;
  }

  /** A typed job dispatch. Each expression reads `state`. */
  @extension("additionalProperties", false)
  model WorkflowDispatchV4 {
    job: ServiceVersionedKeyV4;

    /** Dispatch request. Result the job input. */
    request?: PortableExpressionV1;

    /** Operation key. Result string. */
    operation?: PortableExpressionV1;

    /** Deadline. Result instant. */
    deadline?: PortableExpressionV1;
  }

  /**
   * An asynchronous compensating job dispatch. The request, operation key and
   * deadline read `state` and `compensation` (`PortableCompensationV1`).
   * The outcome reducer reads `state` and `result`.
   */
  @extension("additionalProperties", false)
  model WorkflowCompensationDispatchV4 {
    job: ServiceVersionedKeyV4;

    /** Compensation request. Result the job input. */
    request?: PortableExpressionV1;

    /** Compensation operation key. Result string. */
    operation?: PortableExpressionV1;

    /** Compensation deadline. Result instant. */
    deadline?: PortableExpressionV1;

    /** Outcome reducer of the compensating job. Inputs `state` and `result`, in the `resultSchema` of the job, result state. */
    onSuccess?: PortableExpressionV1;

    retry?: ServiceRetryPolicyV4;
  }

  /** A named compensation of one step, scoped to the service, workflow version and step. */
  @extension("additionalProperties", false)
  model WorkflowCompensationV4 {
    key: ServiceIdentifierV4;

    /** Compensation reducer. Inputs `state` and `compensation` (`PortableCompensationV1`), result state. */
    expression?: PortableExpressionV1;

    dispatch?: WorkflowCompensationDispatchV4;
    inverseAction?: ActionReferenceV1;
  }

  /** The projection, the message schema and the message contract version of a terminal message. */
  @extension("additionalProperties", false)
  model WorkflowEmissionV4 {
    /**
     * Terminal emission. Inputs `state` and `receipt` (`PortableReceiptV1`),
     * result the message in `messageSchema`.
     */
    `projection`: PortableExpressionV1;

    /** The pinned schema of the message. */
    messageSchema: ServiceIdentifierV4;

    @minValue(1)
    messageVersion: int32;
  }

  /** A named external signal and the pinned schema of its payload. */
  @extension("additionalProperties", false)
  model WorkflowSignalDefinitionV4 {
    signalName: ServiceIdentifierV4;
    payloadSchema: ServiceIdentifierV4;
  }

  /** A call of one child workflow. */
  @extension("additionalProperties", false)
  model WorkflowSingleChildV4 {
    kind: "Single";
    workflow: ServiceVersionedKeyV4;

    /** Subworkflow input. Input `state`, result the child state. */
    input: PortableExpressionV1;

    /**
     * Subworkflow completion. Inputs `state` and `child`
     * (`PortableChildCompletionV1` without `key`, with `state` in the child
     * state schema), result state.
     */
    completion: PortableExpressionV1;
  }

  /**
   * A bounded set of child workflows. The parent continues with the first
   * eligible committed child outcome.
   */
  @extension("additionalProperties", false)
  model WorkflowFirstChildV4 {
    kind: "FirstChild";
    workflow: ServiceVersionedKeyV4;

    /** The largest number of live children. */
    @minValue(1)
    @maxValue(128)
    maxOutstanding: int32;

    /**
     * First-child selection. Input `state`, result `PortableChildSelectionV1`:
     * the new starts, with each `input` in the child state schema, the
     * eligible keys and the completion flag.
     */
    select: PortableExpressionV1;

    /**
     * Subworkflow completion. Inputs `state` and `child`, the first eligible
     * completion (`PortableChildCompletionV1` with `key`, with `state` in the
     * child state schema), result state.
     */
    completion: PortableExpressionV1;
  }

  /** A child workflow call. The `kind` is `Single` or `FirstChild`. */
  union WorkflowChildCallV4 {
    single: WorkflowSingleChildV4,
    firstChild: WorkflowFirstChildV4,
  }

  /** Applies a local state change. */
  @extension("additionalProperties", false)
  model WorkflowLocalStepV4 {
    kind: "Step";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];

    /** Step. Input `state`, result state. */
    expression: PortableExpressionV1;

    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Dispatches a typed job and waits for its outcome. */
  @extension("additionalProperties", false)
  model WorkflowDispatchStepV4 {
    kind: "Dispatch";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];
    dispatch: WorkflowDispatchV4;
    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Routes by ordered case guards and a fallback. Each guard reads `state` and gives a Boolean. */
  @extension("additionalProperties", false)
  model WorkflowBranchStepV4 {
    kind: "Branch";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];
    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Starts each outbound route as one arm. */
  @extension("additionalProperties", false)
  model WorkflowForkStepV4 {
    kind: "Fork";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];
    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Waits for its declared arrivals. */
  @extension("additionalProperties", false)
  model WorkflowJoinStepV4 {
    kind: "Join";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];
    joinSources: ServiceIdentifierV4[];

    /**
     * Join merge. Inputs `state` and `arms` (an array of
     * `PortableJoinedArmV1`, each `state` in the workflow state schema),
     * result state. Absent for a join that does not merge.
     */
    merge?: PortableExpressionV1;

    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** A bounded iteration and its exit. The iterate guard reads `state` and gives a Boolean. */
  @extension("additionalProperties", false)
  model WorkflowLoopStepV4 {
    kind: "Loop";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];

    @minValue(1)
    maxIterations: int32;

    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Waits for an authorized decision. A timeout takes the `Rejected` route. */
  @extension("additionalProperties", false)
  model WorkflowApprovalStepV4 {
    kind: "Approval";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];

    /** The grant that the coordinator checks when it accepts a decision. */
    approvalGrant: ServiceIdentifierV4;

    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Runs a versioned child workflow, or a bounded set of them. */
  @extension("additionalProperties", false)
  model WorkflowSubworkflowStepV4 {
    kind: "Subworkflow";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];
    subworkflow: WorkflowChildCallV4;
    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Completes the workflow. It has no routes. */
  @extension("additionalProperties", false)
  model WorkflowEndStepV4 {
    kind: "End";
    key: ServiceIdentifierV4;
    emit?: WorkflowEmissionV4;
    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Waits until a duration passes or until an optional target instant is reached. */
  @extension("additionalProperties", false)
  model WorkflowSleepStepV4 {
    kind: "Sleep";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];

    /** Sleep. Input `state` (and optional recorded `now`), result duration. A fixed sleep is a duration literal. */
    duration: PortableExpressionV1;

    /** Optional target wake deadline. Input `state` (and optional recorded `now`), result `PortableInstantV1`. Overrides `duration` when present. */
    until?: PortableExpressionV1;

    retry?: ServiceRetryPolicyV4;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /** Waits for a named external signal, or until an optional timeout passes. */
  @extension("additionalProperties", false)
  model WorkflowSignalStepV4 {
    kind: "Signal";
    key: ServiceIdentifierV4;
    routes: WorkflowRouteV4[];
    signal: WorkflowSignalDefinitionV4;
    retry?: ServiceRetryPolicyV4;
    timeout?: PortableDurationV1;
    compensation?: WorkflowCompensationV4;
    action?: ActionReferenceV1;
    context?: ServiceIdentifierV4;
    diagnostic?: ServiceIdentifierV4;
  }

  /**
   * One step of a workflow. The `kind` is a closed set: the format 1
   * `NodeKind` values `Step`, `Dispatch`, `Branch`, `Fork`, `Join`, `Loop`,
   * `Approval`, `Subworkflow`, `End`, `Sleep` and `Signal`.
   */
  union WorkflowStepV4 {
    step: WorkflowLocalStepV4,
    dispatch: WorkflowDispatchStepV4,
    branch: WorkflowBranchStepV4,
    fork: WorkflowForkStepV4,
    join: WorkflowJoinStepV4,
    loop: WorkflowLoopStepV4,
    approval: WorkflowApprovalStepV4,
    subworkflow: WorkflowSubworkflowStepV4,
    end: WorkflowEndStepV4,
    sleep: WorkflowSleepStepV4,
    signal: WorkflowSignalStepV4,
  }

  /** The program and workflow version that a run migration accepts runs from. */
  @extension("additionalProperties", false)
  model WorkflowMigrationSourceV4 {
    /** The digest of the source program. */
    graphDigest: ServiceDigestV4;

    workflow: ServiceVersionedKeyV4;
  }

  /**
   * A run migration into this workflow (DR-5). The operator moves a run from
   * the source program to this workflow at `target`, with a new generation. A
   * failure leaves the run unchanged.
   */
  @extension("additionalProperties", false)
  model WorkflowMigrationV4 {
    source: WorkflowMigrationSourceV4;

    /** The step where the moved run continues. */
    target: ServiceIdentifierV4;

    /** Run migration. Input `state` in the source state schema, result state. */
    state: PortableExpressionV1;
  }

  /** A versioned workflow: its state schema, its entry step and its steps. */
  @extension("additionalProperties", false)
  model ServiceWorkflowV4 {
    key: ServiceVersionedKeyV4;
    stateSchema: ServiceIdentifierV4;

    /** The first step. It is required, because the host does not guess it. */
    entry: ServiceIdentifierV4;

    steps: WorkflowStepV4[];

    /** The run migrations that this workflow accepts. */
    migrations?: WorkflowMigrationV4[];
  }

  /** The name of an optional feature of the format. A reader that does not know it refuses the document. */
  @minLength(1)
  scalar ServiceFeatureNameV4 extends string;

  /**
   * The root of a format 4 service document. `formatVersion` is the integer
   * 4. A host from v4.2.0 on reads `formatVersion` and `features` first and
   * reports `BF102` with the first version or feature that it does not
   * support.
   */
  @extension("additionalProperties", false)
  model ServiceDefinitionV4 {
    serviceKey: ServiceIdentifierV4;
    formatVersion: 4;

    /**
     * The optional features that a reader must support to read the document.
     * Each name is unique. v4.2.0 defines no feature, so a v4.2.0 host
     * refuses any name, and the SDK never writes the member. An absent
     * member and an empty list mean the same: no feature.
     */
    @uniqueItems
    features?: ServiceFeatureNameV4[];

    /** The pinned schemas of states, jobs, signals and messages. */
    schemas: ServiceSchemaV4[];

    pools: ServicePoolV4[];
    jobs: ServiceJobV4[];
    workflows: ServiceWorkflowV4[];
    schedules: ServiceScheduleV4[];
    requiredCapabilities: ServiceIdentifierV4[];
    roleContracts: ServiceRoleContractV4[];
    imports: ServiceModuleReferenceV4[];
  }
}
