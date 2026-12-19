import "@typespec/json-schema";

using JsonSchema;

namespace LevelUp.Bifrost.Contracts;

/**
 * Bifrost Server v1 Handler Protocol (`bifrost.handler.v1`, #479 / S3).
 *
 * Transport and lifecycle contract:
 * - Step execution uses `POST /bifrost/v1/steps:execute` over HTTP/2 with request
 *   body `StepExecuteRequestV1` (`application/json`) and response body streamed as
 *   newline-delimited JSON (`application/x-ndjson`), where each line validates
 *   against `StepStreamFrameV1` (`heartbeat`, `memo`, `yield`, `completed`).
 * - Server-initiated cancellation resets the HTTP/2 stream (`RST_STREAM` with error
 *   code `CANCEL`), tripping request cancellation in the handler immediately.
 * - Pre-authorized non-idempotent external effects use unary HTTP/2 JSON endpoints
 *   `POST /bifrost/v1/effects:authorize` and `POST /bifrost/v1/effects:observe` so
 *   effect permits never deadlock behind request-buffering proxies or serverless
 *   response-streaming gateways.
 * - Pure coordinator, dispatcher, schedule, and state-upcast projections use unary
 *   `POST /bifrost/v1/bindings:evaluate` (`BindingEvaluateBatchRequestV1`).
 *
 * Support window across releases:
 * - `Bifrost.Server` 4.x supports Handler SDK deployments speaking protocol `1.0`
 *   across the entire `4.x` release line and at least two minor releases (`N-2`)
 *   and twelve months after any `2.0` handler protocol is introduced.
 * - Within protocol `1.0`, new optional fields are additive: models accept unknown
 *   properties, so an older peer ignores a field that a newer peer adds. Closed frame,
 *   outcome, and evaluate-kind discriminators fail closed on unknown values.
 */
@jsonSchema
@extension("additionalProperties", true)
model HandlerProtocolSupportWindowV1 {
  /** Wire protocol identifier (`bifrost.handler.v1`). */
  protocolId: "bifrost.handler.v1";

  /** Active protocol revision (`1.0`). */
  protocolVersion: "1.0";

  /** Minimum supported handler protocol version accepted by the server. */
  @minLength(1)
  @pattern("\\S")
  minimumSupportedVersion: string;

  /** Maximum supported handler protocol version accepted by the server. */
  @minLength(1)
  @pattern("\\S")
  maximumSupportedVersion: string;

  /** Minimum number of server minor releases a protocol major stays supported after a successor ships. */
  @minValue(2)
  guaranteedMinorReleaseOverlap: int32;
}

/**
 * Inline immutable workflow state snapshot (`U-7`) carried across `B1` and `B2` (#479).
 *
 * Blob tiering and client-side payload encryption are deferred past 4.2.0; v1 pins
 * `encoding` to `"inline"` and enforces an inline UTF-8 payload cap of 262,144 bytes (256 KiB).
 */
@jsonSchema
@extension("additionalProperties", true)
model StateEnvelopeV1 {
  /** Portable state schema identifier (`INV-8`: never an assembly-qualified CLR type). */
  @minLength(1)
  @pattern("\\S")
  schemaId: string;

  /** Monotonic state schema version used to select `IWorkflowStateUpcaster` chains (`>= 1`). */
  @minValue(1)
  schemaVersion: int32;

  /** Canonical SHA-256 digest of `payload` (`sha256:` followed by 64 lowercase hex characters). */
  @minLength(71)
  @maxLength(71)
  @pattern("^sha256:[0-9a-f]{64}$")
  digest: string;

  /** Wire representation; v1 ships inline JSON snapshots only. */
  encoding: "inline";

  /** Maximum inline UTF-8 byte budget enforced for this snapshot (at most 262,144 bytes in v1). */
  @minValue(1)
  @maxValue(262144)
  maxInlineBytes: int32;

  /** Immutable workflow state JSON value. */
  payload: unknown;
}

/** One previously committed sub-step memo hydrated inline on `attempt > 1` (`R5`). */
@jsonSchema
@extension("additionalProperties", true)
model HandlerMemoEntryV1 {
  /** True for a supervised operation reservation. Its value is never an ordinary memo. */
  metered?: boolean;

  /** Logical sub-step key within `(tenant, effectScope)`. */
  @minLength(1)
  @pattern("\\S")
  stepKey: string;

  /** Optional portable schema identifier recorded with the memo. */
  @minLength(1)
  @pattern("\\S")
  schemaId?: string;

  /** Canonical SHA-256 digest of `value` (`sha256:<64 lowercase hex>`). */
  @minLength(71)
  @maxLength(71)
  @pattern("^sha256:[0-9a-f]{64}$")
  digest: string;

  /** Memoized JSON value replayed by `JobAttemptContext.RunAsync<T>`. */
  value: unknown;
}

/**
 * Pinned workflow cursor context attached to `StepExecuteRequestV1` so the Handler SDK
 * can pre-evaluate `B1` speculative continuations in-process with zero extra round trips.
 */
@jsonSchema
@extension("additionalProperties", true)
model StepContinuationContextV1 {
  /** Portable workflow name. */
  @minLength(1)
  @pattern("\\S")
  workflowName: string;

  /** Pinned workflow version (`>= 1`). */
  @minValue(1)
  workflowVersion: int32;

  /** Logical workflow run scope within `tenant`. */
  @minLength(1)
  @pattern("\\S")
  scope: string;

  /** Pinned immutable deployment identifier. */
  @minLength(1)
  @pattern("\\S")
  deploymentId: string;

  /** Canonical service-graph digest (`64` lowercase hex characters). */
  @minLength(64)
  @maxLength(64)
  @pattern("^[0-9a-f]{64}$")
  graphDigest: string;

  /** Dispatch node key currently executing in the transition table. */
  @minLength(1)
  @pattern("\\S")
  currentNode: string;

  /** Cursor revision observed when the step was staged; fences `B1` speculative continuation application. */
  @minValue(0)
  expectedRunRevision: int32;

  /** Current immutable `U-7` workflow state snapshot at `expectedRunRevision`. */
  currentState: StateEnvelopeV1;

  /** Active loop iteration counters keyed by loop node identifier. */
  loopIterations: Record<int32>;

  /** Optional activation inputs bound when the run started. */
  activationInputs?: Record<unknown>;
}

/**
 * Request body for `POST /bifrost/v1/steps:execute` over HTTP/2.
 * Server-initiated cancellation resets the HTTP/2 stream (`RST_STREAM` `CANCEL`).
 */
@jsonSchema
@extension("additionalProperties", true)
model StepExecuteRequestV1 {
  /** Handler protocol revision (`1.0`). */
  protocolVersion: "1.0";

  /** Tenant partition owning the work item. */
  @minLength(1)
  @pattern("\\S")
  tenant: string;

  /** Unique invocation identifier for this workflow visit or standalone job. */
  @minLength(1)
  @pattern("\\S")
  invocationId: string;

  /** Allocator work identifier backing the active lease. */
  @minLength(1)
  @pattern("\\S")
  workId: string;

  /** Invariant effect scope shared across retry attempts of the same logical visit. */
  @minLength(1)
  @pattern("\\S")
  effectScope: string;

  /** Signed scoped lease token binding `(tenant, invocationId, workId, leaseId, generation, expiresAt)`. */
  @minLength(1)
  @pattern("\\S")
  leaseToken: string;

  /** Fenced workflow or job generation (`>= 1`). */
  @minValue(1)
  generation: int32;

  /** 1-based attempt number for this work item. */
  @minValue(1)
  attempt: int32;

  /** Target catalog job name. */
  @minLength(1)
  @pattern("\\S")
  jobName: string;

  /** Target catalog job version (`>= 1`). */
  @minValue(1)
  jobVersion: int32;

  /** Idempotency operation key for external callers and deduplication. */
  @minLength(1)
  @pattern("\\S")
  operationKey: string;

  /** ISO-8601 UTC attempt deadline after which the lease expires. */
  @minLength(1)
  @pattern("\\S")
  deadlineUtc: string;

  /** Optional W3C Trace Context `traceparent` header value for end-to-end distributed tracing. */
  @minLength(1)
  traceparent?: string;

  /** Optional W3C Trace Context `tracestate` header value. */
  tracestate?: string;

  /** Projected job request payload (`TRequest`). */
  input: unknown;

  /** Inline prior sub-step memos populated when `attempt > 1`; omitted on first attempt. */
  memoSnapshot?: HandlerMemoEntryV1[];

  /** Optional workflow cursor context enabling `B1` speculative continuation evaluation. */
  continuationContext?: StepContinuationContextV1;

  /** Required replay policy on the dedicated steps:executeMetered route. Absent on ordinary executions. */
  @minLength(1)
  operationPolicy?: string;

  /** The exact deployed executable activation required for this metered invocation. */
  @minLength(1)
  operationActivationId?: string;
}

/** One authenticated operation-quota.v1 callback to POST /bifrost/v1/operations:advance. */
@jsonSchema
@extension("additionalProperties", true)
model OperationCallbackRequestV1 {
  protocolVersion: "1.0";
  /** One of acquire, dispatch or complete. Each transition commits before the response. */
  @minLength(1)
  transition: string;
  @minLength(1)
  tenant: string;
  @minLength(1)
  invocationId: string;
  @minLength(1)
  workId: string;
  @minLength(1)
  effectScope: string;
  /** Signed lease with a metered launch identity. */
  @minLength(1)
  leaseToken: string;
  @minLength(1)
  stepKey: string;
  /** Logical dependency name selected at declaration. */
  @minLength(1)
  dependency: string;
  @minLength(1)
  schemaId: string;
  /** Mandatory after acquire. */
  grantId?: string;
  /** On completion, exactly one serialized JSON value including literal null. */
  resultJson?: string;
}

/** Only a dispatched reply authorizes a send. A replay returns its committed result. */
@jsonSchema
@extension("additionalProperties", true)
model OperationCallbackResponseV1 {
  protocolVersion: "1.0";
  /** One of reserved, dispatched, replay or deferred. */
  @minLength(1)
  disposition: string;
  grantId?: string;
  resultJson?: string;
  recheckAtUtc?: string;
  reason?: string;
}

/**
 * Subsequent continuation command sent by `Bifrost.Server` over an open duplex
 * `POST /bifrost/v1/steps:session` HTTP/2 stream after `hand_off_lease_v1` commits
 * and rotates the step lease in PostgreSQL.
 *
 * When `currentState` or `loopIterations` is omitted, the worker reuses the
 * `(nextState, loopIterations)` snapshot it produced on the preceding completed frame's
 * `SpeculativeContinuationV1`. When `input` is omitted, the worker reuses the
 * `nextDispatch.request` payload from that same `SpeculativeContinuationV1`.
 */
@jsonSchema
@extension("additionalProperties", true)
model StepSessionContinueV1 {
  /** Handler protocol revision (`1.0`). */
  protocolVersion: "1.0";

  /** Command discriminator (`continue`). */
  kind: "continue";

  /** Rotated invocation identifier for the successor workflow visit. */
  @minLength(1)
  @pattern("\\S")
  invocationId: string;

  /** Rotated allocator work identifier backing the successor lease. */
  @minLength(1)
  @pattern("\\S")
  workId: string;

  /** Rotated visit effect scope for the successor step. */
  @minLength(1)
  @pattern("\\S")
  effectScope: string;

  /** Newly minted scoped lease token binding `(tenant, invocationId, workId, leaseId, generation, expiresAt)`. */
  @minLength(1)
  @pattern("\\S")
  leaseToken: string;

  /** Fenced workflow generation (`>= 1`). */
  @minValue(1)
  generation: int32;

  /** 1-based attempt number for this visit (`1` on first handoff, `> 1` on inline retry). */
  @minValue(1)
  attempt: int32;

  /** Target catalog job name for the successor step. */
  @minLength(1)
  @pattern("\\S")
  jobName: string;

  /** Target catalog job version (`>= 1`). */
  @minValue(1)
  jobVersion: int32;

  /** Idempotency operation key for the successor step. */
  @minLength(1)
  @pattern("\\S")
  operationKey: string;

  /** ISO-8601 UTC attempt deadline after which the successor lease expires. */
  @minLength(1)
  @pattern("\\S")
  deadlineUtc: string;

  /** Dispatch node key now executing in the workflow transition table. */
  @minLength(1)
  @pattern("\\S")
  currentNode: string;

  /** Committed workflow cursor revision fencing `B1` speculative continuation evaluation. */
  @minValue(0)
  expectedRunRevision: int32;

  /** Optional W3C Trace Context `traceparent` header value. */
  @minLength(1)
  traceparent?: string;

  /** Optional W3C Trace Context `tracestate` header value. */
  @minLength(1)
  tracestate?: string;

  /** Optional explicit step input payload; when omitted, reuses `nextDispatch.request` from the prior frame. */
  input?: unknown;

  /** Optional explicit workflow state snapshot; when omitted, reuses `nextState` from the prior frame. */
  currentState?: StateEnvelopeV1;

  /** Optional explicit loop iteration counters; when omitted, reuses `loopIterations` from the prior frame. */
  loopIterations?: Record<int32>;

  /** Inline prior sub-step memos populated when `attempt > 1`; omitted on first attempt. */
  memoSnapshot?: HandlerMemoEntryV1[];
}

/** Retrieval profile pin recorded inside `WorkflowInferenceEvidenceV1`. */
@jsonSchema
@extension("additionalProperties", true)
model InferenceRetrievalPinV1 {
  /** Pinned retrieval index version. */
  @minLength(1)
  @pattern("\\S")
  indexVersion: string;

  /** Named retrieval profile applied to the query. */
  @minLength(1)
  @pattern("\\S")
  retrievalProfile: string;

  /** Optional embedding or reranker model identifier. */
  @minLength(1)
  @pattern("\\S")
  retrievalModel?: string;
}

/** Citation / retrieval source digest recorded inside `WorkflowInferenceEvidenceV1`. */
@jsonSchema
@extension("additionalProperties", true)
model InferenceSourceEvidenceV1 {
  /** Logical source or corpus identifier. */
  @minLength(1)
  @pattern("\\S")
  source: string;

  /** Source revision identifier. */
  @minLength(1)
  @pattern("\\S")
  revision: string;

  /** Lowercase hexadecimal SHA-256 content digest. */
  @minLength(64)
  @maxLength(64)
  @pattern("^[0-9a-f]{64}$")
  sha256: string;

  /** Optional index version for retrieved chunks. */
  @minLength(1)
  @pattern("\\S")
  indexVersion?: string;

  /** Optional retrieval profile name. */
  @minLength(1)
  @pattern("\\S")
  retrievalProfile?: string;

  /** Optional retrieval model identifier. */
  @minLength(1)
  @pattern("\\S")
  retrievalModel?: string;
}

/** Optional authenticated model provenance attached to a `completed` step frame. */
@jsonSchema
@extension("additionalProperties", true)
model WorkflowInferenceEvidenceV1 {
  /** Authenticated actor or service principal under which inference ran. */
  @minLength(1)
  @pattern("\\S")
  actor: string;

  /** Provider model identifier that produced the step output. */
  @minLength(1)
  @pattern("\\S")
  modelId: string;

  /** Optional retrieval profile pin. */
  retrieval?: InferenceRetrievalPinV1;

  /** Supporting source evidence entries (may be empty for pure generation). */
  evidence: InferenceSourceEvidenceV1[];
}

/** Successor `Dispatch` intent pre-staged inside `SpeculativeContinuationV1` or `BindingEvaluateResultV1`. */
@jsonSchema
@extension("additionalProperties", true)
model StagedDispatchIntentV1 {
  /** Successor catalog job name. */
  @minLength(1)
  @pattern("\\S")
  jobName: string;

  /** Successor catalog job version (`>= 1`). */
  @minValue(1)
  jobVersion: int32;

  /** Projected job input (`TRequest`). */
  request: unknown;

  /** Portable schema identifier for `request`. */
  @minLength(1)
  @pattern("\\S")
  requestSchemaId: string;

  /** Projected or generated operation key. */
  @minLength(1)
  @pattern("\\S")
  operationKey: string;

  /** ISO-8601 UTC deadline for the successor dispatch. */
  @minLength(1)
  @pattern("\\S")
  deadlineUtc: string;

  /** Optional projected fairness key for keyed pool scheduling. */
  @minLength(1)
  @pattern("\\S")
  fairnessKey?: string;

  /** Optional target worker pool override. */
  @minLength(1)
  @pattern("\\S")
  pool?: string;
}

/** Successor subworkflow start pre-staged when a continuation enters `NodeKind.Child`. */
@jsonSchema
@extension("additionalProperties", true)
model StagedChildStartV1 {
  /** Target child workflow name. */
  @minLength(1)
  @pattern("\\S")
  workflowName: string;

  /** Target child workflow version (`>= 1`). */
  @minValue(1)
  workflowVersion: int32;

  /** Child workflow scope. */
  @minLength(1)
  @pattern("\\S")
  childScope: string;

  /** Projected initial `U-7` state for the child run. */
  initialState: StateEnvelopeV1;
}

/** Named `End` terminal message emission pre-staged when a continuation reaches an emitting terminal node. */
@jsonSchema
@extension("additionalProperties", true)
model StagedTerminalEmissionV1 {
  /** Named `End` node key in the workflow graph. */
  @minLength(1)
  @pattern("\\S")
  terminalKey: string;

  /** Portable message schema identifier. */
  @minLength(1)
  @pattern("\\S")
  schemaId: string;

  /** Application message schema version (`>= 1`). */
  @minValue(1)
  messageVersion: int32;

  /** Canonical SHA-256 digest of `payload` (`sha256:<64 lowercase hex>`). */
  @minLength(71)
  @maxLength(71)
  @pattern("^sha256:[0-9a-f]{64}$")
  digest: string;

  /** Projected terminal message JSON payload. */
  payload: unknown;
}

/**
 * Precomputed `B1` / `B2` workflow continuation transition.
 *
 * When returned on `StepCompletedFrameV1`, `Bifrost.Server` commits the step outcome
 * unconditionally and applies this continuation in the same single-RTT SQL CTE if and
 * only if `workflow_run_cursor.revision == expectedRunRevision`.
 */
@jsonSchema
@extension("additionalProperties", true)
model SpeculativeContinuationV1 {
  /** Cursor revision against which this continuation was computed. */
  @minValue(0)
  expectedRunRevision: int32;

  /** Reduced post-transition `U-7` state snapshot. */
  nextState: StateEnvelopeV1;

  /** Next workflow node key, or omitted when the run reached a terminal `End` node. */
  @minLength(1)
  @pattern("\\S")
  nextNode?: string;

  /** Updated loop iteration counters keyed by loop node identifier. */
  loopIterations: Record<int32>;

  /** Successor dispatch staged when `nextNode` is a `Dispatch` node. */
  nextDispatch?: StagedDispatchIntentV1;

  /** Sleep duration in milliseconds when `nextNode` is a `Sleep` node. */
  @minValue(0)
  sleepDurationMs?: int32;

  /** Child workflow launch staged when `nextNode` is a `Child` node. */
  childStart?: StagedChildStartV1;

  /** Terminal emission staged when the transition reaches an emitting `End` node. */
  terminalEmission?: StagedTerminalEmissionV1;
}

/** Closed outcome disposition for a `completed` NDJSON stream frame. */
@jsonSchema
enum StepAttemptOutcomeKindV1 {
  succeeded: "succeeded",
  failed: "failed",
}

/**
 * `kind: "heartbeat"` NDJSON frame streamed on `POST /bifrost/v1/steps:execute`
 * to keep L7 proxies alive and feed batched server lease renewal.
 */
@jsonSchema
@extension("additionalProperties", true)
model StepHeartbeatFrameV1 {
  /** Frame discriminator (`heartbeat`). */
  kind: "heartbeat";

  /** ISO-8601 UTC timestamp when the worker emitted the heartbeat. */
  @minLength(1)
  @pattern("\\S")
  observedAtUtc: string;

  /** Optional human-readable progress note for live inspection. */
  progressDetail?: string;
}

/**
 * `kind: "memo"` NDJSON frame persisting a `JobAttemptContext.RunAsync<T>` sub-step
 * outcome under the active attempt's `leaseToken` fence (`R5`).
 */
@jsonSchema
@extension("additionalProperties", true)
model StepMemoFrameV1 {
  /** Frame discriminator (`memo`). */
  kind: "memo";

  /** Non-empty sub-step key unique within `(tenant, effectScope)`. */
  @minLength(1)
  @pattern("\\S")
  stepKey: string;

  /** Optional portable schema identifier for `value`. */
  @minLength(1)
  @pattern("\\S")
  schemaId?: string;

  /** Canonical SHA-256 digest of `value` (`sha256:<64 lowercase hex>`). */
  @minLength(71)
  @maxLength(71)
  @pattern("^sha256:[0-9a-f]{64}$")
  digest: string;

  /** Memoized JSON value. */
  value: unknown;
}

/**
 * `kind: "yield"` NDJSON terminal frame mapping `DurableHandlerYield` so the worker
 * releases its execution slot and allocator lease until `recheckAtUtc` (`R6`).
 */
@jsonSchema
@extension("additionalProperties", true)
model StepYieldFrameV1 {
  /** Frame discriminator (`yield`). */
  kind: "yield";

  /** ISO-8601 UTC instant at which the server should re-dispatch the visit. */
  @minLength(1)
  @pattern("\\S")
  recheckAtUtc: string;

  /** Optional diagnostic reason describing the external wait condition. */
  reason?: string;
}

/**
 * `kind: "completed"` NDJSON terminal frame carrying the step outcome, optional
 * `WorkflowInferenceEvidenceV1`, and optional `B1` speculative continuation (`R2`, `R6`).
 */
@jsonSchema
@extension("additionalProperties", true)
model StepCompletedFrameV1 {
  /** Frame discriminator (`completed`). */
  kind: "completed";

  /** Whether the job handler succeeded or failed with a domain/application error. */
  outcome: StepAttemptOutcomeKindV1;

  /** Serialized `TResult` JSON value when `outcome` is `"succeeded"`. */
  result?: unknown;

  /** Portable schema identifier for `result`. */
  @minLength(1)
  @pattern("\\S")
  resultSchemaId?: string;

  /** Canonical SHA-256 digest of `result` (`sha256:<64 lowercase hex>`). */
  @minLength(71)
  @maxLength(71)
  @pattern("^sha256:[0-9a-f]{64}$")
  resultDigest?: string;

  /** Machine-readable failure code when `outcome` is `"failed"`. */
  @minLength(1)
  @pattern("\\S")
  failureCode?: string;

  /** Diagnostic failure summary when `outcome` is `"failed"`. */
  failureMessage?: string;

  /** Whether a failed attempt is eligible for automatic retry policy evaluation. */
  retryable?: boolean;

  /** Optional authenticated inference provenance recorded alongside the result. */
  inferenceEvidence?: WorkflowInferenceEvidenceV1;

  /** Optional `B1` speculative workflow continuation tagged with `expectedRunRevision`. */
  speculativeContinuation?: SpeculativeContinuationV1;
}

/**
 * Closed NDJSON frame union streamed back from `POST /bifrost/v1/steps:execute`.
 * A stream emits zero or more `heartbeat` and `memo` frames followed by exactly one
 * terminal `yield` or `completed` frame.
 */
@jsonSchema
union StepStreamFrameV1 {
  heartbeat: StepHeartbeatFrameV1,
  memo: StepMemoFrameV1,
  yield: StepYieldFrameV1,
  completed: StepCompletedFrameV1,
}

/** Closed permit disposition returned by `POST /bifrost/v1/effects:authorize`. */
@jsonSchema
enum EffectPermitDispositionV1 {
  granted: "granted",
  already_observed: "already_observed",
  quarantined_review_required: "quarantined_review_required",
}

/**
 * Unary request body for `POST /bifrost/v1/effects:authorize`, acquiring a durable
 * `WorkflowEffectJournal` permit before executing a non-idempotent external mutation (`R5`).
 */
@jsonSchema
@extension("additionalProperties", true)
model EffectAuthorizeRequestV1 {
  /** Handler protocol revision (`1.0`). */
  protocolVersion: "1.0";

  /** Tenant partition owning the visit. */
  @minLength(1)
  @pattern("\\S")
  tenant: string;

  /** Active invocation identifier. */
  @minLength(1)
  @pattern("\\S")
  invocationId: string;

  /** Active allocator work identifier. */
  @minLength(1)
  @pattern("\\S")
  workId: string;

  /** Invariant visit effect scope. */
  @minLength(1)
  @pattern("\\S")
  effectScope: string;

  /** Signed scoped lease token proving live ownership of the attempt. */
  @minLength(1)
  @pattern("\\S")
  leaseToken: string;

  /** Stable idempotency effect key within `(tenant, effectScope)`. */
  @minLength(1)
  @pattern("\\S")
  effectKey: string;

  /** External target resource identifier (for example, `"stripe:charges"`). */
  @minLength(1)
  @pattern("\\S")
  resource: string;

  /** Canonical SHA-256 digest of the intended external request (`sha256:<64 lowercase hex>`). */
  @minLength(71)
  @maxLength(71)
  @pattern("^sha256:[0-9a-f]{64}$")
  payloadDigest: string;
}

/** Unary response body from `POST /bifrost/v1/effects:authorize`. */
@jsonSchema
@extension("additionalProperties", true)
model EffectAuthorizeResponseV1 {
  /** Whether the external mutation is newly permitted, already observed, or quarantined. */
  disposition: EffectPermitDispositionV1;

  /** Durable permit identifier linking `effects:authorize` to `effects:observe`. */
  @minLength(1)
  @pattern("\\S")
  permitId: string;

  /** Monotonic journal revision fencing the permit. */
  @minValue(1)
  fenceRevision: int32;

  /** Previously recorded observation replayed when `disposition` is `"already_observed"`. */
  recordedObservation?: unknown;
}

/** Closed observation outcome reported to `POST /bifrost/v1/effects:observe`. */
@jsonSchema
enum EffectObservationDispositionV1 {
  applied: "applied",
  aborted: "aborted",
  uncertain: "uncertain",
}

/**
 * Unary request body for `POST /bifrost/v1/effects:observe`.
 * If a worker disconnects after `effects:authorize` grants a permit and before
 * `effects:observe` commits `"applied"` or `"aborted"`, the server quarantines
 * the visit in `ReviewRequired`.
 */
@jsonSchema
@extension("additionalProperties", true)
model EffectObserveRequestV1 {
  /** Handler protocol revision (`1.0`). */
  protocolVersion: "1.0";

  /** Tenant partition owning the visit. */
  @minLength(1)
  @pattern("\\S")
  tenant: string;

  /** Active invocation identifier. */
  @minLength(1)
  @pattern("\\S")
  invocationId: string;

  /** Active allocator work identifier. */
  @minLength(1)
  @pattern("\\S")
  workId: string;

  /** Invariant visit effect scope. */
  @minLength(1)
  @pattern("\\S")
  effectScope: string;

  /** Signed scoped lease token proving live ownership of the attempt. */
  @minLength(1)
  @pattern("\\S")
  leaseToken: string;

  /** Permit identifier returned by `effects:authorize`. */
  @minLength(1)
  @pattern("\\S")
  permitId: string;

  /** Stable effect key matching the permit. */
  @minLength(1)
  @pattern("\\S")
  effectKey: string;

  /** External execution disposition (`applied`, `aborted`, or `uncertain`). */
  outcome: EffectObservationDispositionV1;

  /** Optional external receipt or response payload to persist in `WorkflowEffectJournal`. */
  observation?: unknown;

  /** Optional diagnostic detail when `outcome` is `"aborted"` or `"uncertain"`. */
  reason?: string;
}

/** Unary response body from `POST /bifrost/v1/effects:observe`. */
@jsonSchema
@extension("additionalProperties", true)
model EffectObserveResponseV1 {
  /** True when the observation has been durably committed to `WorkflowEffectJournal`. */
  acknowledged: boolean;

  /** True when an `"uncertain"` outcome moved the visit into `ReviewRequired` quarantine. */
  quarantined: boolean;

  /** Committed effect journal revision (`>= 1`). */
  @minValue(1)
  recordedRevision: int32;
}

/**
 * Closed transition taxonomy handled by `POST /bifrost/v1/bindings:evaluate` (`B2`),
 * covering all eight non-step workflow transition classes, `B1` revision misses,
 * deployment state upcasting, and supervised external-work and dependency
 * dispatch policy (#478).
 */
@jsonSchema
enum BindingEvaluateKindV1 {
  workflow_start: "workflow_start",
  step_continuation: "step_continuation",
  signal_delivered: "signal_delivered",
  signal_timed_out: "signal_timed_out",
  approval_decided: "approval_decided",
  sleep_wake: "sleep_wake",
  child_completed: "child_completed",
  fork_join_merge: "fork_join_merge",
  failure_or_compensation: "failure_or_compensation",
  prepare_compensation: "prepare_compensation",
  upcast_and_prepare: "upcast_and_prepare",
  standalone_submission: "standalone_submission",
  schedule_occurrence: "schedule_occurrence",
  supervised_dispatch_policy: "supervised_dispatch_policy",
}

/** One pure evaluation item inside a batched `POST /bifrost/v1/bindings:evaluate` request. */
@jsonSchema
@extension("additionalProperties", true)
model BindingEvaluateItemV1 {
  /** Caller-assigned correlation key within the batch. */
  @minLength(1)
  @pattern("\\S")
  itemId: string;

  /** Transition class to evaluate. */
  evaluateKind: BindingEvaluateKindV1;

  /** Target workflow name for coordinator transitions. */
  @minLength(1)
  @pattern("\\S")
  workflowName?: string;

  /** Target workflow version (`>= 1`) for coordinator transitions. */
  @minValue(1)
  workflowVersion?: int32;

  /** Target job name for standalone submission or fairness projections. */
  @minLength(1)
  @pattern("\\S")
  jobName?: string;

  /** Target job version (`>= 1`) for standalone submission projections. */
  @minValue(1)
  jobVersion?: int32;

  /** Optional explicit binding identifier from `CoordinatorManifest` or `DispatcherManifest`. */
  @minLength(1)
  @pattern("\\S")
  bindingId?: string;

  /** Current workflow node key at which the transition applies. */
  @minLength(1)
  @pattern("\\S")
  currentNode?: string;

  /** Expected cursor revision for the resulting `SpeculativeContinuationV1`. */
  @minValue(0)
  expectedRunRevision?: int32;

  /** Target state schema version when `evaluateKind` is `"upcast_and_prepare"`. */
  @minValue(1)
  targetSchemaVersion?: int32;

  /** Current `U-7` workflow state snapshot when evaluating a stateful transition. */
  currentState?: StateEnvelopeV1;

  /** Ordered JSON arguments supplied to the reducer or projection (for example, signal payload or arm states). */
  arguments: unknown[];

  /** Active loop iteration counters keyed by loop node identifier. */
  loopIterations?: Record<int32>;

  /** Deterministic UTC evaluation timestamp supplied by the server. */
  @minLength(1)
  @pattern("\\S")
  evaluatedAtUtc: string;
}

/** Batched unary request body for `POST /bifrost/v1/bindings:evaluate` (`B2`). */
@jsonSchema
@extension("additionalProperties", true)
model BindingEvaluateBatchRequestV1 {
  /** Handler protocol revision (`1.0`). */
  protocolVersion: "1.0";

  /** Target immutable deployment identifier. */
  @minLength(1)
  @pattern("\\S")
  deploymentId: string;

  /** Canonical 64-hex SHA-256 service-graph digest pinned on the deployment. */
  @minLength(64)
  @maxLength(64)
  @pattern("^[0-9a-f]{64}$")
  graphDigest: string;

  /** Non-empty batch of independent pure binding evaluations. */
  @minItems(1)
  items: BindingEvaluateItemV1[];
}

/** One evaluation result corresponding to an item in `BindingEvaluateBatchRequestV1`. */
@jsonSchema
@extension("additionalProperties", true)
model BindingEvaluateResultV1 {
  /** Correlation key matching `BindingEvaluateItemV1.itemId`. */
  @minLength(1)
  @pattern("\\S")
  itemId: string;

  /** True when the pure projection or transition succeeded. */
  succeeded: boolean;

  /** Computed continuation transition for workflow cursor items. */
  continuation?: SpeculativeContinuationV1;

  /** Computed direct projection output (for example, schedule occurrence payload or compensation request). */
  output?: unknown;

  /** Projected fairness key when evaluating `DurableFairnessBinding` or `DurableSubmissionBinding`. */
  @minLength(1)
  @pattern("\\S")
  fairnessKey?: string;

  /** Projected operation key when evaluating `DurableSubmissionBinding`. */
  @minLength(1)
  @pattern("\\S")
  operationKey?: string;

  /** Machine-readable error code when `succeeded` is `false`. */
  @minLength(1)
  @pattern("\\S")
  errorCode?: string;

  /** Diagnostic error summary when `succeeded` is `false`. */
  errorMessage?: string;
}

/** Batched unary response body from `POST /bifrost/v1/bindings:evaluate` (`B2`). */
@jsonSchema
@extension("additionalProperties", true)
model BindingEvaluateBatchResponseV1 {
  /** Handler protocol revision (`1.0`). */
  protocolVersion: "1.0";

  /** Per-item evaluation results ordered to match `items`. */
  @minItems(1)
  results: BindingEvaluateResultV1[];
}

/**
 * Exported binding descriptor in `HandlerDiscoveryManifestV1`, carrying optional
 * compiler-emitted `B3-lite` RFC 6901 JSON Pointer hints (`R2`).
 */
@jsonSchema
@extension("additionalProperties", true)
model HandlerBindingDescriptorV1 {
  /** Binding identifier matching `BindingReference.Id`. */
  @minLength(1)
  @pattern("\\S")
  bindingId: string;

  /** Ordered input schema identifiers. */
  inputSchemas: string[];

  /** Output schema identifier. */
  @minLength(1)
  @pattern("\\S")
  outputSchema: string;

  /** Optional compiler-emitted RFC 6901 JSON Pointer (for example, `"/customer/tier"`) for zero-hop key extraction. */
  @pattern("^(/([^/~]|~[01])*)*$")
  jsonPointer?: string;
}

/** Declared `IWorkflowStateUpcaster` step advertised during deployment discovery (`B3`, `B4`). */
@jsonSchema
@extension("additionalProperties", true)
model HandlerUpcasterDescriptorV1 {
  /** Portable state schema identifier (`StateEnvelopeV1.schemaId`). */
  @minLength(1)
  @pattern("\\S")
  schemaId: string;

  /** Source schema version (`>= 1`). */
  @minValue(1)
  fromVersion: int32;

  /** Target schema version (`> fromVersion`). */
  @minValue(2)
  toVersion: int32;
}

/**
 * Optional `B3-lite` zero-hop workflow start descriptor advertised in
 * `HandlerDiscoveryManifestV1`, enabling `Bifrost.Server` to synthesize the initial
 * `Revision 0 -> entryNode` `SpeculativeContinuationV1` in-process without a
 * `POST /bifrost/v1/bindings:evaluate` round trip when `InitialState` matches
 * `(stateSchemaId, stateSchemaVersion)`.
 */
@jsonSchema
@extension("additionalProperties", true)
model HandlerWorkflowStartDescriptorV1 {
  /** Target workflow name. */
  @minLength(1)
  @pattern("\\S")
  workflowName: string;

  /** Target workflow version (`>= 1`). */
  @minValue(1)
  workflowVersion: int32;

  /** Expected portable initial state schema identifier (`StateEnvelopeV1.schemaId`). */
  @minLength(1)
  @pattern("\\S")
  stateSchemaId: string;

  /** Expected initial state schema version (`>= 1`); mismatches fall back to `bindings:evaluate`. */
  @minValue(1)
  stateSchemaVersion: int32;

  /** Initial `Dispatch` node key entered at revision `1`. */
  @minLength(1)
  @pattern("\\S")
  entryNode: string;

  /** Target catalog job name dispatched by `entryNode`. */
  @minLength(1)
  @pattern("\\S")
  jobName: string;

  /** Target catalog job version (`>= 1`). */
  @minValue(1)
  jobVersion: int32;

  /** Portable schema identifier for the projected job input (`TRequest`). */
  @minLength(1)
  @pattern("\\S")
  requestSchemaId: string;

  /** Operation key staged for the initial entry dispatch. */
  @minLength(1)
  @pattern("\\S")
  operationKey: string;

  /** Optional RFC 6901 JSON Pointer projecting `TRequest` from `InitialState.payload` (`""` selects root). */
  @pattern("^(/([^/~]|~[01])*)*$")
  inputJsonPointer?: string;

  /** Optional static JSON request payload used when `inputJsonPointer` is omitted. */
  constantInput?: unknown;

  /** Optional RFC 6901 JSON Pointer extracting a fairness key string from `InitialState.payload`. */
  @pattern("^(/([^/~]|~[01])*)*$")
  fairnessKeyJsonPointer?: string;

  /** Optional target worker pool override. */
  @minLength(1)
  @pattern("\\S")
  pool?: string;

  /** Optional default step deadline in seconds from start evaluation (`>= 1`; defaults to 3600). */
  @minValue(1)
  defaultDeadlineSeconds?: int32;
}

/**
 * One job contract that a worker repeats in `HandlerDiscoveryManifestV1.jobContracts`.
 * The worker states the contract that it was built against: the job key and version,
 * and the id and digest of the request schema and of the result schema. The server
 * compares each digest with the published contract. A mismatch fails registration.
 *
 * A schema digest here is the same value as `ServiceSchemaV4.digest` and
 * `ServiceSchemaReferenceV4.digest` of format 4: the lowercase SHA-256, as 64 hex
 * characters without a prefix, of the RFC 8785 bytes of the pinned schema shape
 * (`ServiceSchemaV4.shape`). The router compares the two strings with plain equality.
 */
@jsonSchema
@extension("additionalProperties", true)
model HandlerJobContractV1 {
  /** Job key, as in the catalog job name. */
  @minLength(1)
  @pattern("\\S")
  jobName: string;

  /** Job version (`>= 1`). */
  @minValue(1)
  jobVersion: int32;

  /** Identifier of the request schema. */
  @minLength(1)
  @pattern("\\S")
  requestSchemaId: string;

  /** Digest of the request schema: 64 lowercase hex characters, equal to `ServiceSchemaV4.digest` of the pinned schema. */
  @minLength(64)
  @maxLength(64)
  @pattern("^[0-9a-f]{64}$")
  requestSchemaDigest: string;

  /** Identifier of the result schema. */
  @minLength(1)
  @pattern("\\S")
  resultSchemaId: string;

  /** Digest of the result schema: 64 lowercase hex characters, equal to `ServiceSchemaV4.digest` of the pinned schema. */
  @minLength(64)
  @maxLength(64)
  @pattern("^[0-9a-f]{64}$")
  resultSchemaDigest: string;
}

/**
 * Discovery manifest returned by a Handler SDK worker (`GET /bifrost/v1/discovery`)
 * when an immutable deployment is registered with `Bifrost.Server` (`B3`).
 */
@jsonSchema
@extension("additionalProperties", true)
model HandlerDiscoveryManifestV1 {
  /** Primary protocol version spoken by this worker (`1.0`). */
  protocolVersion: "1.0";

  /** All handler protocol versions supported by this worker deployment. */
  @minItems(1)
  supportedProtocolVersions: string[];

  /** Logical service or deployment name advertised by the worker. */
  @minLength(1)
  @pattern("\\S")
  deploymentName: string;

  /**
   * Portable `ServiceDefinition` JSON documents compiled via `ServiceCompiler.CompileJson` at registration.
   * A worker that lists the capability `portable-jobs.v1` and states `jobContracts` may send an empty list.
   * A worker without that capability sends at least one document. The server enforces this rule at registration.
   */
  serviceDefinitionsJson: string[];

  /** Registered `name@version` catalog job handlers hosted by this worker. */
  jobs: string[];

  /** Exported pure binding descriptors, including optional `B3-lite` RFC 6901 pointers. */
  bindings: HandlerBindingDescriptorV1[];

  /** Registered `IWorkflowStateUpcaster` steps available for `resume --deployment` migrations. */
  upcasters: HandlerUpcasterDescriptorV1[];

  /** Optional additive `1.0` transport capabilities supported by this worker (for example, `"fused-step-session.v1"` or `"portable-jobs.v1"`). */
  capabilities?: string[];

  /** Optional zero-hop `B3-lite` initial workflow entry descriptors. */
  workflowStarts?: HandlerWorkflowStartDescriptorV1[];

  /**
   * Optional job contracts that this worker was built against, one per job. The field is
   * used with the capability `portable-jobs.v1`. A manifest without it stays valid.
   */
  jobContracts?: HandlerJobContractV1[];
}
