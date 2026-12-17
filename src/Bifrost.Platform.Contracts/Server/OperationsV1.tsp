import "@typespec/json-schema";

using JsonSchema;

namespace LevelUp.Bifrost.Contracts;

/** Tenant comes from the authenticated request. All specified filters must match. */
@jsonSchema
model RunSearchV1 {
  /** Exact workflow name. */
  @minLength(1) @maxLength(256) definition?: string;
  /** Exact terminal outcome or Running. */
  @minLength(1) @maxLength(32) status?: string;
  /** Manual, Schedule, Automation or Unknown. */
  @maxLength(32) origin?: string;
  /** Exact authenticated source recorded at admission. */
  @maxLength(256) source?: string;
  /** Required system and application tags. */
  @maxItems(16) tags?: string[];
  /** Omit any of these exact workflow names. */
  @maxItems(32) exclude?: string[];
  /** Started or Completed. Null completion times always sort last. */
  @maxLength(16) sort?: string;
  descending?: boolean;
  includeTotal?: boolean;
  @minValue(1) @maxValue(100) limit: int32;
  /** Opaque continuation from a previous page with identical criteria. */
  @maxLength(4096) cursor?: string;
}

/** Workflow metadata without state, inputs, facts or credentials. */
@jsonSchema
model RunObservationV1 {
  runId: string;
  definition: string;
  status: string;
  startedAt: string;
  completedAt?: string;
  origin: string;
  source?: string;
  tags: string[];
}

/** A consistent run search page. Times are UTC ISO 8601 strings. */
@jsonSchema
model RunSearchPageV1 {
  total?: int32;
  observedAt: string;
  @maxItems(100) runs: RunObservationV1[];
  cursor?: string;
}

/** Read the caller's capacity, operation, occurrence, event or outbox. Fleet requires a distinct grant. */
@jsonSchema
model OperationsQueryV1 {
  @minLength(1) @maxLength(32) view: string;
  @minLength(1) @maxLength(256) pool?: string;
  @minLength(1) @maxLength(256) key?: string;
  @minLength(1) @maxLength(256) service?: string;
  @minLength(1) @maxLength(256) id?: string;
}

/** Absent measurements are unknown. No inferred release times or business payloads. */
@jsonSchema
model OperationsObservationV1 {
  observedAt: string;
  status: string;
  reason?: string;
  eligibleAt?: string;
  oldestPendingAt?: string;
  pending?: int32;
  active?: int32;
  blocked?: int32;
  quarantined?: int32;
  drained?: int32;
  revision?: string;
  occurrenceId?: string;
  nominalAt?: string;
  recordedAt?: string;
  scheduler?: string;
  admittedAt?: string;
  publisher?: string;
  claimedAt?: string;
  worker?: string;
  workId?: string;
  targets?: TargetObservationV1[];
}

/** An admission decision for one destination. Deferred work may still expire. */
@jsonSchema
model TargetObservationV1 {
  target: string;
  disposition: string;
  operationId?: string;
  reason?: string;
  count?: int32;
}

/** One authorized launch identity. */
@jsonSchema
model FailureQueryV1 {
  @maxLength(36) launchId: string;
}

/** A bounded exception type and original stack symbols excluding file paths. */
@jsonSchema
model FailureCauseV1 {
  @maxLength(128) type: string;
  @maxItems(8) frames: string[];
}

/** Committed launch failure, with separate primary and cleanup chains. */
@jsonSchema
model FailureDetailV1 {
  version: int32;
  launchId: string;
  workId: string;
  attempt: int32;
  code?: string;
  @maxItems(4) causes: FailureCauseV1[];
  @maxItems(4) secondary: FailureCauseV1[];
  truncated: boolean;
}

/** Read an immutable prefix of one launch's authorized task log. */
@jsonSchema
model TaskLogQueryV1 {
  @maxLength(36) launchId: string;
  @maxLength(4096) cursor?: string;
}

/** UTF-8 log bytes in base64 with their SHA-256 digest. */
@jsonSchema
model TaskSegmentV1 {
  sequence: int32;
  bytes: string;
  sha256: string;
}

/** Contiguous segments, plus explicit tail and gap information. */
@jsonSchema
model TaskLogPageV1 {
  runId: string;
  taskId: string;
  branch: string;
  step: string;
  attempt: int32;
  worker: string;
  launchId: string;
  @maxItems(16) segments: TaskSegmentV1[];
  expected: int32;
  complete: boolean;
  cursor?: string;
}

/** A dedicated queue. Confirmation repeats the exact preview with its server token. */
@jsonSchema
model QueueCommandV1 {
  environment: string;
  action: string;
  revision?: int32;
  reason?: string;
  requestId?: string;
  confirmation?: string;
  scope?: string;
  workId?: string;
  label?: string;
}

@jsonSchema
model QueueItemV1 {
  workId: string;
  scope: string;
  status: string;
  successor?: string;
}

@jsonSchema
model QueueResultV1 {
  environment: string;
  label: string;
  revision: int32;
  paused: boolean;
  total: int32;
  pending: int32;
  succeeded: int32;
  unsafeCount: int32;
  denied: int32;
  stale: int32;
  skipped: int32;
  confirmation?: string;
  @maxItems(100) items: QueueItemV1[];
}

/** Exact run ID or an opaque session scope within the authenticated tenant. */
@jsonSchema
model TraceQueryV1 {
  runId?: string;
  scope?: string;
}

@jsonSchema
model VisitTraceV1 {
  invocationId: string;
  node: string;
  role: string;
  branch?: string;
  launchId?: string;
  attempt: int32;
  failed: boolean;
  missingBinding?: boolean;
}

@jsonSchema
model RunTraceV1 {
  runId: string;
  scope: string;
  expected: string;
  observed?: string;
  truncated: boolean;
  @maxItems(200) visits: VisitTraceV1[];
}
