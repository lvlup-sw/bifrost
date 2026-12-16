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
