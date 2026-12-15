import "@typespec/json-schema";

using TypeSpec.JsonSchema;

@baseUri("https://schemas.lvlup.software/bifrost/v1/")
namespace Bifrost.Contracts;

@doc("Logical identifier. Opaque and case-sensitive.")
@pattern("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}(?![\\s\\S])")
scalar Identifier extends string;

@doc("An absolute UTC instant with zero to seven fractional-second digits.")
@pattern("^(?!0000)[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,7})?Z(?![\\s\\S])")
@format("date-time")
scalar UtcInstant extends string;

@doc("Positive JSON safe integer, shared with JavaScript consumers.")
@minValue(1)
@maxValue(9007199254740991)
scalar SequenceNumber extends integer;

@doc("Nonnegative JSON safe integer.")
@minValue(0)
@maxValue(9007199254740991)
scalar NonnegativeInteger extends integer;

@doc("The lower-case hexadecimal SHA-256 digest of the immutable content.")
@pattern("^[a-f0-9]{64}(?![\\s\\S])")
scalar Sha256 extends string;

@doc("An opaque artifact location assigned by the storage provider.")
@minLength(1)
@maxLength(2048)
scalar ArtifactLocation extends string;

@doc("The artifact media type without parameters.")
@pattern("^[A-Za-z0-9!#$&^_.+-]+/[A-Za-z0-9!#$&^_.+-]+(?![\\s\\S])")
@maxLength(127)
scalar MediaType extends string;

@doc("The state names consumed by the historical Bifrost status client.")
enum LegacyWorkState {
  Pending,
  Running,
  Succeeded,
  Failed,
  NeedsReview,
  Cancelled,
}

@doc("The scope-authorized historical status projection for a retained native allocation.")
model LegacyWorkStatusV2 {
  workId: DashedUuid;
  state: LegacyWorkState;
  attempts: NonnegativeInteger;
  acceptedAt: UtcInstant;
  jobType: Identifier;
  cancellationRequested: boolean;
  revision: NonnegativeInteger;
  parentWorkId?: DashedUuid;
  rootWorkId?: DashedUuid;
}

@doc("The terminal or review disposition of a committed historical stop audit.")
enum LegacyWorkStopState {
  Cancelled,
  NeedsReview,
}

@doc("The retained operator's original stop action.")
model LegacyWorkStopAction {
  actionId: DashedUuid;
  kind: "Cancel";
  @minLength(1)
  @maxLength(1024)
  reason: string;
}

@doc("The original receipt of the committed stop action.")
model LegacyWorkStopReceipt {
  outcome: "Applied";
  revision: SequenceNumber;
  state: LegacyWorkStopState;
}

@doc("The historical audit of a retained stop action.")
model LegacyWorkStopAudit {
  @minLength(1)
  @maxLength(512)
  actor: string;
  action: LegacyWorkStopAction;
  receipt: LegacyWorkStopReceipt;
}

@doc("The retained operator's original replacement action.")
model LegacyWorkRerunAction {
  actionId: DashedUuid;
  kind: "Rerun";
  @minLength(1)
  @maxLength(1024)
  reason: string;
  expectedRevision: SequenceNumber;
}

@doc("The original parent outcome and already-issued child of the committed replacement.")
model LegacyWorkRerunReceipt {
  outcome: "Applied";
  revision: SequenceNumber;
  state: "Failed";
  childWorkId: DashedUuid;
}

@doc("The historical audit of a committed effect-free replacement.")
model LegacyWorkRerunAudit {
  @minLength(1)
  @maxLength(512)
  actor: string;
  action: LegacyWorkRerunAction;
  receipt: LegacyWorkRerunReceipt;
}

@doc("Names a job independently of CLR and TypeScript type names.")
model JobKeyV1 {
  service: Identifier;
  job: Identifier;
  version: SequenceNumber;
}

@doc("An application request for new work. The authenticated scope supplies the tenant and actor.")
model JobStartV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  deliveryKey: Identifier;
  inputSchema: Identifier;
  input: unknown;
}

@doc("Recover an accepted standalone start within the authenticated caller's tenant.")
model JobStartKeyV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  deliveryKey: Identifier;
}

@doc("Capabilities visible for one registered job and authenticated caller.")
model JobCapabilitiesV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  durable: boolean;
  @doc("Receipt retention in the invariant .NET TimeSpan constant format, [d.]hh:mm:ss[.fffffff].")
  @minLength(2)
  @maxLength(26)
  @pattern("^([0-9]{1,8}\\.)?([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{7})?(?![\\s\\S])")
  receiptRetention: string;
  dependencyLimits: boolean;
  externalWait: boolean;
  scheduling: boolean;
  management: boolean;
}

@doc("A portable job submission. Input is validated by the declared application schema.")
model JobRequestV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  tenantId: Identifier;
  invocationId: Identifier;
  operationKey: Identifier;
  generation: SequenceNumber;
  inputSchema: Identifier;
  input: unknown;
  admissionDeadline: UtcInstant;
}

@doc("Retained record of the decision that admitted a job.")
model ReceiptV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  tenantId: Identifier;
  invocationId: Identifier;
  operationKey: Identifier;
  workId: Identifier;
  generation: SequenceNumber;
  acceptedAt: UtcInstant;
  admissionDeadline: UtcInstant;
}

enum JobStateV1 {
  pending,
  running,
  succeeded,
  failed,
  cancelled,
  superseded,
  reviewRequired,
  waiting,
  retryScheduled,
  retryDue,
  unclassified,
}

@doc("The current state of an exact retained admission. Revision is zero until an outcome commits.")
model JobStatusV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  state: JobStateV1;
  revision: NonnegativeInteger;
}

@doc("One caller-owned batch item. Contains no other member identity or input.")
model BatchItemStatusV1 {
  schemaVersion: 1;
  status: JobStatusV1;
  batchId: Identifier;
  attempts: NonnegativeInteger;
  cancellationRequested: boolean;
  flushReason?: Identifier;
  eligibleAt?: UtcInstant;
  @maxLength(512)
  reason?: string;
}

@doc("An opaque continuation protected by the current host.")
@maxLength(512)
@pattern("^[A-Za-z0-9_-]+(?![\\s\\S])")
scalar WorkSearchCursor extends string;

@doc("Find retained work for a single exact workflow scope and generation.")
model JobScopeSearchV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  tenantId: Identifier;
  @minLength(1)
  @maxLength(512)
  scope: string;
  generation: SequenceNumber;
  admittedFrom: UtcInstant;
  admittedBefore: UtcInstant;
  @minValue(1)
  @maxValue(100)
  limit: integer;
  state?: JobStateV1;
  cursor?: WorkSearchCursor;
  @doc("Find work of every version of the job name. Each item carries its own version.")
  allVersions?: boolean;
}

@doc("A page of currently visible work from the requested exact scope.")
model JobScopeSearchPageV1 {
  schemaVersion: 1;
  @maxItems(100)
  items: JobStatusV1[];
  cursor?: WorkSearchCursor;
}

@doc("Find retained workflow work within one authorized physical allocation pool.")
model JobPoolSearchV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  tenantId: Identifier;
  physicalPool: Identifier;
  admittedFrom: UtcInstant;
  admittedBefore: UtcInstant;
  @minValue(1)
  @maxValue(100)
  limit: integer;
  state?: JobStateV1;
  cursor?: WorkSearchCursor;
  @doc("Find work of every version of the job name. Each item carries its own version.")
  allVersions?: boolean;
}

@doc("A newest-first page of currently visible work for the requested physical allocation pool.")
model JobPoolSearchPageV1 {
  schemaVersion: 1;
  physicalPool: Identifier;
  @maxItems(100)
  items: JobStatusV1[];
  cursor?: WorkSearchCursor;
}

@doc("A tenant's shared admission backlog and retained allocation states in one authorized physical pool.")
model JobTenantCountsV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  tenantId: Identifier;
  physicalPool: Identifier;
  reservedPending: NonnegativeInteger;
  admittedPending: NonnegativeInteger;
  running: NonnegativeInteger;
  reviewRequired: NonnegativeInteger;
  succeeded: NonnegativeInteger;
  failed: NonnegativeInteger;
  cancelled: NonnegativeInteger;
  superseded: NonnegativeInteger;
  waiting?: NonnegativeInteger;
  retryScheduled?: NonnegativeInteger;
  retryDue?: NonnegativeInteger;
  unclassified?: NonnegativeInteger;
}

@doc("The authorized tenant's backlog and retained work counts in one physical pool, across every job of the service.")
model PoolTenantCountsV1 {
  schemaVersion: 1;
  service: Identifier;
  tenantId: Identifier;
  physicalPool: Identifier;
  reservedPending: NonnegativeInteger;
  admittedPending: NonnegativeInteger;
  running: NonnegativeInteger;
  reviewRequired: NonnegativeInteger;
  succeeded: NonnegativeInteger;
  failed: NonnegativeInteger;
  cancelled: NonnegativeInteger;
  superseded: NonnegativeInteger;
  waiting: NonnegativeInteger;
  retryScheduled: NonnegativeInteger;
  retryDue: NonnegativeInteger;
  unclassified: NonnegativeInteger;
}

@doc("Whether the reading host can resume runs of an activation.")
enum WorkflowActivationStandingV1 {
  current,
  retained,
  notServed,
}

@doc("Unfinished runs of one workflow version on one activation.")
model WorkflowRunCensusEntryV1 {
  @doc("The pinned activation. Absent for runs started before activations existed.")
  activationId?: Sha256;
  graphDigest: Sha256;
  workflow: Identifier;
  workflowVersion: SequenceNumber;
  standing: WorkflowActivationStandingV1;
  unfinished: NonnegativeInteger;
  @doc("Runs that wait in a Delay node.")
  sleeping: NonnegativeInteger;
  @doc("Runs that wait for a signal.")
  awaitingSignal: NonnegativeInteger;
  @doc("Runs that wait for an approval.")
  awaitingApproval: NonnegativeInteger;
}

@doc("The unfinished runs of a service, grouped by activation and workflow version, for a drain before a graph change.")
model WorkflowRunCensusV1 {
  schemaVersion: 1;
  service: Identifier;
  @doc("The tenant read. Absent when the census covers every tenant.")
  tenantId?: Identifier;
  @doc("The activation read. Absent when the census covers every activation.")
  activationId?: Sha256;
  @maxItems(1000)
  entries: WorkflowRunCensusEntryV1[];
}

@doc("One committed operator decision for an authorized retained job admission.")
model JobActionAuditV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  decisionId: Identifier;
  @minLength(1)
  @maxLength(512)
  actor: string;
  @minLength(1)
  @maxLength(1024)
  decisionReason?: string;
  expectedRevision: NonnegativeInteger;
  committedRevision: SequenceNumber;
  outcome: OutcomeKindV1;
  recordedAt: UtcInstant;
}

@doc("A nonzero UUID in the hyphenated hexadecimal payload representation.")
@pattern("^(?!00000000-0000-0000-0000-000000000000)[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}(?![\\s\\S])")
scalar DashedUuid extends string;

@doc("The retained ancestry of an exact replacement work receipt.")
model JobRerunLineageWireV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  workId: DashedUuid;
  parentWorkId: DashedUuid;
  rootWorkId: DashedUuid;
}

@doc("The revision and reason of an operator's request to replace effect-free work.")
model JobEffectFreeRerunRequestWireV1 {
  @minValue(1)
  @maxValue(9007199254740990)
  expectedRevision: integer;
  @minLength(1)
  @maxLength(1024)
  reason: string;
}

@doc("The recorded result of a committed replacement decision.")
model JobEffectFreeRerunReceiptWireV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  parentWorkId: DashedUuid;
  childWorkId: DashedUuid;
  decisionId: DashedUuid;
  committedParentRevision: SequenceNumber;
}

enum JobAttemptEventKindV1 {
  claimed,
  expired,
}

@doc("A recorded lease grant or the expiration observed when a worker replaces it.")
model JobAttemptEventV1 {
  sequence: SequenceNumber;
  attempt: SequenceNumber;
  kind: JobAttemptEventKindV1;
  recordedAt: UtcInstant;
}

@doc("A bounded page of tracked attempt activity for one retained admission.")
model JobAttemptHistoryV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  @maxItems(200)
  entries: JobAttemptEventV1[];
  nextAfter?: SequenceNumber;
}

enum JobAttemptEventKindV2 {
  claimed,
  expired,
  finished,
}

@doc("A committed lease event. A finished event refers to its committed outcome revision.")
model JobAttemptEventV2 {
  sequence: SequenceNumber;
  attempt: SequenceNumber;
  kind: JobAttemptEventKindV2;
  recordedAt: UtcInstant;
  outcomeRevision?: SequenceNumber;
}

@doc("A bounded page of tracked lease activity and completion correlations for one retained admission.")
model JobAttemptHistoryV2 {
  schemaVersion: 2;
  receipt: ReceiptV1;
  @maxItems(200)
  entries: JobAttemptEventV2[];
  nextAfter?: SequenceNumber;
}

enum JobWorkerLaunchStateV1 {
  reserved,
  externalWait,
  closed,
  retired,
}

@doc("One persisted supervisor launch. Historical records can lack reservation or closure time.")
model JobWorkerLaunchV1 {
  launchId: Identifier;
  number: SequenceNumber;
  state: JobWorkerLaunchStateV1;
  reservedAt?: UtcInstant;
  closedAt?: UtcInstant;
  retryAt?: UtcInstant;
  outcome?: OutcomeKindV1;
}

@doc("A bounded page of supervisor launches for one retained admission, ordered by launch number.")
model JobWorkerLaunchHistoryV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  @maxItems(200)
  entries: JobWorkerLaunchV1[];
  nextAfter?: SequenceNumber;
}

@doc("The externally visible facts of a committed outcome revision.")
model JobOutcomeHistoryEntryV1 {
  revision: SequenceNumber;
  outcome: OutcomeKindV1;
  recordedAt: UtcInstant;
}

@doc("A bounded page of committed outcome revisions for one retained admission.")
model JobOutcomeHistoryV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  @maxItems(200)
  entries: JobOutcomeHistoryEntryV1[];
  nextAfter?: SequenceNumber;
}

@doc("Stable reference to immutable bytes. Credentials and expiring access URLs are supplied by deployment.")
model ArtifactRefV1 {
  schemaVersion: 1;
  location: ArtifactLocation;
  sha256: Sha256;
  mediaType: MediaType;
  length: NonnegativeInteger;
}

enum OutcomeKindV1 {
  succeeded,
  failed,
  cancelled,
  superseded,
  reviewRequired,
}

@doc("A committed disposition and revision for the matching workflow invocation.")
@extension("dependentRequired", #{ result: #["resultSchema"], resultSchema: #["result"] })
model JobResultV1 {
  schemaVersion: 1;
  job: JobKeyV1;
  tenantId: Identifier;
  invocationId: Identifier;
  workId: Identifier;
  generation: SequenceNumber;
  outcomeRevision: SequenceNumber;
  outcome: OutcomeKindV1;
  resultSchema?: Identifier;
  result?: unknown;
  artifact?: ArtifactRefV1;
  effectId?: Identifier;
  attemptId?: Identifier;
}

enum HostRoleV1 {
  coordinator,
  dispatcher,
  worker,
}

@doc("Portable named binding. The selected role receives only bindings it needs.")
model RoleBindingV1 {
  schemaVersion: 1;
  role: HostRoleV1;
  bindingId: Identifier;
  job?: JobKeyV1;
  inputSchema: Identifier;
  outputSchema: Identifier;
}

@doc("A distinct visit attempted to use an operation key already assigned to another invocation.")
model DispatchConflictV2 {
  schemaVersion: 2;
  kind: "operationKeyCollision";
  job: JobKeyV1;
  tenantId: Identifier;
  invocationId: Identifier;
  operationKey: Identifier;
  generation: SequenceNumber;
}

@doc("The external-job evidence committed with an original portable dispatch event.")
model ArchivedWorkWaitV1 {
  failures: NonnegativeInteger;
  waits: NonnegativeInteger;
  reason?: string;
  recheckAt?: UtcInstant;
  deadline?: UtcInstant;
  permitHeld: boolean;
  stopActor?: string;
  stopEvidence?: string;
}

@doc("One original Bifrost journal revision with source-native state and kind codes.")
model ArchivedWorkEventV1 {
  revision: SequenceNumber;
  kind: NonnegativeInteger;
  recordedAt: UtcInstant;
  attempts: NonnegativeInteger;
  previousState?: NonnegativeInteger;
  state: NonnegativeInteger;
  actionId?: DashedUuid;
  failureCode?: string;
  external?: ArchivedWorkWaitV1;
}

@doc("A page of original events identified by the database-bound source, tenant, pool and work.")
model ArchivedWorkHistoryV1 {
  schemaVersion: 1;
  sourceSchema: string;
  tenant: string;
  pool: string;
  workId: DashedUuid;
  workRevision: SequenceNumber;
  historyExpired: boolean;
  @maxItems(200)
  events: ArchivedWorkEventV1[];
  @doc("The missing migration evidence that prevents a replacement from this original record.")
  rerunUnavailableReason?: string;
}

@doc("The original audited action, including its committed decision and resulting work revision.")
model ArchivedWorkActionV1 {
  schemaVersion: 1;
  sourceSchema: string;
  tenant: string;
  pool: string;
  workId: DashedUuid;
  actionId: DashedUuid;
  kind: NonnegativeInteger;
  actor: string;
  reason: string;
  evidence?: string;
  expectedRevision?: NonnegativeInteger;
  disposition?: NonnegativeInteger;
  resultingRevision: SequenceNumber;
  state: NonnegativeInteger;
  childWorkId?: DashedUuid;
}

@doc("A native stop audit bound to the approved original work identity and its exact transfer revision.")
model ImportedWorkStopReceiptV1 {
  schemaVersion: 1;
  sourceSchema: string;
  tenant: string;
  pool: string;
  workId: DashedUuid;
  sourceRevision: SequenceNumber;
  audit: JobActionAuditV1;
}

@doc("A bounded query over one authorized original Bifrost work ledger.")
model ArchivedWorkSearchV1 {
  schemaVersion: 1;
  sourceSchema: string;
  tenant: string;
  pool: string;
  acceptedFrom: UtcInstant;
  acceptedBefore: UtcInstant;
  @minValue(1)
  @maxValue(100)
  limit: integer;
  state?: NonnegativeInteger;
  workClass?: NonnegativeInteger;
  jobType?: string;
  cursor?: WorkSearchCursor;
}

@doc("The original work identity, recorded class and current revision in one archived ledger.")
model ArchivedWorkSummaryV1 {
  workId: DashedUuid;
  acceptedAt: UtcInstant;
  workClass: NonnegativeInteger;
  state: NonnegativeInteger;
  revision: SequenceNumber;
  jobType?: string;
}

@doc("Original work identities from a bounded discovery query, ordered by acceptance time and ID.")
model ArchivedWorkPageV1 {
  schemaVersion: 1;
  sourceSchema: string;
  tenant: string;
  pool: string;
  @maxItems(100)
  items: ArchivedWorkSummaryV1[];
  cursor?: WorkSearchCursor;
}

@doc("The destination evidence reviewed for an exact authorized send.")
enum EffectObservationKindV1 { applied, provenNotApplied, unknownEvidence: "unknown" }

model EffectObservationV1 {
  kind: EffectObservationKindV1;
  @minLength(1) @maxLength(512) evidence: string;
  sendRevision?: NonnegativeInteger;
}

enum EffectReviewResolutionV1 { confirmResult, confirmNotApplied }

@extension("dependentRequired", #{ result: #["resultSchema"], resultSchema: #["result"] })
model EffectReviewCompletionV1 {
  resolution: EffectReviewResolutionV1;
  expectedWorkRevision: SequenceNumber;
  resultSchema?: Identifier;
  result?: unknown;
}

@doc("An operator decision with the exact case revision and optional typed work completion.")
model EffectReviewCommandV1 {
  schemaVersion: 1;
  expectedCaseRevision: SequenceNumber;
  @minLength(1) @maxLength(512) reason: string;
  observation: EffectObservationV1;
  completion?: EffectReviewCompletionV1;
}

@doc("The immutable receipt of one committed effect review decision.")
model EffectReviewReceiptV1 {
  schemaVersion: 1;
  tenant: Identifier;
  job: JobKeyV1;
  workId: DashedUuid;
  caseId: DashedUuid;
  decisionId: DashedUuid;
  caseRevision: SequenceNumber;
  workRevision?: SequenceNumber;
}

@doc("Scoped audit evidence of the committed decision on its original effect case.")
model EffectReviewAuditV1 {
  schemaVersion: 1;
  receipt: EffectReviewReceiptV1;
  actor: string;
  reason: string;
  observation: EffectObservationV1;
  recordedAt: UtcInstant;
}

@doc("External polling evidence retained under one original launch identity.")
model JobExternalWaitV1 {
  launchId: DashedUuid;
  number: SequenceNumber;
  @minLength(1) @maxLength(256) reason: string;
  observations: SequenceNumber;
  recheckAt?: UtcInstant;
  deadline: UtcInstant;
  closed: boolean;
}

@doc("A committed supervisor transition and retained dependency ownership at this revision.")
model JobDependencyTransitionV1 {
  revision: SequenceNumber;
  launch: SequenceNumber;
  recordedAt: UtcInstant;
  state: JobWorkerLaunchStateV1;
  permitHeld: boolean;
  waitCount: NonnegativeInteger;
}

@doc("Current retained permit ownership and the available immutable supervisor transitions for this receipt.")
model JobDependencyHistoryV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  permitHeld: boolean;
  @doc("False when existing launches predate transition recording.")
  recordedFromFirstLaunch: boolean;
  @maxItems(200) entries: JobDependencyTransitionV1[];
  nextAfter?: SequenceNumber;
}

@doc("A receipt-bound page of external waits, ordered by original launch number.")
model JobExternalWaitHistoryV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  @maxItems(200) entries: JobExternalWaitV1[];
  nextAfter?: SequenceNumber;
}

@doc("A committed mutation of one native durable work receipt. Each revision retains the state known at that mutation.")
model JobWorkHistoryEntryV1 {
  revision: SequenceNumber;
  kind: string;
  recordedAt: UtcInstant;
  state?: string;
  attempts?: NonnegativeInteger;
  failureCount?: NonnegativeInteger;
  waitCount?: NonnegativeInteger;
  waitReason?: string;
  nextEligibleAt?: UtcInstant;
  externalDeadline?: UtcInstant;
  dependencyPermitHeld?: boolean;
  decisionId?: DashedUuid;
  reconciledBy?: string;
  evidence?: string;
  failureCode?: string;
}

@doc("One work-scoped sequence across admission, lease, supervisor and outcome writes. Older work can have a partial recorded prefix.")
model JobWorkHistoryV1 {
  schemaVersion: 1;
  receipt: ReceiptV1;
  recordedFromAdmission: boolean;
  @maxItems(200) entries: JobWorkHistoryEntryV1[];
  nextAfter?: SequenceNumber;
}

@doc("A schedule operation scoped to the service, authenticated tenant and calendar.")
enum ScheduleOperatorActionV1 { register, replace, pause, resume, remove, trigger, state, occurrence, history, occurrences }

@doc("A schedule mutation or read. Target generations refer only to host-installed definitions.")
model ScheduleOperatorRequestV1 {
  schemaVersion: 1;
  service: string;
  tenant: string;
  schedule: string;
  action: ScheduleOperatorActionV1;
  targetGeneration?: SequenceNumber;
  expectedGeneration?: SequenceNumber;
  expectedRevision?: NonnegativeInteger;
  requestId?: string;
  occurrenceId?: string;
  after?: NonnegativeInteger;
  limit?: SequenceNumber;
  historyId?: DashedUuid;
  status?: ScheduleOccurrenceStatusV1;
  cursor?: string;
}

@doc("The last committed delivery disposition of a recorded occurrence.")
enum ScheduleOccurrenceStatusV1 { pending, delivered, needsReview, superseded, rejected, throttled }

@doc("A retained occurrence of the calendar, in any generation.")
model ScheduleOccurrenceV1 {
  occurrenceId: string;
  generation: SequenceNumber;
  nominalAt: UtcInstant;
  status: ScheduleOccurrenceStatusV1;
  workId?: DashedUuid;
  reason?: string;
}

@doc("A committed schedule change in the exact calendar's revision sequence.")
model ScheduleChangeV1 {
  sequence: SequenceNumber;
  kind: string;
  recordedAt: UtcInstant;
  generation: SequenceNumber;
  revision: NonnegativeInteger;
  occurrenceId?: string;
  workId?: DashedUuid;
  disposition?: string;
  missedCount?: NonnegativeInteger;
  missedPolicy?: string;
}

@doc("A tenant-bound schedule result with the version observed by that operation.")
model ScheduleOperatorReceiptV1 {
  schemaVersion: 1;
  service: string;
  tenant: string;
  schedule: string;
  action: ScheduleOperatorActionV1;
  outcome: string;
  generation?: SequenceNumber;
  revision?: NonnegativeInteger;
  lifecycle?: string;
  nextAt?: UtcInstant;
  occurrenceId?: string;
  workId?: DashedUuid;
  disposition?: string;
  through?: NonnegativeInteger;
  historyId?: DashedUuid;
  partialHistory?: boolean;
  @maxItems(100) changes?: ScheduleChangeV1[];
  @maxItems(100) occurrences?: ScheduleOccurrenceV1[];
  nextCursor?: string;
}

@doc("The exact installed calendar cadence. Durations use the invariant .NET constant duration format.")
model ScheduleCadenceV1 {
  kind: string;
  timeZone: string;
  cron?: string;
  interval?: string;
  at?: UtcInstant;
  jitterFraction?: string;
  minimumSpacing?: string;
  registrationId?: string;
  registrationVersion?: SequenceNumber;
  payloadJson?: string;
}

@doc("A snapshot of one discoverable calendar with its acknowledged occurrence checkpoint.")
model ScheduleDescriptorV1 {
  name: string;
  state: string;
  cadence: ScheduleCadenceV1;
  isRunning: boolean;
  generation: SequenceNumber;
  revision: NonnegativeInteger;
  lastFiredAt?: UtcInstant;
  nextFireAt?: UtcInstant;
  @doc("The tenant that owns the calendar. Set only in a page that lists every tenant of the service.")
  tenant?: string;
}

@doc("Select one named calendar or request a bounded ordinal page in the approved tenant and service.")
model ScheduleDiscoveryQueryV1 {
  schemaVersion: 1;
  service: string;
  tenant: string;
  name?: string;
  limit?: SequenceNumber;
  cursor?: string;
  @doc("List the service's calendars in every tenant, in (tenant, name) order. Needs a service-wide listing grant and no name. The tenant field names the caller's own tenant.")
  allTenants?: boolean;
}

@doc("A bounded page of authorized calendar descriptors. The opaque continuation is exclusive.")
model ScheduleDiscoveryPageV1 {
  schemaVersion: 1;
  service: string;
  tenant: string;
  @maxItems(100) items: ScheduleDescriptorV1[];
  cursor?: string;
}
