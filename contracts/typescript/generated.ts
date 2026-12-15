// Generated from main.tsp by scripts/generate.mjs.
import type { JsonValue } from "./json-value.js";

export interface ArchivedWorkActionV1 {
  readonly schemaVersion: 1;
  readonly sourceSchema: string;
  readonly tenant: string;
  readonly pool: string;
  readonly workId: DashedUuid;
  readonly actionId: DashedUuid;
  readonly kind: NonnegativeInteger;
  readonly actor: string;
  readonly reason: string;
  readonly evidence?: string;
  readonly expectedRevision?: NonnegativeInteger;
  readonly disposition?: NonnegativeInteger;
  readonly resultingRevision: SequenceNumber;
  readonly state: NonnegativeInteger;
  readonly childWorkId?: DashedUuid;
}

export interface ArchivedWorkEventV1 {
  readonly revision: SequenceNumber;
  readonly kind: NonnegativeInteger;
  readonly recordedAt: UtcInstant;
  readonly attempts: NonnegativeInteger;
  readonly previousState?: NonnegativeInteger;
  readonly state: NonnegativeInteger;
  readonly actionId?: DashedUuid;
  readonly failureCode?: string;
  readonly external?: ArchivedWorkWaitV1;
}

export interface ArchivedWorkHistoryV1 {
  readonly schemaVersion: 1;
  readonly sourceSchema: string;
  readonly tenant: string;
  readonly pool: string;
  readonly workId: DashedUuid;
  readonly workRevision: SequenceNumber;
  readonly historyExpired: boolean;
  readonly events: ReadonlyArray<ArchivedWorkEventV1>;
  readonly rerunUnavailableReason?: string;
}

export interface ArchivedWorkPageV1 {
  readonly schemaVersion: 1;
  readonly sourceSchema: string;
  readonly tenant: string;
  readonly pool: string;
  readonly items: ReadonlyArray<ArchivedWorkSummaryV1>;
  readonly cursor?: WorkSearchCursor;
}

export interface ArchivedWorkSearchV1 {
  readonly schemaVersion: 1;
  readonly sourceSchema: string;
  readonly tenant: string;
  readonly pool: string;
  readonly acceptedFrom: UtcInstant;
  readonly acceptedBefore: UtcInstant;
  readonly limit: number;
  readonly state?: NonnegativeInteger;
  readonly workClass?: NonnegativeInteger;
  readonly jobType?: string;
  readonly cursor?: WorkSearchCursor;
}

export interface ArchivedWorkSummaryV1 {
  readonly workId: DashedUuid;
  readonly acceptedAt: UtcInstant;
  readonly workClass: NonnegativeInteger;
  readonly state: NonnegativeInteger;
  readonly revision: SequenceNumber;
  readonly jobType?: string;
}

export interface ArchivedWorkWaitV1 {
  readonly failures: NonnegativeInteger;
  readonly waits: NonnegativeInteger;
  readonly reason?: string;
  readonly recheckAt?: UtcInstant;
  readonly deadline?: UtcInstant;
  readonly permitHeld: boolean;
  readonly stopActor?: string;
  readonly stopEvidence?: string;
}

export type ArtifactLocation = string;

export interface ArtifactRefV1 {
  readonly schemaVersion: 1;
  readonly location: ArtifactLocation;
  readonly sha256: Sha256;
  readonly mediaType: MediaType;
  readonly length: NonnegativeInteger;
}

export interface BatchItemStatusV1 {
  readonly schemaVersion: 1;
  readonly status: JobStatusV1;
  readonly batchId: Identifier;
  readonly attempts: NonnegativeInteger;
  readonly cancellationRequested: boolean;
  readonly flushReason?: Identifier;
  readonly eligibleAt?: UtcInstant;
  readonly reason?: string;
}

export type DashedUuid = string;

export interface DispatchConflictV2 {
  readonly schemaVersion: 2;
  readonly kind: "operationKeyCollision";
  readonly job: JobKeyV1;
  readonly tenantId: Identifier;
  readonly invocationId: Identifier;
  readonly operationKey: Identifier;
  readonly generation: SequenceNumber;
}

export type EffectObservationKindV1 = "applied" | "provenNotApplied" | "unknown";

export interface EffectObservationV1 {
  readonly kind: EffectObservationKindV1;
  readonly evidence: string;
  readonly sendRevision?: NonnegativeInteger;
}

export interface EffectReviewAuditV1 {
  readonly schemaVersion: 1;
  readonly receipt: EffectReviewReceiptV1;
  readonly actor: string;
  readonly reason: string;
  readonly observation: EffectObservationV1;
  readonly recordedAt: UtcInstant;
}

export interface EffectReviewCommandV1 {
  readonly schemaVersion: 1;
  readonly expectedCaseRevision: SequenceNumber;
  readonly reason: string;
  readonly observation: EffectObservationV1;
  readonly completion?: EffectReviewCompletionV1;
}

export interface EffectReviewCompletionV1 {
  readonly resolution: EffectReviewResolutionV1;
  readonly expectedWorkRevision: SequenceNumber;
  readonly resultSchema?: Identifier;
  readonly result?: JsonValue;
}

export interface EffectReviewReceiptV1 {
  readonly schemaVersion: 1;
  readonly tenant: Identifier;
  readonly job: JobKeyV1;
  readonly workId: DashedUuid;
  readonly caseId: DashedUuid;
  readonly decisionId: DashedUuid;
  readonly caseRevision: SequenceNumber;
  readonly workRevision?: SequenceNumber;
}

export type EffectReviewResolutionV1 = "confirmResult" | "confirmNotApplied";

export type HostRoleV1 = "coordinator" | "dispatcher" | "worker";

export type Identifier = string;

export interface ImportedWorkStopReceiptV1 {
  readonly schemaVersion: 1;
  readonly sourceSchema: string;
  readonly tenant: string;
  readonly pool: string;
  readonly workId: DashedUuid;
  readonly sourceRevision: SequenceNumber;
  readonly audit: JobActionAuditV1;
}

export interface JobActionAuditV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly decisionId: Identifier;
  readonly actor: string;
  readonly decisionReason?: string;
  readonly expectedRevision: NonnegativeInteger;
  readonly committedRevision: SequenceNumber;
  readonly outcome: OutcomeKindV1;
  readonly recordedAt: UtcInstant;
}

export type JobAttemptEventKindV1 = "claimed" | "expired";

export type JobAttemptEventKindV2 = "claimed" | "expired" | "finished";

export interface JobAttemptEventV1 {
  readonly sequence: SequenceNumber;
  readonly attempt: SequenceNumber;
  readonly kind: JobAttemptEventKindV1;
  readonly recordedAt: UtcInstant;
}

export interface JobAttemptEventV2 {
  readonly sequence: SequenceNumber;
  readonly attempt: SequenceNumber;
  readonly kind: JobAttemptEventKindV2;
  readonly recordedAt: UtcInstant;
  readonly outcomeRevision?: SequenceNumber;
}

export interface JobAttemptHistoryV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly entries: ReadonlyArray<JobAttemptEventV1>;
  readonly nextAfter?: SequenceNumber;
}

export interface JobAttemptHistoryV2 {
  readonly schemaVersion: 2;
  readonly receipt: ReceiptV1;
  readonly entries: ReadonlyArray<JobAttemptEventV2>;
  readonly nextAfter?: SequenceNumber;
}

export interface JobCapabilitiesV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly durable: boolean;
  readonly receiptRetention: string;
  readonly dependencyLimits: boolean;
  readonly externalWait: boolean;
  readonly scheduling: boolean;
  readonly management: boolean;
}

export interface JobDependencyHistoryV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly permitHeld: boolean;
  readonly recordedFromFirstLaunch: boolean;
  readonly entries: ReadonlyArray<JobDependencyTransitionV1>;
  readonly nextAfter?: SequenceNumber;
}

export interface JobDependencyTransitionV1 {
  readonly revision: SequenceNumber;
  readonly launch: SequenceNumber;
  readonly recordedAt: UtcInstant;
  readonly state: JobWorkerLaunchStateV1;
  readonly permitHeld: boolean;
  readonly waitCount: NonnegativeInteger;
}

export interface JobEffectFreeRerunReceiptWireV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly parentWorkId: DashedUuid;
  readonly childWorkId: DashedUuid;
  readonly decisionId: DashedUuid;
  readonly committedParentRevision: SequenceNumber;
}

export interface JobEffectFreeRerunRequestWireV1 {
  readonly expectedRevision: number;
  readonly reason: string;
}

export interface JobExternalWaitHistoryV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly entries: ReadonlyArray<JobExternalWaitV1>;
  readonly nextAfter?: SequenceNumber;
}

export interface JobExternalWaitV1 {
  readonly launchId: DashedUuid;
  readonly number: SequenceNumber;
  readonly reason: string;
  readonly observations: SequenceNumber;
  readonly recheckAt?: UtcInstant;
  readonly deadline: UtcInstant;
  readonly closed: boolean;
}

export interface JobKeyV1 {
  readonly service: Identifier;
  readonly job: Identifier;
  readonly version: SequenceNumber;
}

export interface JobOutcomeHistoryEntryV1 {
  readonly revision: SequenceNumber;
  readonly outcome: OutcomeKindV1;
  readonly recordedAt: UtcInstant;
}

export interface JobOutcomeHistoryV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly entries: ReadonlyArray<JobOutcomeHistoryEntryV1>;
  readonly nextAfter?: SequenceNumber;
}

export interface JobPoolSearchPageV1 {
  readonly schemaVersion: 1;
  readonly physicalPool: Identifier;
  readonly items: ReadonlyArray<JobStatusV1>;
  readonly cursor?: WorkSearchCursor;
}

export interface JobPoolSearchV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly tenantId: Identifier;
  readonly physicalPool: Identifier;
  readonly admittedFrom: UtcInstant;
  readonly admittedBefore: UtcInstant;
  readonly limit: number;
  readonly state?: JobStateV1;
  readonly cursor?: WorkSearchCursor;
  readonly allVersions?: boolean;
}

export interface JobRequestV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly tenantId: Identifier;
  readonly invocationId: Identifier;
  readonly operationKey: Identifier;
  readonly generation: SequenceNumber;
  readonly inputSchema: Identifier;
  readonly input: JsonValue;
  readonly admissionDeadline: UtcInstant;
}

export interface JobRerunLineageWireV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly workId: DashedUuid;
  readonly parentWorkId: DashedUuid;
  readonly rootWorkId: DashedUuid;
}

export interface JobResultV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly tenantId: Identifier;
  readonly invocationId: Identifier;
  readonly workId: Identifier;
  readonly generation: SequenceNumber;
  readonly outcomeRevision: SequenceNumber;
  readonly outcome: OutcomeKindV1;
  readonly resultSchema?: Identifier;
  readonly result?: JsonValue;
  readonly artifact?: ArtifactRefV1;
  readonly effectId?: Identifier;
  readonly attemptId?: Identifier;
}

export interface JobScopeSearchPageV1 {
  readonly schemaVersion: 1;
  readonly items: ReadonlyArray<JobStatusV1>;
  readonly cursor?: WorkSearchCursor;
}

export interface JobScopeSearchV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly tenantId: Identifier;
  readonly scope: string;
  readonly generation: SequenceNumber;
  readonly admittedFrom: UtcInstant;
  readonly admittedBefore: UtcInstant;
  readonly limit: number;
  readonly state?: JobStateV1;
  readonly cursor?: WorkSearchCursor;
  readonly allVersions?: boolean;
}

export interface JobStartKeyV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly deliveryKey: Identifier;
}

export interface JobStartV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly deliveryKey: Identifier;
  readonly inputSchema: Identifier;
  readonly input: JsonValue;
}

export type JobStateV1 = "pending" | "running" | "succeeded" | "failed" | "cancelled" | "superseded" | "reviewRequired" | "waiting" | "retryScheduled" | "retryDue" | "unclassified";

export interface JobStatusV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly state: JobStateV1;
  readonly revision: NonnegativeInteger;
}

export interface JobTenantCountsV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly tenantId: Identifier;
  readonly physicalPool: Identifier;
  readonly reservedPending: NonnegativeInteger;
  readonly admittedPending: NonnegativeInteger;
  readonly running: NonnegativeInteger;
  readonly reviewRequired: NonnegativeInteger;
  readonly succeeded: NonnegativeInteger;
  readonly failed: NonnegativeInteger;
  readonly cancelled: NonnegativeInteger;
  readonly superseded: NonnegativeInteger;
  readonly waiting?: NonnegativeInteger;
  readonly retryScheduled?: NonnegativeInteger;
  readonly retryDue?: NonnegativeInteger;
  readonly unclassified?: NonnegativeInteger;
}

export interface JobWorkHistoryEntryV1 {
  readonly revision: SequenceNumber;
  readonly kind: string;
  readonly recordedAt: UtcInstant;
  readonly state?: string;
  readonly attempts?: NonnegativeInteger;
  readonly failureCount?: NonnegativeInteger;
  readonly waitCount?: NonnegativeInteger;
  readonly waitReason?: string;
  readonly nextEligibleAt?: UtcInstant;
  readonly externalDeadline?: UtcInstant;
  readonly dependencyPermitHeld?: boolean;
  readonly decisionId?: DashedUuid;
  readonly reconciledBy?: string;
  readonly evidence?: string;
  readonly failureCode?: string;
}

export interface JobWorkHistoryV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly recordedFromAdmission: boolean;
  readonly entries: ReadonlyArray<JobWorkHistoryEntryV1>;
  readonly nextAfter?: SequenceNumber;
}

export interface JobWorkerLaunchHistoryV1 {
  readonly schemaVersion: 1;
  readonly receipt: ReceiptV1;
  readonly entries: ReadonlyArray<JobWorkerLaunchV1>;
  readonly nextAfter?: SequenceNumber;
}

export type JobWorkerLaunchStateV1 = "reserved" | "externalWait" | "closed" | "retired";

export interface JobWorkerLaunchV1 {
  readonly launchId: Identifier;
  readonly number: SequenceNumber;
  readonly state: JobWorkerLaunchStateV1;
  readonly reservedAt?: UtcInstant;
  readonly closedAt?: UtcInstant;
  readonly retryAt?: UtcInstant;
  readonly outcome?: OutcomeKindV1;
}

export interface LegacyWorkRerunAction {
  readonly actionId: DashedUuid;
  readonly kind: "Rerun";
  readonly reason: string;
  readonly expectedRevision: SequenceNumber;
}

export interface LegacyWorkRerunAudit {
  readonly actor: string;
  readonly action: LegacyWorkRerunAction;
  readonly receipt: LegacyWorkRerunReceipt;
}

export interface LegacyWorkRerunReceipt {
  readonly outcome: "Applied";
  readonly revision: SequenceNumber;
  readonly state: "Failed";
  readonly childWorkId: DashedUuid;
}

export type LegacyWorkState = "Pending" | "Running" | "Succeeded" | "Failed" | "NeedsReview" | "Cancelled";

export interface LegacyWorkStatusV2 {
  readonly workId: DashedUuid;
  readonly state: LegacyWorkState;
  readonly attempts: NonnegativeInteger;
  readonly acceptedAt: UtcInstant;
  readonly jobType: Identifier;
  readonly cancellationRequested: boolean;
  readonly revision: NonnegativeInteger;
  readonly parentWorkId?: DashedUuid;
  readonly rootWorkId?: DashedUuid;
}

export interface LegacyWorkStopAction {
  readonly actionId: DashedUuid;
  readonly kind: "Cancel";
  readonly reason: string;
}

export interface LegacyWorkStopAudit {
  readonly actor: string;
  readonly action: LegacyWorkStopAction;
  readonly receipt: LegacyWorkStopReceipt;
}

export interface LegacyWorkStopReceipt {
  readonly outcome: "Applied";
  readonly revision: SequenceNumber;
  readonly state: LegacyWorkStopState;
}

export type LegacyWorkStopState = "Cancelled" | "NeedsReview";

export type MediaType = string;

export type NonnegativeInteger = number;

export type OutcomeKindV1 = "succeeded" | "failed" | "cancelled" | "superseded" | "reviewRequired";

export interface PoolTenantCountsV1 {
  readonly schemaVersion: 1;
  readonly service: Identifier;
  readonly tenantId: Identifier;
  readonly physicalPool: Identifier;
  readonly reservedPending: NonnegativeInteger;
  readonly admittedPending: NonnegativeInteger;
  readonly running: NonnegativeInteger;
  readonly reviewRequired: NonnegativeInteger;
  readonly succeeded: NonnegativeInteger;
  readonly failed: NonnegativeInteger;
  readonly cancelled: NonnegativeInteger;
  readonly superseded: NonnegativeInteger;
  readonly waiting: NonnegativeInteger;
  readonly retryScheduled: NonnegativeInteger;
  readonly retryDue: NonnegativeInteger;
  readonly unclassified: NonnegativeInteger;
}

export interface ReceiptV1 {
  readonly schemaVersion: 1;
  readonly job: JobKeyV1;
  readonly tenantId: Identifier;
  readonly invocationId: Identifier;
  readonly operationKey: Identifier;
  readonly workId: Identifier;
  readonly generation: SequenceNumber;
  readonly acceptedAt: UtcInstant;
  readonly admissionDeadline: UtcInstant;
}

export interface RoleBindingV1 {
  readonly schemaVersion: 1;
  readonly role: HostRoleV1;
  readonly bindingId: Identifier;
  readonly job?: JobKeyV1;
  readonly inputSchema: Identifier;
  readonly outputSchema: Identifier;
}

export interface ScheduleCadenceV1 {
  readonly kind: string;
  readonly timeZone: string;
  readonly cron?: string;
  readonly interval?: string;
  readonly at?: UtcInstant;
  readonly jitterFraction?: string;
  readonly minimumSpacing?: string;
  readonly registrationId?: string;
  readonly registrationVersion?: SequenceNumber;
  readonly payloadJson?: string;
}

export interface ScheduleChangeV1 {
  readonly sequence: SequenceNumber;
  readonly kind: string;
  readonly recordedAt: UtcInstant;
  readonly generation: SequenceNumber;
  readonly revision: NonnegativeInteger;
  readonly occurrenceId?: string;
  readonly workId?: DashedUuid;
  readonly disposition?: string;
  readonly missedCount?: NonnegativeInteger;
  readonly missedPolicy?: string;
}

export interface ScheduleDescriptorV1 {
  readonly name: string;
  readonly state: string;
  readonly cadence: ScheduleCadenceV1;
  readonly isRunning: boolean;
  readonly generation: SequenceNumber;
  readonly revision: NonnegativeInteger;
  readonly lastFiredAt?: UtcInstant;
  readonly nextFireAt?: UtcInstant;
  readonly tenant?: string;
}

export interface ScheduleDiscoveryPageV1 {
  readonly schemaVersion: 1;
  readonly service: string;
  readonly tenant: string;
  readonly items: ReadonlyArray<ScheduleDescriptorV1>;
  readonly cursor?: string;
}

export interface ScheduleDiscoveryQueryV1 {
  readonly schemaVersion: 1;
  readonly service: string;
  readonly tenant: string;
  readonly name?: string;
  readonly limit?: SequenceNumber;
  readonly cursor?: string;
  readonly allTenants?: boolean;
}

export type ScheduleOccurrenceStatusV1 = "pending" | "delivered" | "needsReview" | "superseded" | "rejected" | "throttled";

export interface ScheduleOccurrenceV1 {
  readonly occurrenceId: string;
  readonly generation: SequenceNumber;
  readonly nominalAt: UtcInstant;
  readonly status: ScheduleOccurrenceStatusV1;
  readonly workId?: DashedUuid;
  readonly reason?: string;
}

export type ScheduleOperatorActionV1 = "register" | "replace" | "pause" | "resume" | "remove" | "trigger" | "state" | "occurrence" | "history" | "occurrences";

export interface ScheduleOperatorReceiptV1 {
  readonly schemaVersion: 1;
  readonly service: string;
  readonly tenant: string;
  readonly schedule: string;
  readonly action: ScheduleOperatorActionV1;
  readonly outcome: string;
  readonly generation?: SequenceNumber;
  readonly revision?: NonnegativeInteger;
  readonly lifecycle?: string;
  readonly nextAt?: UtcInstant;
  readonly occurrenceId?: string;
  readonly workId?: DashedUuid;
  readonly disposition?: string;
  readonly through?: NonnegativeInteger;
  readonly historyId?: DashedUuid;
  readonly partialHistory?: boolean;
  readonly changes?: ReadonlyArray<ScheduleChangeV1>;
  readonly occurrences?: ReadonlyArray<ScheduleOccurrenceV1>;
  readonly nextCursor?: string;
}

export interface ScheduleOperatorRequestV1 {
  readonly schemaVersion: 1;
  readonly service: string;
  readonly tenant: string;
  readonly schedule: string;
  readonly action: ScheduleOperatorActionV1;
  readonly targetGeneration?: SequenceNumber;
  readonly expectedGeneration?: SequenceNumber;
  readonly expectedRevision?: NonnegativeInteger;
  readonly requestId?: string;
  readonly occurrenceId?: string;
  readonly after?: NonnegativeInteger;
  readonly limit?: SequenceNumber;
  readonly historyId?: DashedUuid;
  readonly status?: ScheduleOccurrenceStatusV1;
  readonly cursor?: string;
}

export type SequenceNumber = number;

export type Sha256 = string;

export type UtcInstant = string;

export type WorkSearchCursor = string;

export type WorkflowActivationStandingV1 = "current" | "retained" | "notServed";

export interface WorkflowRunCensusEntryV1 {
  readonly activationId?: Sha256;
  readonly graphDigest: Sha256;
  readonly workflow: Identifier;
  readonly workflowVersion: SequenceNumber;
  readonly standing: WorkflowActivationStandingV1;
  readonly unfinished: NonnegativeInteger;
  readonly sleeping: NonnegativeInteger;
  readonly awaitingSignal: NonnegativeInteger;
  readonly awaitingApproval: NonnegativeInteger;
}

export interface WorkflowRunCensusV1 {
  readonly schemaVersion: 1;
  readonly service: Identifier;
  readonly tenantId?: Identifier;
  readonly activationId?: Sha256;
  readonly entries: ReadonlyArray<WorkflowRunCensusEntryV1>;
}

export interface WireTypes {
  readonly ArchivedWorkActionV1: ArchivedWorkActionV1;
  readonly ArchivedWorkEventV1: ArchivedWorkEventV1;
  readonly ArchivedWorkHistoryV1: ArchivedWorkHistoryV1;
  readonly ArchivedWorkPageV1: ArchivedWorkPageV1;
  readonly ArchivedWorkSearchV1: ArchivedWorkSearchV1;
  readonly ArchivedWorkSummaryV1: ArchivedWorkSummaryV1;
  readonly ArchivedWorkWaitV1: ArchivedWorkWaitV1;
  readonly ArtifactRefV1: ArtifactRefV1;
  readonly BatchItemStatusV1: BatchItemStatusV1;
  readonly DispatchConflictV2: DispatchConflictV2;
  readonly EffectObservationKindV1: EffectObservationKindV1;
  readonly EffectObservationV1: EffectObservationV1;
  readonly EffectReviewAuditV1: EffectReviewAuditV1;
  readonly EffectReviewCommandV1: EffectReviewCommandV1;
  readonly EffectReviewCompletionV1: EffectReviewCompletionV1;
  readonly EffectReviewReceiptV1: EffectReviewReceiptV1;
  readonly EffectReviewResolutionV1: EffectReviewResolutionV1;
  readonly HostRoleV1: HostRoleV1;
  readonly ImportedWorkStopReceiptV1: ImportedWorkStopReceiptV1;
  readonly JobActionAuditV1: JobActionAuditV1;
  readonly JobAttemptEventKindV1: JobAttemptEventKindV1;
  readonly JobAttemptEventKindV2: JobAttemptEventKindV2;
  readonly JobAttemptEventV1: JobAttemptEventV1;
  readonly JobAttemptEventV2: JobAttemptEventV2;
  readonly JobAttemptHistoryV1: JobAttemptHistoryV1;
  readonly JobAttemptHistoryV2: JobAttemptHistoryV2;
  readonly JobCapabilitiesV1: JobCapabilitiesV1;
  readonly JobDependencyHistoryV1: JobDependencyHistoryV1;
  readonly JobDependencyTransitionV1: JobDependencyTransitionV1;
  readonly JobEffectFreeRerunReceiptWireV1: JobEffectFreeRerunReceiptWireV1;
  readonly JobEffectFreeRerunRequestWireV1: JobEffectFreeRerunRequestWireV1;
  readonly JobExternalWaitHistoryV1: JobExternalWaitHistoryV1;
  readonly JobExternalWaitV1: JobExternalWaitV1;
  readonly JobKeyV1: JobKeyV1;
  readonly JobOutcomeHistoryEntryV1: JobOutcomeHistoryEntryV1;
  readonly JobOutcomeHistoryV1: JobOutcomeHistoryV1;
  readonly JobPoolSearchPageV1: JobPoolSearchPageV1;
  readonly JobPoolSearchV1: JobPoolSearchV1;
  readonly JobRequestV1: JobRequestV1;
  readonly JobRerunLineageWireV1: JobRerunLineageWireV1;
  readonly JobResultV1: JobResultV1;
  readonly JobScopeSearchPageV1: JobScopeSearchPageV1;
  readonly JobScopeSearchV1: JobScopeSearchV1;
  readonly JobStartKeyV1: JobStartKeyV1;
  readonly JobStartV1: JobStartV1;
  readonly JobStateV1: JobStateV1;
  readonly JobStatusV1: JobStatusV1;
  readonly JobTenantCountsV1: JobTenantCountsV1;
  readonly JobWorkHistoryEntryV1: JobWorkHistoryEntryV1;
  readonly JobWorkHistoryV1: JobWorkHistoryV1;
  readonly JobWorkerLaunchHistoryV1: JobWorkerLaunchHistoryV1;
  readonly JobWorkerLaunchStateV1: JobWorkerLaunchStateV1;
  readonly JobWorkerLaunchV1: JobWorkerLaunchV1;
  readonly LegacyWorkRerunAction: LegacyWorkRerunAction;
  readonly LegacyWorkRerunAudit: LegacyWorkRerunAudit;
  readonly LegacyWorkRerunReceipt: LegacyWorkRerunReceipt;
  readonly LegacyWorkState: LegacyWorkState;
  readonly LegacyWorkStatusV2: LegacyWorkStatusV2;
  readonly LegacyWorkStopAction: LegacyWorkStopAction;
  readonly LegacyWorkStopAudit: LegacyWorkStopAudit;
  readonly LegacyWorkStopReceipt: LegacyWorkStopReceipt;
  readonly LegacyWorkStopState: LegacyWorkStopState;
  readonly OutcomeKindV1: OutcomeKindV1;
  readonly PoolTenantCountsV1: PoolTenantCountsV1;
  readonly ReceiptV1: ReceiptV1;
  readonly RoleBindingV1: RoleBindingV1;
  readonly ScheduleCadenceV1: ScheduleCadenceV1;
  readonly ScheduleChangeV1: ScheduleChangeV1;
  readonly ScheduleDescriptorV1: ScheduleDescriptorV1;
  readonly ScheduleDiscoveryPageV1: ScheduleDiscoveryPageV1;
  readonly ScheduleDiscoveryQueryV1: ScheduleDiscoveryQueryV1;
  readonly ScheduleOccurrenceStatusV1: ScheduleOccurrenceStatusV1;
  readonly ScheduleOccurrenceV1: ScheduleOccurrenceV1;
  readonly ScheduleOperatorActionV1: ScheduleOperatorActionV1;
  readonly ScheduleOperatorReceiptV1: ScheduleOperatorReceiptV1;
  readonly ScheduleOperatorRequestV1: ScheduleOperatorRequestV1;
  readonly WorkflowActivationStandingV1: WorkflowActivationStandingV1;
  readonly WorkflowRunCensusEntryV1: WorkflowRunCensusEntryV1;
  readonly WorkflowRunCensusV1: WorkflowRunCensusV1;
}

export const schemaIds = {
  ArchivedWorkActionV1: "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkActionV1.json",
  ArchivedWorkEventV1: "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkEventV1.json",
  ArchivedWorkHistoryV1: "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkHistoryV1.json",
  ArchivedWorkPageV1: "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkPageV1.json",
  ArchivedWorkSearchV1: "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkSearchV1.json",
  ArchivedWorkSummaryV1: "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkSummaryV1.json",
  ArchivedWorkWaitV1: "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkWaitV1.json",
  ArtifactRefV1: "https://schemas.lvlup.software/bifrost/v1/ArtifactRefV1.json",
  BatchItemStatusV1: "https://schemas.lvlup.software/bifrost/v1/BatchItemStatusV1.json",
  DispatchConflictV2: "https://schemas.lvlup.software/bifrost/v1/DispatchConflictV2.json",
  EffectObservationKindV1: "https://schemas.lvlup.software/bifrost/v1/EffectObservationKindV1.json",
  EffectObservationV1: "https://schemas.lvlup.software/bifrost/v1/EffectObservationV1.json",
  EffectReviewAuditV1: "https://schemas.lvlup.software/bifrost/v1/EffectReviewAuditV1.json",
  EffectReviewCommandV1: "https://schemas.lvlup.software/bifrost/v1/EffectReviewCommandV1.json",
  EffectReviewCompletionV1: "https://schemas.lvlup.software/bifrost/v1/EffectReviewCompletionV1.json",
  EffectReviewReceiptV1: "https://schemas.lvlup.software/bifrost/v1/EffectReviewReceiptV1.json",
  EffectReviewResolutionV1: "https://schemas.lvlup.software/bifrost/v1/EffectReviewResolutionV1.json",
  HostRoleV1: "https://schemas.lvlup.software/bifrost/v1/HostRoleV1.json",
  ImportedWorkStopReceiptV1: "https://schemas.lvlup.software/bifrost/v1/ImportedWorkStopReceiptV1.json",
  JobActionAuditV1: "https://schemas.lvlup.software/bifrost/v1/JobActionAuditV1.json",
  JobAttemptEventKindV1: "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventKindV1.json",
  JobAttemptEventKindV2: "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventKindV2.json",
  JobAttemptEventV1: "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventV1.json",
  JobAttemptEventV2: "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventV2.json",
  JobAttemptHistoryV1: "https://schemas.lvlup.software/bifrost/v1/JobAttemptHistoryV1.json",
  JobAttemptHistoryV2: "https://schemas.lvlup.software/bifrost/v1/JobAttemptHistoryV2.json",
  JobCapabilitiesV1: "https://schemas.lvlup.software/bifrost/v1/JobCapabilitiesV1.json",
  JobDependencyHistoryV1: "https://schemas.lvlup.software/bifrost/v1/JobDependencyHistoryV1.json",
  JobDependencyTransitionV1: "https://schemas.lvlup.software/bifrost/v1/JobDependencyTransitionV1.json",
  JobEffectFreeRerunReceiptWireV1: "https://schemas.lvlup.software/bifrost/v1/JobEffectFreeRerunReceiptWireV1.json",
  JobEffectFreeRerunRequestWireV1: "https://schemas.lvlup.software/bifrost/v1/JobEffectFreeRerunRequestWireV1.json",
  JobExternalWaitHistoryV1: "https://schemas.lvlup.software/bifrost/v1/JobExternalWaitHistoryV1.json",
  JobExternalWaitV1: "https://schemas.lvlup.software/bifrost/v1/JobExternalWaitV1.json",
  JobKeyV1: "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json",
  JobOutcomeHistoryEntryV1: "https://schemas.lvlup.software/bifrost/v1/JobOutcomeHistoryEntryV1.json",
  JobOutcomeHistoryV1: "https://schemas.lvlup.software/bifrost/v1/JobOutcomeHistoryV1.json",
  JobPoolSearchPageV1: "https://schemas.lvlup.software/bifrost/v1/JobPoolSearchPageV1.json",
  JobPoolSearchV1: "https://schemas.lvlup.software/bifrost/v1/JobPoolSearchV1.json",
  JobRequestV1: "https://schemas.lvlup.software/bifrost/v1/JobRequestV1.json",
  JobRerunLineageWireV1: "https://schemas.lvlup.software/bifrost/v1/JobRerunLineageWireV1.json",
  JobResultV1: "https://schemas.lvlup.software/bifrost/v1/JobResultV1.json",
  JobScopeSearchPageV1: "https://schemas.lvlup.software/bifrost/v1/JobScopeSearchPageV1.json",
  JobScopeSearchV1: "https://schemas.lvlup.software/bifrost/v1/JobScopeSearchV1.json",
  JobStartKeyV1: "https://schemas.lvlup.software/bifrost/v1/JobStartKeyV1.json",
  JobStartV1: "https://schemas.lvlup.software/bifrost/v1/JobStartV1.json",
  JobStateV1: "https://schemas.lvlup.software/bifrost/v1/JobStateV1.json",
  JobStatusV1: "https://schemas.lvlup.software/bifrost/v1/JobStatusV1.json",
  JobTenantCountsV1: "https://schemas.lvlup.software/bifrost/v1/JobTenantCountsV1.json",
  JobWorkHistoryEntryV1: "https://schemas.lvlup.software/bifrost/v1/JobWorkHistoryEntryV1.json",
  JobWorkHistoryV1: "https://schemas.lvlup.software/bifrost/v1/JobWorkHistoryV1.json",
  JobWorkerLaunchHistoryV1: "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchHistoryV1.json",
  JobWorkerLaunchStateV1: "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchStateV1.json",
  JobWorkerLaunchV1: "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchV1.json",
  LegacyWorkRerunAction: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunAction.json",
  LegacyWorkRerunAudit: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunAudit.json",
  LegacyWorkRerunReceipt: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunReceipt.json",
  LegacyWorkState: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkState.json",
  LegacyWorkStatusV2: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStatusV2.json",
  LegacyWorkStopAction: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopAction.json",
  LegacyWorkStopAudit: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopAudit.json",
  LegacyWorkStopReceipt: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopReceipt.json",
  LegacyWorkStopState: "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopState.json",
  OutcomeKindV1: "https://schemas.lvlup.software/bifrost/v1/OutcomeKindV1.json",
  PoolTenantCountsV1: "https://schemas.lvlup.software/bifrost/v1/PoolTenantCountsV1.json",
  ReceiptV1: "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json",
  RoleBindingV1: "https://schemas.lvlup.software/bifrost/v1/RoleBindingV1.json",
  ScheduleCadenceV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleCadenceV1.json",
  ScheduleChangeV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleChangeV1.json",
  ScheduleDescriptorV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleDescriptorV1.json",
  ScheduleDiscoveryPageV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleDiscoveryPageV1.json",
  ScheduleDiscoveryQueryV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleDiscoveryQueryV1.json",
  ScheduleOccurrenceStatusV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleOccurrenceStatusV1.json",
  ScheduleOccurrenceV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleOccurrenceV1.json",
  ScheduleOperatorActionV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorActionV1.json",
  ScheduleOperatorReceiptV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorReceiptV1.json",
  ScheduleOperatorRequestV1: "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorRequestV1.json",
  WorkflowActivationStandingV1: "https://schemas.lvlup.software/bifrost/v1/WorkflowActivationStandingV1.json",
  WorkflowRunCensusEntryV1: "https://schemas.lvlup.software/bifrost/v1/WorkflowRunCensusEntryV1.json",
  WorkflowRunCensusV1: "https://schemas.lvlup.software/bifrost/v1/WorkflowRunCensusV1.json",
} as const;

export const schemaDocuments = {
  "ArchivedWorkActionV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkActionV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "sourceSchema": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "pool": {
        "type": "string"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "actionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "kind": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "actor": {
        "type": "string"
      },
      "reason": {
        "type": "string"
      },
      "evidence": {
        "type": "string"
      },
      "expectedRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "disposition": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "resultingRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "childWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      }
    },
    "required": [
      "schemaVersion",
      "sourceSchema",
      "tenant",
      "pool",
      "workId",
      "actionId",
      "kind",
      "actor",
      "reason",
      "resultingRevision",
      "state"
    ],
    "description": "The original audited action, including its committed decision and resulting work revision.",
    "additionalProperties": false
  },
  "ArchivedWorkEventV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkEventV1.json",
    "type": "object",
    "properties": {
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "kind": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "attempts": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "previousState": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "actionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "failureCode": {
        "type": "string"
      },
      "external": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkWaitV1.json"
      }
    },
    "required": [
      "revision",
      "kind",
      "recordedAt",
      "attempts",
      "state"
    ],
    "description": "One original Bifrost journal revision with source-native state and kind codes.",
    "additionalProperties": false
  },
  "ArchivedWorkHistoryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkHistoryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "sourceSchema": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "pool": {
        "type": "string"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "workRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "historyExpired": {
        "type": "boolean"
      },
      "events": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkEventV1.json"
        },
        "maxItems": 200
      },
      "rerunUnavailableReason": {
        "type": "string",
        "description": "The missing migration evidence that prevents a replacement from this original record."
      }
    },
    "required": [
      "schemaVersion",
      "sourceSchema",
      "tenant",
      "pool",
      "workId",
      "workRevision",
      "historyExpired",
      "events"
    ],
    "description": "A page of original events identified by the database-bound source, tenant, pool and work.",
    "additionalProperties": false
  },
  "ArchivedWorkPageV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkPageV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "sourceSchema": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "pool": {
        "type": "string"
      },
      "items": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkSummaryV1.json"
        },
        "maxItems": 100
      },
      "cursor": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkSearchCursor.json"
      }
    },
    "required": [
      "schemaVersion",
      "sourceSchema",
      "tenant",
      "pool",
      "items"
    ],
    "description": "Original work identities from a bounded discovery query, ordered by acceptance time and ID.",
    "additionalProperties": false
  },
  "ArchivedWorkSearchV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkSearchV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "sourceSchema": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "pool": {
        "type": "string"
      },
      "acceptedFrom": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "acceptedBefore": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "limit": {
        "type": "integer",
        "minimum": 1,
        "maximum": 100
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "workClass": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "jobType": {
        "type": "string"
      },
      "cursor": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkSearchCursor.json"
      }
    },
    "required": [
      "schemaVersion",
      "sourceSchema",
      "tenant",
      "pool",
      "acceptedFrom",
      "acceptedBefore",
      "limit"
    ],
    "description": "A bounded query over one authorized original Bifrost work ledger.",
    "additionalProperties": false
  },
  "ArchivedWorkSummaryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkSummaryV1.json",
    "type": "object",
    "properties": {
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "acceptedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "workClass": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "jobType": {
        "type": "string"
      }
    },
    "required": [
      "workId",
      "acceptedAt",
      "workClass",
      "state",
      "revision"
    ],
    "description": "The original work identity, recorded class and current revision in one archived ledger.",
    "additionalProperties": false
  },
  "ArchivedWorkWaitV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArchivedWorkWaitV1.json",
    "type": "object",
    "properties": {
      "failures": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "waits": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "reason": {
        "type": "string"
      },
      "recheckAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "deadline": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "permitHeld": {
        "type": "boolean"
      },
      "stopActor": {
        "type": "string"
      },
      "stopEvidence": {
        "type": "string"
      }
    },
    "required": [
      "failures",
      "waits",
      "permitHeld"
    ],
    "description": "The external-job evidence committed with an original portable dispatch event.",
    "additionalProperties": false
  },
  "ArtifactLocation": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArtifactLocation.json",
    "type": "string",
    "minLength": 1,
    "maxLength": 2048,
    "description": "An opaque artifact location assigned by the storage provider."
  },
  "ArtifactRefV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ArtifactRefV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "location": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ArtifactLocation.json"
      },
      "sha256": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Sha256.json"
      },
      "mediaType": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/MediaType.json"
      },
      "length": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      }
    },
    "required": [
      "schemaVersion",
      "location",
      "sha256",
      "mediaType",
      "length"
    ],
    "description": "Stable reference to immutable bytes. Credentials and expiring access URLs are supplied by deployment.",
    "additionalProperties": false
  },
  "BatchItemStatusV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/BatchItemStatusV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "status": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobStatusV1.json"
      },
      "batchId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "attempts": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "cancellationRequested": {
        "type": "boolean"
      },
      "flushReason": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "eligibleAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "reason": {
        "type": "string",
        "maxLength": 512
      }
    },
    "required": [
      "schemaVersion",
      "status",
      "batchId",
      "attempts",
      "cancellationRequested"
    ],
    "description": "One caller-owned batch item. Contains no other member identity or input.",
    "additionalProperties": false
  },
  "DashedUuid": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json",
    "type": "string",
    "pattern": "^(?!00000000-0000-0000-0000-000000000000)[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}(?![\\s\\S])",
    "description": "A nonzero UUID in the hyphenated hexadecimal payload representation."
  },
  "DispatchConflictV2": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/DispatchConflictV2.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 2
      },
      "kind": {
        "type": "string",
        "const": "operationKeyCollision"
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "invocationId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "operationKey": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "kind",
      "job",
      "tenantId",
      "invocationId",
      "operationKey",
      "generation"
    ],
    "description": "A distinct visit attempted to use an operation key already assigned to another invocation.",
    "additionalProperties": false
  },
  "EffectObservationKindV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/EffectObservationKindV1.json",
    "type": "string",
    "enum": [
      "applied",
      "provenNotApplied",
      "unknown"
    ],
    "description": "The destination evidence reviewed for an exact authorized send."
  },
  "EffectObservationV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/EffectObservationV1.json",
    "type": "object",
    "properties": {
      "kind": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/EffectObservationKindV1.json"
      },
      "evidence": {
        "type": "string",
        "minLength": 1,
        "maxLength": 512
      },
      "sendRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      }
    },
    "required": [
      "kind",
      "evidence"
    ],
    "additionalProperties": false
  },
  "EffectReviewAuditV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/EffectReviewAuditV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/EffectReviewReceiptV1.json"
      },
      "actor": {
        "type": "string"
      },
      "reason": {
        "type": "string"
      },
      "observation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/EffectObservationV1.json"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "actor",
      "reason",
      "observation",
      "recordedAt"
    ],
    "description": "Scoped audit evidence of the committed decision on its original effect case.",
    "additionalProperties": false
  },
  "EffectReviewCommandV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/EffectReviewCommandV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "expectedCaseRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "reason": {
        "type": "string",
        "minLength": 1,
        "maxLength": 512
      },
      "observation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/EffectObservationV1.json"
      },
      "completion": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/EffectReviewCompletionV1.json"
      }
    },
    "required": [
      "schemaVersion",
      "expectedCaseRevision",
      "reason",
      "observation"
    ],
    "description": "An operator decision with the exact case revision and optional typed work completion.",
    "additionalProperties": false
  },
  "EffectReviewCompletionV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/EffectReviewCompletionV1.json",
    "type": "object",
    "properties": {
      "resolution": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/EffectReviewResolutionV1.json"
      },
      "expectedWorkRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "resultSchema": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "result": {}
    },
    "required": [
      "resolution",
      "expectedWorkRevision"
    ],
    "dependentRequired": {
      "result": [
        "resultSchema"
      ],
      "resultSchema": [
        "result"
      ]
    },
    "additionalProperties": false
  },
  "EffectReviewReceiptV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/EffectReviewReceiptV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "tenant": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "caseId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "decisionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "caseRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "workRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "tenant",
      "job",
      "workId",
      "caseId",
      "decisionId",
      "caseRevision"
    ],
    "description": "The immutable receipt of one committed effect review decision.",
    "additionalProperties": false
  },
  "EffectReviewResolutionV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/EffectReviewResolutionV1.json",
    "type": "string",
    "enum": [
      "confirmResult",
      "confirmNotApplied"
    ]
  },
  "HostRoleV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/HostRoleV1.json",
    "type": "string",
    "enum": [
      "coordinator",
      "dispatcher",
      "worker"
    ]
  },
  "Identifier": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/Identifier.json",
    "type": "string",
    "pattern": "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}(?![\\s\\S])",
    "description": "Logical identifier. Opaque and case-sensitive."
  },
  "ImportedWorkStopReceiptV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ImportedWorkStopReceiptV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "sourceSchema": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "pool": {
        "type": "string"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "sourceRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "audit": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobActionAuditV1.json"
      }
    },
    "required": [
      "schemaVersion",
      "sourceSchema",
      "tenant",
      "pool",
      "workId",
      "sourceRevision",
      "audit"
    ],
    "description": "A native stop audit bound to the approved original work identity and its exact transfer revision.",
    "additionalProperties": false
  },
  "JobActionAuditV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobActionAuditV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "decisionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "actor": {
        "type": "string",
        "minLength": 1,
        "maxLength": 512
      },
      "decisionReason": {
        "type": "string",
        "minLength": 1,
        "maxLength": 1024
      },
      "expectedRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "committedRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "outcome": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/OutcomeKindV1.json"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "decisionId",
      "actor",
      "expectedRevision",
      "committedRevision",
      "outcome",
      "recordedAt"
    ],
    "description": "One committed operator decision for an authorized retained job admission.",
    "additionalProperties": false
  },
  "JobAttemptEventKindV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventKindV1.json",
    "type": "string",
    "enum": [
      "claimed",
      "expired"
    ]
  },
  "JobAttemptEventKindV2": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventKindV2.json",
    "type": "string",
    "enum": [
      "claimed",
      "expired",
      "finished"
    ]
  },
  "JobAttemptEventV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventV1.json",
    "type": "object",
    "properties": {
      "sequence": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "attempt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "kind": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventKindV1.json"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      }
    },
    "required": [
      "sequence",
      "attempt",
      "kind",
      "recordedAt"
    ],
    "description": "A recorded lease grant or the expiration observed when a worker replaces it.",
    "additionalProperties": false
  },
  "JobAttemptEventV2": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventV2.json",
    "type": "object",
    "properties": {
      "sequence": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "attempt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "kind": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventKindV2.json"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "outcomeRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "sequence",
      "attempt",
      "kind",
      "recordedAt"
    ],
    "description": "A committed lease event. A finished event refers to its committed outcome revision.",
    "additionalProperties": false
  },
  "JobAttemptHistoryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobAttemptHistoryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventV1.json"
        },
        "maxItems": 200
      },
      "nextAfter": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "entries"
    ],
    "description": "A bounded page of tracked attempt activity for one retained admission.",
    "additionalProperties": false
  },
  "JobAttemptHistoryV2": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobAttemptHistoryV2.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 2
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobAttemptEventV2.json"
        },
        "maxItems": 200
      },
      "nextAfter": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "entries"
    ],
    "description": "A bounded page of tracked lease activity and completion correlations for one retained admission.",
    "additionalProperties": false
  },
  "JobCapabilitiesV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobCapabilitiesV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "durable": {
        "type": "boolean"
      },
      "receiptRetention": {
        "type": "string",
        "minLength": 2,
        "maxLength": 26,
        "pattern": "^([0-9]{1,8}\\.)?([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{7})?(?![\\s\\S])",
        "description": "Receipt retention in the invariant .NET TimeSpan constant format, [d.]hh:mm:ss[.fffffff]."
      },
      "dependencyLimits": {
        "type": "boolean"
      },
      "externalWait": {
        "type": "boolean"
      },
      "scheduling": {
        "type": "boolean"
      },
      "management": {
        "type": "boolean"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "durable",
      "receiptRetention",
      "dependencyLimits",
      "externalWait",
      "scheduling",
      "management"
    ],
    "description": "Capabilities visible for one registered job and authenticated caller.",
    "additionalProperties": false
  },
  "JobDependencyHistoryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobDependencyHistoryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "permitHeld": {
        "type": "boolean"
      },
      "recordedFromFirstLaunch": {
        "type": "boolean",
        "description": "False when existing launches predate transition recording."
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobDependencyTransitionV1.json"
        },
        "maxItems": 200
      },
      "nextAfter": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "permitHeld",
      "recordedFromFirstLaunch",
      "entries"
    ],
    "description": "Current retained permit ownership and the available immutable supervisor transitions for this receipt.",
    "additionalProperties": false
  },
  "JobDependencyTransitionV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobDependencyTransitionV1.json",
    "type": "object",
    "properties": {
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "launch": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchStateV1.json"
      },
      "permitHeld": {
        "type": "boolean"
      },
      "waitCount": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      }
    },
    "required": [
      "revision",
      "launch",
      "recordedAt",
      "state",
      "permitHeld",
      "waitCount"
    ],
    "description": "A committed supervisor transition and retained dependency ownership at this revision.",
    "additionalProperties": false
  },
  "JobEffectFreeRerunReceiptWireV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobEffectFreeRerunReceiptWireV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "parentWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "childWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "decisionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "committedParentRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "parentWorkId",
      "childWorkId",
      "decisionId",
      "committedParentRevision"
    ],
    "description": "The recorded result of a committed replacement decision.",
    "additionalProperties": false
  },
  "JobEffectFreeRerunRequestWireV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobEffectFreeRerunRequestWireV1.json",
    "type": "object",
    "properties": {
      "expectedRevision": {
        "type": "integer",
        "minimum": 1,
        "maximum": 9007199254740990
      },
      "reason": {
        "type": "string",
        "minLength": 1,
        "maxLength": 1024
      }
    },
    "required": [
      "expectedRevision",
      "reason"
    ],
    "description": "The revision and reason of an operator's request to replace effect-free work.",
    "additionalProperties": false
  },
  "JobExternalWaitHistoryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobExternalWaitHistoryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobExternalWaitV1.json"
        },
        "maxItems": 200
      },
      "nextAfter": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "entries"
    ],
    "description": "A receipt-bound page of external waits, ordered by original launch number.",
    "additionalProperties": false
  },
  "JobExternalWaitV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobExternalWaitV1.json",
    "type": "object",
    "properties": {
      "launchId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "number": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "reason": {
        "type": "string",
        "minLength": 1,
        "maxLength": 256
      },
      "observations": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "recheckAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "deadline": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "closed": {
        "type": "boolean"
      }
    },
    "required": [
      "launchId",
      "number",
      "reason",
      "observations",
      "deadline",
      "closed"
    ],
    "description": "External polling evidence retained under one original launch identity.",
    "additionalProperties": false
  },
  "JobKeyV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json",
    "type": "object",
    "properties": {
      "service": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "version": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "service",
      "job",
      "version"
    ],
    "description": "Names a job independently of CLR and TypeScript type names.",
    "additionalProperties": false
  },
  "JobOutcomeHistoryEntryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobOutcomeHistoryEntryV1.json",
    "type": "object",
    "properties": {
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "outcome": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/OutcomeKindV1.json"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      }
    },
    "required": [
      "revision",
      "outcome",
      "recordedAt"
    ],
    "description": "The externally visible facts of a committed outcome revision.",
    "additionalProperties": false
  },
  "JobOutcomeHistoryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobOutcomeHistoryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobOutcomeHistoryEntryV1.json"
        },
        "maxItems": 200
      },
      "nextAfter": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "entries"
    ],
    "description": "A bounded page of committed outcome revisions for one retained admission.",
    "additionalProperties": false
  },
  "JobPoolSearchPageV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobPoolSearchPageV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "physicalPool": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "items": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobStatusV1.json"
        },
        "maxItems": 100
      },
      "cursor": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkSearchCursor.json"
      }
    },
    "required": [
      "schemaVersion",
      "physicalPool",
      "items"
    ],
    "description": "A newest-first page of currently visible work for the requested physical allocation pool.",
    "additionalProperties": false
  },
  "JobPoolSearchV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobPoolSearchV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "physicalPool": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "admittedFrom": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "admittedBefore": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "limit": {
        "type": "integer",
        "minimum": 1,
        "maximum": 100
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobStateV1.json"
      },
      "cursor": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkSearchCursor.json"
      },
      "allVersions": {
        "type": "boolean",
        "description": "Find work of every version of the job name. Each item carries its own version."
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "tenantId",
      "physicalPool",
      "admittedFrom",
      "admittedBefore",
      "limit"
    ],
    "description": "Find retained workflow work within one authorized physical allocation pool.",
    "additionalProperties": false
  },
  "JobRequestV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobRequestV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "invocationId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "operationKey": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "inputSchema": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "input": {},
      "admissionDeadline": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "tenantId",
      "invocationId",
      "operationKey",
      "generation",
      "inputSchema",
      "input",
      "admissionDeadline"
    ],
    "description": "A portable job submission. Input is validated by the declared application schema.",
    "additionalProperties": false
  },
  "JobRerunLineageWireV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobRerunLineageWireV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "parentWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "rootWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "workId",
      "parentWorkId",
      "rootWorkId"
    ],
    "description": "The retained ancestry of an exact replacement work receipt.",
    "additionalProperties": false
  },
  "JobResultV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobResultV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "invocationId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "outcomeRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "outcome": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/OutcomeKindV1.json"
      },
      "resultSchema": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "result": {},
      "artifact": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ArtifactRefV1.json"
      },
      "effectId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "attemptId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "tenantId",
      "invocationId",
      "workId",
      "generation",
      "outcomeRevision",
      "outcome"
    ],
    "description": "A committed disposition and revision for the matching workflow invocation.",
    "dependentRequired": {
      "result": [
        "resultSchema"
      ],
      "resultSchema": [
        "result"
      ]
    },
    "additionalProperties": false
  },
  "JobScopeSearchPageV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobScopeSearchPageV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "items": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobStatusV1.json"
        },
        "maxItems": 100
      },
      "cursor": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkSearchCursor.json"
      }
    },
    "required": [
      "schemaVersion",
      "items"
    ],
    "description": "A page of currently visible work from the requested exact scope.",
    "additionalProperties": false
  },
  "JobScopeSearchV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobScopeSearchV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "scope": {
        "type": "string",
        "minLength": 1,
        "maxLength": 512
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "admittedFrom": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "admittedBefore": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "limit": {
        "type": "integer",
        "minimum": 1,
        "maximum": 100
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobStateV1.json"
      },
      "cursor": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkSearchCursor.json"
      },
      "allVersions": {
        "type": "boolean",
        "description": "Find work of every version of the job name. Each item carries its own version."
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "tenantId",
      "scope",
      "generation",
      "admittedFrom",
      "admittedBefore",
      "limit"
    ],
    "description": "Find retained work for a single exact workflow scope and generation.",
    "additionalProperties": false
  },
  "JobStartKeyV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobStartKeyV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "deliveryKey": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "deliveryKey"
    ],
    "description": "Recover an accepted standalone start within the authenticated caller's tenant.",
    "additionalProperties": false
  },
  "JobStartV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobStartV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "deliveryKey": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "inputSchema": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "input": {}
    },
    "required": [
      "schemaVersion",
      "job",
      "deliveryKey",
      "inputSchema",
      "input"
    ],
    "description": "An application request for new work. The authenticated scope supplies the tenant and actor.",
    "additionalProperties": false
  },
  "JobStateV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobStateV1.json",
    "type": "string",
    "enum": [
      "pending",
      "running",
      "succeeded",
      "failed",
      "cancelled",
      "superseded",
      "reviewRequired",
      "waiting",
      "retryScheduled",
      "retryDue",
      "unclassified"
    ]
  },
  "JobStatusV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobStatusV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobStateV1.json"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "state",
      "revision"
    ],
    "description": "The current state of an exact retained admission. Revision is zero until an outcome commits.",
    "additionalProperties": false
  },
  "JobTenantCountsV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobTenantCountsV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "physicalPool": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "reservedPending": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "admittedPending": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "running": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "reviewRequired": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "succeeded": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "failed": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "cancelled": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "superseded": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "waiting": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "retryScheduled": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "retryDue": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "unclassified": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "tenantId",
      "physicalPool",
      "reservedPending",
      "admittedPending",
      "running",
      "reviewRequired",
      "succeeded",
      "failed",
      "cancelled",
      "superseded"
    ],
    "description": "A tenant's shared admission backlog and retained allocation states in one authorized physical pool.",
    "additionalProperties": false
  },
  "JobWorkHistoryEntryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobWorkHistoryEntryV1.json",
    "type": "object",
    "properties": {
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "kind": {
        "type": "string"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "state": {
        "type": "string"
      },
      "attempts": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "failureCount": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "waitCount": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "waitReason": {
        "type": "string"
      },
      "nextEligibleAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "externalDeadline": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "dependencyPermitHeld": {
        "type": "boolean"
      },
      "decisionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "reconciledBy": {
        "type": "string"
      },
      "evidence": {
        "type": "string"
      },
      "failureCode": {
        "type": "string"
      }
    },
    "required": [
      "revision",
      "kind",
      "recordedAt"
    ],
    "description": "A committed mutation of one native durable work receipt. Each revision retains the state known at that mutation.",
    "additionalProperties": false
  },
  "JobWorkHistoryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobWorkHistoryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "recordedFromAdmission": {
        "type": "boolean"
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobWorkHistoryEntryV1.json"
        },
        "maxItems": 200
      },
      "nextAfter": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "recordedFromAdmission",
      "entries"
    ],
    "description": "One work-scoped sequence across admission, lease, supervisor and outcome writes. Older work can have a partial recorded prefix.",
    "additionalProperties": false
  },
  "JobWorkerLaunchHistoryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchHistoryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json"
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchV1.json"
        },
        "maxItems": 200
      },
      "nextAfter": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "schemaVersion",
      "receipt",
      "entries"
    ],
    "description": "A bounded page of supervisor launches for one retained admission, ordered by launch number.",
    "additionalProperties": false
  },
  "JobWorkerLaunchStateV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchStateV1.json",
    "type": "string",
    "enum": [
      "reserved",
      "externalWait",
      "closed",
      "retired"
    ]
  },
  "JobWorkerLaunchV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchV1.json",
    "type": "object",
    "properties": {
      "launchId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "number": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobWorkerLaunchStateV1.json"
      },
      "reservedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "closedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "retryAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "outcome": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/OutcomeKindV1.json"
      }
    },
    "required": [
      "launchId",
      "number",
      "state"
    ],
    "description": "One persisted supervisor launch. Historical records can lack reservation or closure time.",
    "additionalProperties": false
  },
  "LegacyWorkRerunAction": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunAction.json",
    "type": "object",
    "properties": {
      "actionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "kind": {
        "type": "string",
        "const": "Rerun"
      },
      "reason": {
        "type": "string",
        "minLength": 1,
        "maxLength": 1024
      },
      "expectedRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      }
    },
    "required": [
      "actionId",
      "kind",
      "reason",
      "expectedRevision"
    ],
    "description": "The retained operator's original replacement action.",
    "additionalProperties": false
  },
  "LegacyWorkRerunAudit": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunAudit.json",
    "type": "object",
    "properties": {
      "actor": {
        "type": "string",
        "minLength": 1,
        "maxLength": 512
      },
      "action": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunAction.json"
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunReceipt.json"
      }
    },
    "required": [
      "actor",
      "action",
      "receipt"
    ],
    "description": "The historical audit of a committed effect-free replacement.",
    "additionalProperties": false
  },
  "LegacyWorkRerunReceipt": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkRerunReceipt.json",
    "type": "object",
    "properties": {
      "outcome": {
        "type": "string",
        "const": "Applied"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "state": {
        "type": "string",
        "const": "Failed"
      },
      "childWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      }
    },
    "required": [
      "outcome",
      "revision",
      "state",
      "childWorkId"
    ],
    "description": "The original parent outcome and already-issued child of the committed replacement.",
    "additionalProperties": false
  },
  "LegacyWorkState": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkState.json",
    "type": "string",
    "enum": [
      "Pending",
      "Running",
      "Succeeded",
      "Failed",
      "NeedsReview",
      "Cancelled"
    ],
    "description": "The state names consumed by the historical Bifrost status client."
  },
  "LegacyWorkStatusV2": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStatusV2.json",
    "type": "object",
    "properties": {
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkState.json"
      },
      "attempts": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "acceptedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "jobType": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "cancellationRequested": {
        "type": "boolean"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "parentWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "rootWorkId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      }
    },
    "required": [
      "workId",
      "state",
      "attempts",
      "acceptedAt",
      "jobType",
      "cancellationRequested",
      "revision"
    ],
    "description": "The scope-authorized historical status projection for a retained native allocation.",
    "additionalProperties": false
  },
  "LegacyWorkStopAction": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopAction.json",
    "type": "object",
    "properties": {
      "actionId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "kind": {
        "type": "string",
        "const": "Cancel"
      },
      "reason": {
        "type": "string",
        "minLength": 1,
        "maxLength": 1024
      }
    },
    "required": [
      "actionId",
      "kind",
      "reason"
    ],
    "description": "The retained operator's original stop action.",
    "additionalProperties": false
  },
  "LegacyWorkStopAudit": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopAudit.json",
    "type": "object",
    "properties": {
      "actor": {
        "type": "string",
        "minLength": 1,
        "maxLength": 512
      },
      "action": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopAction.json"
      },
      "receipt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopReceipt.json"
      }
    },
    "required": [
      "actor",
      "action",
      "receipt"
    ],
    "description": "The historical audit of a retained stop action.",
    "additionalProperties": false
  },
  "LegacyWorkStopReceipt": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopReceipt.json",
    "type": "object",
    "properties": {
      "outcome": {
        "type": "string",
        "const": "Applied"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "state": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopState.json"
      }
    },
    "required": [
      "outcome",
      "revision",
      "state"
    ],
    "description": "The original receipt of the committed stop action.",
    "additionalProperties": false
  },
  "LegacyWorkStopState": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/LegacyWorkStopState.json",
    "type": "string",
    "enum": [
      "Cancelled",
      "NeedsReview"
    ],
    "description": "The terminal or review disposition of a committed historical stop audit."
  },
  "MediaType": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/MediaType.json",
    "type": "string",
    "maxLength": 127,
    "pattern": "^[A-Za-z0-9!#$&^_.+-]+/[A-Za-z0-9!#$&^_.+-]+(?![\\s\\S])",
    "description": "The artifact media type without parameters."
  },
  "NonnegativeInteger": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json",
    "type": "integer",
    "minimum": 0,
    "maximum": 9007199254740991,
    "description": "Nonnegative JSON safe integer."
  },
  "OutcomeKindV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/OutcomeKindV1.json",
    "type": "string",
    "enum": [
      "succeeded",
      "failed",
      "cancelled",
      "superseded",
      "reviewRequired"
    ]
  },
  "PoolTenantCountsV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/PoolTenantCountsV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "service": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "physicalPool": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "reservedPending": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "admittedPending": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "running": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "reviewRequired": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "succeeded": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "failed": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "cancelled": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "superseded": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "waiting": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "retryScheduled": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "retryDue": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "unclassified": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      }
    },
    "required": [
      "schemaVersion",
      "service",
      "tenantId",
      "physicalPool",
      "reservedPending",
      "admittedPending",
      "running",
      "reviewRequired",
      "succeeded",
      "failed",
      "cancelled",
      "superseded",
      "waiting",
      "retryScheduled",
      "retryDue",
      "unclassified"
    ],
    "description": "The authorized tenant's backlog and retained work counts in one physical pool, across every job of the service.",
    "additionalProperties": false
  },
  "ReceiptV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ReceiptV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "invocationId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "operationKey": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "acceptedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "admissionDeadline": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      }
    },
    "required": [
      "schemaVersion",
      "job",
      "tenantId",
      "invocationId",
      "operationKey",
      "workId",
      "generation",
      "acceptedAt",
      "admissionDeadline"
    ],
    "description": "Retained record of the decision that admitted a job.",
    "additionalProperties": false
  },
  "RoleBindingV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/RoleBindingV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "role": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/HostRoleV1.json"
      },
      "bindingId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "job": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/JobKeyV1.json"
      },
      "inputSchema": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "outputSchema": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      }
    },
    "required": [
      "schemaVersion",
      "role",
      "bindingId",
      "inputSchema",
      "outputSchema"
    ],
    "description": "Portable named binding. The selected role receives only bindings it needs.",
    "additionalProperties": false
  },
  "ScheduleCadenceV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleCadenceV1.json",
    "type": "object",
    "properties": {
      "kind": {
        "type": "string"
      },
      "timeZone": {
        "type": "string"
      },
      "cron": {
        "type": "string"
      },
      "interval": {
        "type": "string"
      },
      "at": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "jitterFraction": {
        "type": "string"
      },
      "minimumSpacing": {
        "type": "string"
      },
      "registrationId": {
        "type": "string"
      },
      "registrationVersion": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "payloadJson": {
        "type": "string"
      }
    },
    "required": [
      "kind",
      "timeZone"
    ],
    "description": "The exact installed calendar cadence. Durations use the invariant .NET constant duration format.",
    "additionalProperties": false
  },
  "ScheduleChangeV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleChangeV1.json",
    "type": "object",
    "properties": {
      "sequence": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "kind": {
        "type": "string"
      },
      "recordedAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "occurrenceId": {
        "type": "string"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "disposition": {
        "type": "string"
      },
      "missedCount": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "missedPolicy": {
        "type": "string"
      }
    },
    "required": [
      "sequence",
      "kind",
      "recordedAt",
      "generation",
      "revision"
    ],
    "description": "A committed schedule change in the exact calendar's revision sequence.",
    "additionalProperties": false
  },
  "ScheduleDescriptorV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleDescriptorV1.json",
    "type": "object",
    "properties": {
      "name": {
        "type": "string"
      },
      "state": {
        "type": "string"
      },
      "cadence": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleCadenceV1.json"
      },
      "isRunning": {
        "type": "boolean"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "lastFiredAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "nextFireAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "tenant": {
        "type": "string",
        "description": "The tenant that owns the calendar. Set only in a page that lists every tenant of the service."
      }
    },
    "required": [
      "name",
      "state",
      "cadence",
      "isRunning",
      "generation",
      "revision"
    ],
    "description": "A snapshot of one discoverable calendar with its acknowledged occurrence checkpoint.",
    "additionalProperties": false
  },
  "ScheduleDiscoveryPageV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleDiscoveryPageV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "service": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "items": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleDescriptorV1.json"
        },
        "maxItems": 100
      },
      "cursor": {
        "type": "string"
      }
    },
    "required": [
      "schemaVersion",
      "service",
      "tenant",
      "items"
    ],
    "description": "A bounded page of authorized calendar descriptors. The opaque continuation is exclusive.",
    "additionalProperties": false
  },
  "ScheduleDiscoveryQueryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleDiscoveryQueryV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "service": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "name": {
        "type": "string"
      },
      "limit": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "cursor": {
        "type": "string"
      },
      "allTenants": {
        "type": "boolean",
        "description": "List the service's calendars in every tenant, in (tenant, name) order. Needs a service-wide listing grant and no name. The tenant field names the caller's own tenant."
      }
    },
    "required": [
      "schemaVersion",
      "service",
      "tenant"
    ],
    "description": "Select one named calendar or request a bounded ordinal page in the approved tenant and service.",
    "additionalProperties": false
  },
  "ScheduleOccurrenceStatusV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleOccurrenceStatusV1.json",
    "type": "string",
    "enum": [
      "pending",
      "delivered",
      "needsReview",
      "superseded",
      "rejected",
      "throttled"
    ],
    "description": "The last committed delivery disposition of a recorded occurrence."
  },
  "ScheduleOccurrenceV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleOccurrenceV1.json",
    "type": "object",
    "properties": {
      "occurrenceId": {
        "type": "string"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "nominalAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "status": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleOccurrenceStatusV1.json"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "reason": {
        "type": "string"
      }
    },
    "required": [
      "occurrenceId",
      "generation",
      "nominalAt",
      "status"
    ],
    "description": "A retained occurrence of the calendar, in any generation.",
    "additionalProperties": false
  },
  "ScheduleOperatorActionV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorActionV1.json",
    "type": "string",
    "enum": [
      "register",
      "replace",
      "pause",
      "resume",
      "remove",
      "trigger",
      "state",
      "occurrence",
      "history",
      "occurrences"
    ],
    "description": "A schedule operation scoped to the service, authenticated tenant and calendar."
  },
  "ScheduleOperatorReceiptV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorReceiptV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "service": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "schedule": {
        "type": "string"
      },
      "action": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorActionV1.json"
      },
      "outcome": {
        "type": "string"
      },
      "generation": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "revision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "lifecycle": {
        "type": "string"
      },
      "nextAt": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json"
      },
      "occurrenceId": {
        "type": "string"
      },
      "workId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "disposition": {
        "type": "string"
      },
      "through": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "historyId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "partialHistory": {
        "type": "boolean"
      },
      "changes": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleChangeV1.json"
        },
        "maxItems": 100
      },
      "occurrences": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleOccurrenceV1.json"
        },
        "maxItems": 100
      },
      "nextCursor": {
        "type": "string"
      }
    },
    "required": [
      "schemaVersion",
      "service",
      "tenant",
      "schedule",
      "action",
      "outcome"
    ],
    "description": "A tenant-bound schedule result with the version observed by that operation.",
    "additionalProperties": false
  },
  "ScheduleOperatorRequestV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorRequestV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "service": {
        "type": "string"
      },
      "tenant": {
        "type": "string"
      },
      "schedule": {
        "type": "string"
      },
      "action": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleOperatorActionV1.json"
      },
      "targetGeneration": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "expectedGeneration": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "expectedRevision": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "requestId": {
        "type": "string"
      },
      "occurrenceId": {
        "type": "string"
      },
      "after": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "limit": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "historyId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/DashedUuid.json"
      },
      "status": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/ScheduleOccurrenceStatusV1.json"
      },
      "cursor": {
        "type": "string"
      }
    },
    "required": [
      "schemaVersion",
      "service",
      "tenant",
      "schedule",
      "action"
    ],
    "description": "A schedule mutation or read. Target generations refer only to host-installed definitions.",
    "additionalProperties": false
  },
  "SequenceNumber": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json",
    "type": "integer",
    "minimum": 1,
    "maximum": 9007199254740991,
    "description": "Positive JSON safe integer, shared with JavaScript consumers."
  },
  "Sha256": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/Sha256.json",
    "type": "string",
    "pattern": "^[a-f0-9]{64}(?![\\s\\S])",
    "description": "The lower-case hexadecimal SHA-256 digest of the immutable content."
  },
  "UtcInstant": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/UtcInstant.json",
    "type": "string",
    "pattern": "^(?!0000)[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,7})?Z(?![\\s\\S])",
    "format": "date-time",
    "description": "An absolute UTC instant with zero to seven fractional-second digits."
  },
  "WorkSearchCursor": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/WorkSearchCursor.json",
    "type": "string",
    "maxLength": 512,
    "pattern": "^[A-Za-z0-9_-]+(?![\\s\\S])",
    "description": "An opaque continuation protected by the current host."
  },
  "WorkflowActivationStandingV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/WorkflowActivationStandingV1.json",
    "type": "string",
    "enum": [
      "current",
      "retained",
      "notServed"
    ],
    "description": "Whether the reading host can resume runs of an activation."
  },
  "WorkflowRunCensusEntryV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/WorkflowRunCensusEntryV1.json",
    "type": "object",
    "properties": {
      "activationId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Sha256.json",
        "description": "The pinned activation. Absent for runs started before activations existed."
      },
      "graphDigest": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Sha256.json"
      },
      "workflow": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "workflowVersion": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/SequenceNumber.json"
      },
      "standing": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkflowActivationStandingV1.json"
      },
      "unfinished": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json"
      },
      "sleeping": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json",
        "description": "Runs that wait in a Delay node."
      },
      "awaitingSignal": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json",
        "description": "Runs that wait for a signal."
      },
      "awaitingApproval": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/NonnegativeInteger.json",
        "description": "Runs that wait for an approval."
      }
    },
    "required": [
      "graphDigest",
      "workflow",
      "workflowVersion",
      "standing",
      "unfinished",
      "sleeping",
      "awaitingSignal",
      "awaitingApproval"
    ],
    "description": "Unfinished runs of one workflow version on one activation.",
    "additionalProperties": false
  },
  "WorkflowRunCensusV1": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://schemas.lvlup.software/bifrost/v1/WorkflowRunCensusV1.json",
    "type": "object",
    "properties": {
      "schemaVersion": {
        "type": "number",
        "const": 1
      },
      "service": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json"
      },
      "tenantId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Identifier.json",
        "description": "The tenant read. Absent when the census covers every tenant."
      },
      "activationId": {
        "$ref": "https://schemas.lvlup.software/bifrost/v1/Sha256.json",
        "description": "The activation read. Absent when the census covers every activation."
      },
      "entries": {
        "type": "array",
        "items": {
          "$ref": "https://schemas.lvlup.software/bifrost/v1/WorkflowRunCensusEntryV1.json"
        },
        "maxItems": 1000
      }
    },
    "required": [
      "schemaVersion",
      "service",
      "entries"
    ],
    "description": "The unfinished runs of a service, grouped by activation and workflow version, for a drain before a graph change.",
    "additionalProperties": false
  }
};
