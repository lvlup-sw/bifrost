import "@typespec/json-schema";
import "../family.tsp";
import "./HandlerProtocolV1.tsp";
import "../Workflow/PortableExpressionV1.tsp";
import "../Workflow/ServiceDefinitionV4.tsp";

using JsonSchema;
using LevelUp.Bifrost.Contracts.PortableExpressions;
using LevelUp.Bifrost.Contracts.ServiceDefinitions;

namespace LevelUp.Bifrost.Contracts;

/**
 * Request and response bodies of `Bifrost.Server` (`/bifrost/v1`).
 *
 * The start, signal, snapshot, memo and deployment bodies are the wire form of
 * the C# records in `Bifrost.Server` (`ServerWorkflowModels.cs` and
 * `ServerDeploymentRegistry.cs`). A fixture for each body proves that the JSON
 * of the record and the JSON of the generated type are the same. The approval,
 * program, adapter, migrate and abandon bodies are new in format 4.
 *
 * An actor, a tenant and a grant come from the authenticated call and never from
 * a body, with one exception: the present memo body names its tenant, and it
 * keeps that member. A body that names a run uses the run key (workflow name,
 * workflow version and scope) and a generation that is an expected claim.
 *
 * The bodies are one contract family without a root type: one schema
 * (`ServerBodiesV1.json`, each body under `$defs`), one C# file and one Zod
 * module. A digest is 64 lowercase hex characters, as in format 4.
 */
@family("ServerBodiesV1", #{ root: false })
namespace ServerBodies {
  /** How a committed command is reported. A repeat of a committed command is `Duplicate`. */
  @jsonSchema
  enum ServerCommitDispositionV1 {
    Committed: "Committed",
    Duplicate: "Duplicate",
  }

  /** Lifecycle status of a workflow run on the server. */
  @jsonSchema
  enum WorkflowRunStatusV1 {
    Running: "Running",
    Waiting: "Waiting",
    Paused: "Paused",
    Succeeded: "Succeeded",
    Failed: "Failed",
    ReviewRequired: "ReviewRequired",
    Cancelled: "Cancelled",
  }

  /** The decision of an operator on an approval. */
  @jsonSchema
  enum ApprovalOutcomeV1 {
    Approved: "Approved",
    Rejected: "Rejected",
  }

  /**
   * Body of `POST /bifrost/v1/workflows:start`.
   *
   * Replay policy: `operationKey` is the delivery identity. A repeat with the same
   * key and the same content returns the committed run. When `operationKey` is
   * absent, the call is not deduplicated and a second call starts a second run
   * only if the run key is free. This is the policy of 4.1.0 and it does not change.
   */
  @jsonSchema
  model WorkflowStartRequestV1 {
    /** Workflow name. */
    @minLength(1) workflowName: string;

    /** Workflow version. The default is 1. */
    @minValue(1) workflowVersion?: int32;

    /** Logical run scope inside the tenant of the caller. */
    @minLength(1) scope: string;

    /** Initial state envelope. */
    initialState: StateEnvelopeV1;

    /** Idempotency key of the delivery. */
    @minLength(1) operationKey?: string;

    /** Target deployment. The default is the newest active deployment of the workflow. */
    @minLength(1) deploymentId?: string;

    /** Initial continuation that the client computed. It applies only when the run is new. */
    precomputedStart?: SpeculativeContinuationV1;
  }

  /** Body of `POST /bifrost/v1/workflows:signal`. */
  @jsonSchema
  model WorkflowSignalRequestV1 {
    /** Workflow name. A caller that is already bound to a run can omit it. */
    @minLength(1) workflowName?: string;

    /** Workflow version. The default is 1. */
    @minValue(1) workflowVersion?: int32;

    /** Run scope. A caller that is already bound to a run can omit it. */
    @minLength(1) scope?: string;

    /** Signal name that the workflow declares. */
    @minLength(1) signalName: string;

    /** Identity of this delivery. The same identity with other content is a conflict. */
    @minLength(1) deduplicationId: string;

    /** Signal payload. */
    payload?: unknown;
  }

  /** Body of `POST /bifrost/v1/workflows:signal-with-start`. */
  @jsonSchema
  model WorkflowSignalWithStartRequestV1 {
    /** Workflow name. */
    @minLength(1) workflowName: string;

    /** Workflow version. The default is 1. */
    @minValue(1) workflowVersion?: int32;

    /** Run scope. */
    @minLength(1) scope: string;

    /** State that a new run starts with. */
    initialState: StateEnvelopeV1;

    /** Signal name to deliver or to buffer. */
    @minLength(1) signalName: string;

    /** Identity of the signal delivery. */
    @minLength(1) signalDeduplicationId: string;

    /** Signal payload. */
    signalPayload?: unknown;

    /** Target deployment when the call starts a run. */
    @minLength(1) deploymentId?: string;
  }

  /** Committed state of one workflow run. */
  @jsonSchema
  model WorkflowSnapshotV1 {
    /** Run identifier. */
    @format("uuid") runId: string;

    /** Tenant of the run. */
    @minLength(1) tenant: string;

    /** Workflow name. */
    @minLength(1) workflowName: string;

    /** Workflow version. */
    @minValue(1) workflowVersion: int32;

    /** Run scope. */
    @minLength(1) scope: string;

    /** Deployment that the run is pinned to. */
    @minLength(1) deploymentId: string;

    /** Digest of the service graph, 64 lowercase hex characters. */
    @pattern("^[0-9a-f]{64}$") graphDigest: string;

    /** Fenced generation of the run. */
    @minValue(0) @maxValue(9007199254740991) generation: safeint;

    /** Revision of the cursor. */
    @minValue(0) revision: int32;

    /** Lifecycle status. */
    status: WorkflowRunStatusV1;

    /** Current node key. It is absent when the run is terminal. */
    @minLength(1) currentNode?: string;

    /** Latest committed state. */
    state: StateEnvelopeV1;

    /** UTC time that the run started. */
    startedAtUtc: utcDateTime;

    /** UTC time of the last commit of the cursor. */
    updatedAtUtc: utcDateTime;
  }

  /** Body of `POST /bifrost/v1/memos:write`. */
  @jsonSchema
  model MemoWriteRequestV1 {
    /** Tenant that owns the memo. */
    @minLength(1) tenant: string;

    /** Invocation that the lease token must name, when given. */
    @format("uuid") invocationId?: string;

    /** Work item that the lease token must name, when given. */
    @format("uuid") workId?: string;

    /** Effect scope of the visit. */
    @minLength(1) effectScope: string;

    /** Signed lease token for the scope. */
    @minLength(1) leaseToken: string;

    /** Logical sub-step key. */
    @minLength(1) stepKey: string;

    /** Portable schema identifier of the value. */
    @minLength(1) schemaId?: string;

    /** Value to memoize. */
    value?: unknown;
  }

  /** Body of `POST /bifrost/v1/deployments`. */
  @jsonSchema
  model DeploymentRegisterRequestV1 {
    /** Base URI of the worker deployment to discover and register. */
    @format("uri") baseUri: string;

    /** Immutable deployment identifier. The default is derived from the content. */
    @minLength(1) deploymentId?: string;

    /** Target schema versions, keyed by portable state schema identifier. */
    stateSchemaVersions?: Record<int32>;
  }

  /** Status of one registered deployment, with its drain counters. */
  @jsonSchema
  model DeploymentStatusV1 {
    /** Immutable deployment identifier. */
    @minLength(1) deploymentId: string;

    /** Tenant that owns the deployment. */
    @minLength(1) tenant: string;

    /** Deployment name that the worker advertises. */
    @minLength(1) deploymentName: string;

    /** Base URI of the worker deployment. */
    @format("uri") baseUri: string;

    /** Digest of the service graph, 64 lowercase hex characters. */
    @pattern("^[0-9a-f]{64}$") graphDigest: string;

    /** True when the deployment accepts no new activation. */
    draining: boolean;

    /** Non-terminal runs that are pinned to the deployment. */
    @minValue(0) @maxValue(9007199254740991) activeWorkflowRuns: safeint;

    /** Open allocator intents that target the deployment. */
    @minValue(0) @maxValue(9007199254740991) activeLeasedSteps: safeint;

    /** True when the deployment drains and all pinned work has settled. */
    isSafeToRetire: boolean;

    /** UTC time of registration. */
    registeredAtUtc: utcDateTime;

    /** UTC time that draining began. */
    drainedAtUtc?: utcDateTime;

    /** State schema versions that the deployment serves. */
    stateSchemaVersions: Record<int32>;
  }

  /**
   * Body of `POST /bifrost/v1/approvals/{approvalId}/decisions`.
   *
   * An approval decision is identified by its approval and `decisionId`. The same
   * identity with another outcome is a conflict. The actor comes from the
   * authenticated call.
   */
  @jsonSchema
  model ApprovalDecisionRequestV1 {
    /** Identity of this decision, chosen by the caller. */
    @format("uuid") decisionId: string;

    /** The decision. */
    outcome: ApprovalOutcomeV1;

    /** Note that is recorded with the decision. */
    @maxLength(1024) reason?: string;
  }

  /** Result of an approval decision. */
  @jsonSchema
  model ApprovalDecisionReceiptV1 {
    /** Approval that was decided. */
    @format("uuid") approvalId: string;

    /** Identity of the decision. */
    @format("uuid") decisionId: string;

    /** Run that the approval belongs to. */
    @format("uuid") runId: string;

    /** The recorded outcome. */
    outcome: ApprovalOutcomeV1;

    /** `Duplicate` when the same decision was already committed. */
    disposition: ServerCommitDispositionV1;

    /** Generation of the run after the decision. */
    @minValue(0) @maxValue(9007199254740991) generation: safeint;
  }

  /**
   * Body of `POST /bifrost/v1/programs:publish`.
   *
   * `document` is the exact text of the service definition. The server hashes
   * these bytes and compares the result with `digest`. A program is never
   * deleted.
   */
  @jsonSchema
  model ProgramPublishRequestV1 {
    /** Format of the program. 4 is the first portable format. */
    @minValue(4) format: int32;

    /** Expected digest of the bytes: the lowercase SHA-256 of the RFC 8785 bytes, 64 hex characters. */
    @pattern("^[0-9a-f]{64}$") digest: string;

    /** Exact UTF-8 text of the service definition. */
    @minLength(2) document: string;
  }

  /** Result of a program publication. */
  @jsonSchema
  model ProgramPublishReceiptV1 {
    /** Digest of the stored bytes. */
    @pattern("^[0-9a-f]{64}$") digest: string;

    /** `Duplicate` when the same bytes were already published. */
    disposition: ServerCommitDispositionV1;

    /** Action references that have no build-time proof. */
    unprovedActions: string[];
  }

  /**
   * Body of `POST /bifrost/v1/programs:activate`. The activation of a whole
   * service changes by compare-and-set on `expectedActivationId`.
   */
  @jsonSchema
  model ProgramActivateRequestV1 {
    /** Schema of the service. */
    @minLength(1) serviceSchema: string;

    /** Key of the service. */
    @minLength(1) serviceKey: string;

    /** Digest of the program to activate. */
    @pattern("^[0-9a-f]{64}$") digest: string;

    /** Activation that must be active now. It is absent for the first activation. */
    @format("uuid") expectedActivationId?: string;
  }

  /** Result of an activation. */
  @jsonSchema
  model ProgramActivationReceiptV1 {
    /** Identity of the new activation. */
    @format("uuid") activationId: string;

    /** Digest of the active program. */
    @pattern("^[0-9a-f]{64}$") digest: string;

    /** Activation that was replaced, when there was one. */
    @format("uuid") previousActivationId?: string;
  }

  /** Body of `POST /bifrost/v1/programs:retire`. A retired program accepts no new start. */
  @jsonSchema
  model ProgramRetireRequestV1 {
    /** Digest of the program to retire. */
    @pattern("^[0-9a-f]{64}$") digest: string;

    /** Note that is recorded with the retirement. */
    @maxLength(1024) reason?: string;
  }

  /**
   * Body of `POST /bifrost/v1/adapters:publish`: a schema adapter between two
   * pinned schemas. The shape is the schema adapter of format 4
   * (`ServiceSchemaAdapterV4`). An adapter is keyed by the two schema digests.
   */
  @jsonSchema
  model SchemaAdapterPublishRequestV1 {
    /** The schema that the adapter reads. */
    source: ServiceSchemaReferenceV4;

    /** The schema that the adapter writes. */
    target: ServiceSchemaReferenceV4;

    /** Schema adapter. Input `payload` in the source schema, result the payload in the target schema. */
    expression: PortableExpressionV1;
  }

  /** Result of an adapter publication. */
  @jsonSchema
  model SchemaAdapterReceiptV1 {
    /** The schema that the adapter reads. */
    source: ServiceSchemaReferenceV4;

    /** The schema that the adapter writes. */
    target: ServiceSchemaReferenceV4;

    /** `Duplicate` when the same adapter was already published. */
    disposition: ServerCommitDispositionV1;
  }

  /**
   * Body of `POST /bifrost/v1/workflows:migrate`: move a run to another program.
   * The target program declares the run migration (`WorkflowMigrationV4`) for
   * the program and workflow version of the run. That declaration gives the
   * step where the run continues and the expression that changes its state. The
   * expected generation is a claim, not part of an identity. A failure of the
   * migration expression leaves the run unchanged.
   */
  @jsonSchema
  model RunMigrateRequestV1 {
    /** Workflow name. */
    @minLength(1) workflowName: string;

    /** Workflow version. The default is 1. */
    @minValue(1) workflowVersion?: int32;

    /** Run scope. */
    @minLength(1) scope: string;

    /** Generation that the run must have now. */
    @minValue(0) @maxValue(9007199254740991) expectedGeneration: safeint;

    /** Digest of the program that the run moves to, 64 lowercase hex characters. */
    @pattern("^[0-9a-f]{64}$") targetDigest: string;

    /** Note that is recorded with the migration. */
    @maxLength(1024) reason?: string;
  }

  /** Result of a migration. */
  @jsonSchema
  model RunMigrateReceiptV1 {
    /** Run that moved. */
    @format("uuid") runId: string;

    /** New generation of the run. */
    @minValue(0) @maxValue(9007199254740991) generation: safeint;

    /** Digest of the program that the run is pinned to now, 64 lowercase hex characters. */
    @pattern("^[0-9a-f]{64}$") targetDigest: string;

    /** Step of the target program where the run continues, from its run migration. */
    @minLength(1) targetStep: string;
  }

  /**
   * Body of `POST /bifrost/v1/workflows:abandon`: the run becomes `Cancelled`
   * under the generation fence. The call is refused while an effect permit is open.
   */
  @jsonSchema
  model RunAbandonRequestV1 {
    /** Workflow name. */
    @minLength(1) workflowName: string;

    /** Workflow version. The default is 1. */
    @minValue(1) workflowVersion?: int32;

    /** Run scope. */
    @minLength(1) scope: string;

    /** Generation that the run must have now. */
    @minValue(0) @maxValue(9007199254740991) expectedGeneration: safeint;

    /** Reason that is recorded with the actor. */
    @minLength(1) @maxLength(1024) reason: string;
  }

  /** Result of an abandon. */
  @jsonSchema
  model RunAbandonReceiptV1 {
    /** Run that was abandoned. */
    @format("uuid") runId: string;

    /** Generation of the run after the abandon. */
    @minValue(0) @maxValue(9007199254740991) generation: safeint;

    /** `Duplicate` when the run was already cancelled by the same call. */
    disposition: ServerCommitDispositionV1;
  }
}
