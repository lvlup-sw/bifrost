// =============================================================================
// <copyright file="ServerWorkflowModels.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;
using Bifrost.Contracts.Generated;

namespace Bifrost.Server;

/// <summary>Lifecycle status of a workflow run managed by <c>Bifrost.Server</c>.</summary>
[JsonConverter(typeof(JsonStringEnumConverter<ServerWorkflowRunStatus>))]
public enum ServerWorkflowRunStatus
{
    /// <summary>The workflow run has an active or queued step in progress.</summary>
    Running,

    /// <summary>The workflow run is parked waiting on an external signal, sleep timer, or human approval.</summary>
    Waiting,

    /// <summary>The workflow run was paused by an operator under generation fencing.</summary>
    Paused,

    /// <summary>The workflow run reached a terminal success state.</summary>
    Succeeded,

    /// <summary>The workflow run terminated with an unrecovered failure.</summary>
    Failed,

    /// <summary>The workflow run is quarantined in <c>ReviewRequired</c> awaiting operator reconciliation.</summary>
    ReviewRequired,

    /// <summary>The workflow run was cancelled.</summary>
    Cancelled,
}

/// <summary>Request body for <c>POST /bifrost/v1/jobs:start</c>.</summary>
public sealed record ServerJobStartRequest
{
    /// <summary>Gets the target catalog job name.</summary>
    [JsonPropertyName("jobName")]
    public required string JobName { get; init; }

    /// <summary>Gets the target catalog job version.</summary>
    [JsonPropertyName("jobVersion")]
    public int JobVersion { get; init; } = 1;

    /// <summary>Gets the idempotent operation or delivery key.</summary>
    [JsonPropertyName("operationKey")]
    public required string OperationKey { get; init; }

    /// <summary>Gets the serialized job request JSON value.</summary>
    [JsonPropertyName("input")]
    public object? Input { get; init; }

    /// <summary>Gets an optional fairness key override when not extracted via <c>B3-lite</c> or <c>B2</c>.</summary>
    [JsonPropertyName("fairnessKey")]
    public string? FairnessKey { get; init; }

    /// <summary>Gets an optional deployment identifier override.</summary>
    [JsonPropertyName("deploymentId")]
    public string? DeploymentId { get; init; }
}

/// <summary>Receipt returned from <c>POST /bifrost/v1/jobs:start</c> and <c>GET /bifrost/v1/jobs/{workId}</c>.</summary>
public sealed record ServerJobStatusReceipt
{
    /// <summary>Gets the allocator work identifier.</summary>
    [JsonPropertyName("workId")]
    public required Guid WorkId { get; init; }

    /// <summary>Gets the invocation identifier.</summary>
    [JsonPropertyName("invocationId")]
    public required Guid InvocationId { get; init; }

    /// <summary>Gets the owning tenant identifier.</summary>
    [JsonPropertyName("tenant")]
    public required string Tenant { get; init; }

    /// <summary>Gets the catalog job name.</summary>
    [JsonPropertyName("jobName")]
    public required string JobName { get; init; }

    /// <summary>Gets the catalog job version.</summary>
    [JsonPropertyName("jobVersion")]
    public required int JobVersion { get; init; }

    /// <summary>Gets the current status string (<c>Pending</c>, <c>Running</c>, <c>Succeeded</c>, <c>Failed</c>, <c>ReviewRequired</c>).</summary>
    [JsonPropertyName("status")]
    public required string Status { get; init; }

    /// <summary>Gets the committed JSON result when <see cref="Status"/> is <c>Succeeded</c>.</summary>
    [JsonPropertyName("result")]
    public object? Result { get; init; }

    /// <summary>Gets the optional failure or quarantine reason.</summary>
    [JsonPropertyName("reason")]
    public string? Reason { get; init; }
}

/// <summary>Request body for <c>POST /bifrost/v1/workflows:start</c>.</summary>
public sealed record ServerWorkflowStartRequest
{
    internal DateTimeOffset? AdmissionDeadline { get; init; }

    /// <summary>Gets the workflow name.</summary>
    [JsonPropertyName("workflowName")]
    public required string WorkflowName { get; init; }

    /// <summary>Gets the workflow version.</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the logical workflow run scope within the caller's tenant.</summary>
    [JsonPropertyName("scope")]
    public required string Scope { get; init; }

    /// <summary>Gets the initial <c>U-7</c> state envelope.</summary>
    [JsonPropertyName("initialState")]
    public required StateEnvelopeV1 InitialState { get; init; }

    /// <summary>Gets an optional idempotency delivery key.</summary>
    [JsonPropertyName("operationKey")]
    public string? OperationKey { get; init; }

    /// <summary>Gets an optional target deployment identifier; defaults to the newest active deployment for the workflow.</summary>
    [JsonPropertyName("deploymentId")]
    public string? DeploymentId { get; init; }

    /// <summary>Gets an optional client-precomputed initial continuation (<c>ExpectedRunRevision == 0</c>).</summary>
    [JsonPropertyName("precomputedStart")]
    public SpeculativeContinuationV1? PrecomputedStart { get; init; }
}

/// <summary>Request body for <c>POST /bifrost/v1/workflows:signal</c>.</summary>
public sealed record ServerWorkflowSignalRequest
{
    /// <summary>Gets the target workflow name when submitted over HTTP.</summary>
    [JsonPropertyName("workflowName")]
    public string? WorkflowName { get; init; }

    /// <summary>Gets the target workflow version (defaults to <c>1</c>).</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the logical workflow run scope within the caller's tenant when submitted over HTTP.</summary>
    [JsonPropertyName("scope")]
    public string? Scope { get; init; }

    /// <summary>Gets the signal name declared on the workflow graph.</summary>
    [JsonPropertyName("signalName")]
    public required string SignalName { get; init; }

    /// <summary>Gets the idempotency key deduplicating repeated signal deliveries.</summary>
    [JsonPropertyName("deduplicationId")]
    public required string DeduplicationId { get; init; }

    /// <summary>Gets the signal JSON payload.</summary>
    [JsonPropertyName("payload")]
    public object? Payload { get; init; }
}

/// <summary>Request body for atomic <c>POST /bifrost/v1/workflows:signal-with-start</c>.</summary>
public sealed record ServerWorkflowSignalWithStartRequest
{
    /// <summary>Gets the workflow name.</summary>
    [JsonPropertyName("workflowName")]
    public required string WorkflowName { get; init; }

    /// <summary>Gets the workflow version.</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the logical workflow run scope within the caller's tenant.</summary>
    [JsonPropertyName("scope")]
    public required string Scope { get; init; }

    /// <summary>Gets the initial <c>U-7</c> state envelope used when the run does not yet exist.</summary>
    [JsonPropertyName("initialState")]
    public required StateEnvelopeV1 InitialState { get; init; }

    /// <summary>Gets the signal name to deliver or buffer.</summary>
    [JsonPropertyName("signalName")]
    public required string SignalName { get; init; }

    /// <summary>Gets the idempotency key deduplicating repeated signal deliveries.</summary>
    [JsonPropertyName("signalDeduplicationId")]
    public required string SignalDeduplicationId { get; init; }

    /// <summary>Gets the signal JSON payload.</summary>
    [JsonPropertyName("signalPayload")]
    public object? SignalPayload { get; init; }

    /// <summary>Gets an optional target deployment identifier when starting a new run.</summary>
    [JsonPropertyName("deploymentId")]
    public string? DeploymentId { get; init; }
}

/// <summary>Committed <c>U-7</c> workflow state snapshot returned by <c>Query</c>, <c>Start</c>, and durable <c>Attach</c>.</summary>
public sealed record ServerWorkflowSnapshot
{
    /// <summary>Gets the durable run identifier.</summary>
    [JsonPropertyName("runId")]
    public required Guid RunId { get; init; }

    /// <summary>Gets the owning tenant identifier.</summary>
    [JsonPropertyName("tenant")]
    public required string Tenant { get; init; }

    /// <summary>Gets the workflow name.</summary>
    [JsonPropertyName("workflowName")]
    public required string WorkflowName { get; init; }

    /// <summary>Gets the workflow version.</summary>
    [JsonPropertyName("workflowVersion")]
    public required int WorkflowVersion { get; init; }

    /// <summary>Gets the workflow run scope.</summary>
    [JsonPropertyName("scope")]
    public required string Scope { get; init; }

    /// <summary>Gets the pinned immutable deployment identifier.</summary>
    [JsonPropertyName("deploymentId")]
    public required string DeploymentId { get; init; }

    /// <summary>Gets the 64-hex service graph digest.</summary>
    [JsonPropertyName("graphDigest")]
    public required string GraphDigest { get; init; }

    /// <summary>Gets the current fenced generation.</summary>
    [JsonPropertyName("generation")]
    public required long Generation { get; init; }

    /// <summary>Gets the current monotonic cursor revision.</summary>
    [JsonPropertyName("revision")]
    public required int Revision { get; init; }

    /// <summary>Gets the current lifecycle status.</summary>
    [JsonPropertyName("status")]
    public required ServerWorkflowRunStatus Status { get; init; }

    /// <summary>Gets the current workflow node key, or <see langword="null"/> when terminal.</summary>
    [JsonPropertyName("currentNode")]
    public string? CurrentNode { get; init; }

    /// <summary>Gets the latest committed immutable <c>U-7</c> state envelope.</summary>
    [JsonPropertyName("state")]
    public required StateEnvelopeV1 State { get; init; }

    /// <summary>Gets the UTC timestamp when the run started.</summary>
    [JsonPropertyName("startedAtUtc")]
    public required DateTimeOffset StartedAtUtc { get; init; }

    /// <summary>Gets the UTC timestamp when the cursor last committed.</summary>
    [JsonPropertyName("updatedAtUtc")]
    public required DateTimeOffset UpdatedAtUtc { get; init; }
}

/// <summary>Sideband unary memo write request for <c>POST /bifrost/v1/memos:write</c>.</summary>
public sealed record ServerMemoWriteRequest
{
    /// <summary>Gets the owning tenant.</summary>
    [JsonPropertyName("tenant")]
    public required string Tenant { get; init; }

    /// <summary>Gets an optional invocation identifier verified against the lease token claims when provided.</summary>
    [JsonPropertyName("invocationId")]
    public Guid? InvocationId { get; init; }

    /// <summary>Gets an optional allocator work identifier verified against the lease token claims when provided.</summary>
    [JsonPropertyName("workId")]
    public Guid? WorkId { get; init; }

    /// <summary>Gets the invariant visit effect scope.</summary>
    [JsonPropertyName("effectScope")]
    public required string EffectScope { get; init; }

    /// <summary>Gets the signed scoped lease token.</summary>
    [JsonPropertyName("leaseToken")]
    public required string LeaseToken { get; init; }

    /// <summary>Gets the logical sub-step key.</summary>
    [JsonPropertyName("stepKey")]
    public required string StepKey { get; init; }

    /// <summary>Gets an optional portable schema identifier.</summary>
    [JsonPropertyName("schemaId")]
    public string? SchemaId { get; init; }

    /// <summary>Gets the JSON value to memoize.</summary>
    [JsonPropertyName("value")]
    public object? Value { get; init; }
}

/// <summary>Thrown when an operator verb or awakeable callback conflicts with run lifecycle state or generation fencing.</summary>
public sealed class WorkflowOperatorConflictException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="WorkflowOperatorConflictException"/> class.</summary>
    public WorkflowOperatorConflictException()
        : base("Workflow operator mutation conflicted with the current run state or generation.")
    {
    }

    /// <summary>Initializes a new instance of the <see cref="WorkflowOperatorConflictException"/> class.</summary>
    /// <param name="message">The conflict description.</param>
    public WorkflowOperatorConflictException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="WorkflowOperatorConflictException"/> class.</summary>
    /// <param name="message">The conflict description.</param>
    /// <param name="innerException">The underlying exception.</param>
    public WorkflowOperatorConflictException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>Thrown when a standalone job admission conflicts with an existing operation key under a different payload or parameters.</summary>
public sealed class JobAdmissionConflictException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="JobAdmissionConflictException"/> class.</summary>
    public JobAdmissionConflictException()
        : base("Job admission conflicted with an existing operation key.")
    {
    }

    /// <summary>Initializes a new instance of the <see cref="JobAdmissionConflictException"/> class.</summary>
    /// <param name="message">The conflict description.</param>
    public JobAdmissionConflictException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="JobAdmissionConflictException"/> class.</summary>
    /// <param name="message">The conflict description.</param>
    /// <param name="innerException">The underlying exception.</param>
    public JobAdmissionConflictException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>Thrown when a standalone job admission exceeds the configured pending queue capacity.</summary>
public sealed class JobAdmissionOverloadedException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="JobAdmissionOverloadedException"/> class.</summary>
    public JobAdmissionOverloadedException()
        : base("Pending job queue capacity has been reached.")
    {
    }

    /// <summary>Initializes a new instance of the <see cref="JobAdmissionOverloadedException"/> class.</summary>
    /// <param name="message">The overload description.</param>
    public JobAdmissionOverloadedException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="JobAdmissionOverloadedException"/> class.</summary>
    /// <param name="message">The overload description.</param>
    /// <param name="innerException">The underlying exception.</param>
    public JobAdmissionOverloadedException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>Request body for <c>POST /bifrost/v1/workflows:pause</c>.</summary>
public sealed record ServerWorkflowPauseRequest
{
    /// <summary>Gets the target workflow name when submitted over HTTP.</summary>
    [JsonPropertyName("workflowName")]
    public string? WorkflowName { get; init; }

    /// <summary>Gets the target workflow version (defaults to <c>1</c>).</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the logical workflow run scope within the caller's tenant when submitted over HTTP.</summary>
    [JsonPropertyName("scope")]
    public string? Scope { get; init; }

    /// <summary>Gets an optional expected generation fence.</summary>
    [JsonPropertyName("expectedGeneration")]
    public long? ExpectedGeneration { get; init; }

    /// <summary>Gets an optional operator reason recorded in the audit trail.</summary>
    [JsonPropertyName("reason")]
    public string? Reason { get; init; }

    /// <summary>Gets an optional operator actor identity.</summary>
    [JsonPropertyName("actor")]
    public string? Actor { get; init; }
}

/// <summary>Request body for <c>POST /bifrost/v1/workflows:resume</c>.</summary>
public sealed record ServerWorkflowResumeRequest
{
    /// <summary>Gets the target workflow name when submitted over HTTP.</summary>
    [JsonPropertyName("workflowName")]
    public string? WorkflowName { get; init; }

    /// <summary>Gets the target workflow version (defaults to <c>1</c>).</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the logical workflow run scope within the caller's tenant when submitted over HTTP.</summary>
    [JsonPropertyName("scope")]
    public string? Scope { get; init; }

    /// <summary>Gets an optional expected generation fence.</summary>
    [JsonPropertyName("expectedGeneration")]
    public long? ExpectedGeneration { get; init; }

    /// <summary>Gets an optional target deployment identifier to migrate and upcast onto.</summary>
    [JsonPropertyName("targetDeploymentId")]
    public string? TargetDeploymentId { get; init; }

    /// <summary>Gets an optional operator reason recorded in the audit trail.</summary>
    [JsonPropertyName("reason")]
    public string? Reason { get; init; }

    /// <summary>Gets an optional operator actor identity.</summary>
    [JsonPropertyName("actor")]
    public string? Actor { get; init; }
}

/// <summary>Request body for <c>POST /bifrost/v1/workflows:restart</c>.</summary>
public sealed record ServerWorkflowRestartRequest
{
    /// <summary>Gets the target workflow name when submitted over HTTP.</summary>
    [JsonPropertyName("workflowName")]
    public string? WorkflowName { get; init; }

    /// <summary>Gets the target workflow version (defaults to <c>1</c>).</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the logical workflow run scope within the caller's tenant when submitted over HTTP.</summary>
    [JsonPropertyName("scope")]
    public string? Scope { get; init; }

    /// <summary>Gets the historical workflow node key whose <c>U-7</c> pre-step snapshot should be restored.</summary>
    [JsonPropertyName("fromNode")]
    public required string FromNode { get; init; }

    /// <summary>Gets a value indicating whether sub-step memos recorded at <see cref="FromNode"/> should be cleared.</summary>
    [JsonPropertyName("clearMemos")]
    public bool ClearMemos { get; init; }

    /// <summary>Gets an optional expected generation fence.</summary>
    [JsonPropertyName("expectedGeneration")]
    public long? ExpectedGeneration { get; init; }

    /// <summary>Gets an optional target deployment identifier to migrate and upcast onto.</summary>
    [JsonPropertyName("targetDeploymentId")]
    public string? TargetDeploymentId { get; init; }

    /// <summary>Gets an optional operator reason recorded in the audit trail.</summary>
    [JsonPropertyName("reason")]
    public string? Reason { get; init; }

    /// <summary>Gets an optional operator actor identity.</summary>
    [JsonPropertyName("actor")]
    public string? Actor { get; init; }
}

/// <summary>Request body for <c>POST /bifrost/v1/awakeables:create</c>.</summary>
public sealed record ServerAwakeableCreateRequest
{
    /// <summary>Gets the owning tenant.</summary>
    [JsonPropertyName("tenant")]
    public required string Tenant { get; init; }

    /// <summary>Gets the target workflow name.</summary>
    [JsonPropertyName("workflowName")]
    public required string WorkflowName { get; init; }

    /// <summary>Gets the target workflow version.</summary>
    [JsonPropertyName("workflowVersion")]
    public int WorkflowVersion { get; init; } = 1;

    /// <summary>Gets the workflow run scope.</summary>
    [JsonPropertyName("scope")]
    public required string Scope { get; init; }

    /// <summary>Gets the invariant visit effect scope.</summary>
    [JsonPropertyName("effectScope")]
    public required string EffectScope { get; init; }

    /// <summary>Gets the active step attempt's scoped lease token.</summary>
    [JsonPropertyName("leaseToken")]
    public required string LeaseToken { get; init; }

    /// <summary>Gets the named workflow signal.</summary>
    [JsonPropertyName("signalName")]
    public required string SignalName { get; init; }
}

/// <summary>Request body for <c>POST /bifrost/v1/awakeables:resolve</c>.</summary>
public sealed record ServerAwakeableResolveRequest
{
    /// <summary>Gets the HMAC-authenticated awakeable identifier.</summary>
    [JsonPropertyName("awakeableId")]
    public required string AwakeableId { get; init; }

    /// <summary>Gets the typed resolution payload.</summary>
    [JsonPropertyName("payload")]
    public object? Payload { get; init; }
}

/// <summary>Request body for <c>POST /bifrost/v1/awakeables:reject</c>.</summary>
public sealed record ServerAwakeableRejectRequest
{
    /// <summary>Gets the HMAC-authenticated awakeable identifier.</summary>
    [JsonPropertyName("awakeableId")]
    public required string AwakeableId { get; init; }

    /// <summary>Gets the machine-readable rejection error code.</summary>
    [JsonPropertyName("errorCode")]
    public required string ErrorCode { get; init; }

    /// <summary>Gets the diagnostic rejection reason.</summary>
    [JsonPropertyName("reason")]
    public required string Reason { get; init; }
}
