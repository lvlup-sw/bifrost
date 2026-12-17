// -----------------------------------------------------------------------
// <copyright file="ContinuationContracts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution.Continuation;

/// <summary>The durable address of one dispatch visit within a tenant and generation.</summary>
public sealed record DispatchAddress(string Tenant, string Scope, long Generation, Guid InvocationId);

/// <summary>The pinned graph and active lineage of a workflow's state.</summary>
public sealed record WorkflowRunIdentity(
    string Tenant, string Scope, long Generation, VersionedKey Workflow, string GraphDigest)
{
    /// <summary>The pinned executable activation, absent only on pre-activation runs.</summary>
    public string? ActivationId { get; init; }
}

/// <summary>The immutable request created for a single visit to a dispatch node.</summary>
public sealed record DispatchIntent(
    WorkflowRunIdentity Run,
    string Node,
    Guid CursorId,
    Guid InvocationId,
    VersionedKey Job,
    string InputSchema,
    string ResultSchema,
    string OperationKey,
    DateTimeOffset AdmissionDeadline,
    ImmutableArray<byte> InputBytes)
{
    /// <summary>The exact worker executable and schema readers selected by this activation.</summary>
    public ActivatedJobExecutable? Executable { get; init; }

    /// <summary>Absolute UTC cutoff for durable work, inherited unchanged by child runs.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTimeOffset? ExecutionDeadline { get; init; }

    /// <summary>The original per-attempt execution timeout, or null for an unbounded attempt.</summary>
    public TimeSpan? ExecutionTimeout { get; init; }

    /// <summary>The original per-visit attempt ceiling and retry delay, or null for deployment defaults.</summary>
    public RetryPolicy? AuthoredRetry { get; init; }

    /// <summary>The correlation address passed to allocation and admission retries.</summary>
    [JsonIgnore]
    public DispatchAddress Address => new(this.Run.Tenant, this.Run.Scope, this.Run.Generation, this.InvocationId);
}

/// <summary>The state of a persisted dispatch visit.</summary>
public enum DispatchPhase
{
    /// <summary>The visit has an intent and still needs a linked admission receipt.</summary>
    AwaitingAdmission,

    /// <summary>The visit has a work ID and awaits its current committed outcome.</summary>
    AwaitingOutcome,

    /// <summary>The work needs review and later outcomes still target this visit.</summary>
    AwaitingReview,

    /// <summary>The visit selected a terminal transition or a successor.</summary>
    Completed,

    /// <summary>A newer generation fenced the visit.</summary>
    Superseded,
}

/// <summary>The immutable request plus durable progress for its one dispatch visit.</summary>
public sealed record DispatchVisit(
    DispatchIntent Intent, DispatchPhase Phase, Guid? WorkId = null, long LastOutcomeRevision = 0,
    bool CancellationRequested = false);

/// <summary>A notice identifying a particular revision without supplying authoritative outcome values.</summary>
public sealed record OutcomeNotification(DispatchAddress Address, Guid WorkId, long Revision);

/// <summary>The matching outcome read from committed storage, including application result data.</summary>
/// <remarks>Use the compiled success, failure, cancellation, supersession or review-required disposition.</remarks>
public sealed record CommittedDispatchOutcome(
    OutcomeNotification Notification,
    EdgeKind Kind,
    string? ResultSchema = null,
    JsonElement Result = default,
    string? FailureCode = null,
    string? Detail = null);

/// <summary>A guarded read of the workflow visit and the current linked work.</summary>
public sealed record ContinuationObservation(
    long WorkflowRevision,
    long ActiveGeneration,
    DispatchVisit Visit,
    JsonElement State,
    long? CurrentWorkRevision,
    CommittedDispatchOutcome? CommittedOutcome);

/// <summary>The visit update, state, and successor that storage must apply atomically.</summary>
public sealed record ContinuationMutation(
    DispatchVisit Before,
    DispatchVisit After,
    JsonElement State,
    string? NextNode,
    Guid? NextCursorId,
    DispatchIntent? NextIntent);

/// <summary>How the coordinator handled a committed outcome notification.</summary>
public enum ContinuationDisposition
{
    /// <summary>The transition is ready to stage, or the supplied transaction successfully staged it.</summary>
    Selected,

    /// <summary>The visit or revision was already consumed or replaced.</summary>
    Ignored,

    /// <summary>A newer active generation fences this visit.</summary>
    Superseded,

    /// <summary>Storage cannot establish a trustworthy visit or outcome to continue.</summary>
    Reconcile,

    /// <summary>The observed state changed before the compare-and-stage write.</summary>
    Conflict,
}

/// <summary>The outcome of planning or staging a continuation.</summary>
public sealed record ContinuationDecision(
    ContinuationDisposition Disposition,
    ContinuationMutation? Mutation = null,
    string? Reason = null);
