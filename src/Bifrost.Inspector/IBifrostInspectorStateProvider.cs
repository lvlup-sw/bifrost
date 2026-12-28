// =============================================================================
// <copyright file="IBifrostInspectorStateProvider.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Claims;
using Bifrost.Services;

namespace Bifrost.Inspector;

/// <summary>
/// Supplies live workflow cursors, keyed pool fairness telemetry, and interactive approval decisions to the Bifrost Inspector UI and APIs.
/// </summary>
public interface IBifrostInspectorStateProvider
{
    /// <summary>
    /// Reads live node visit/parked counts and active workflow run cursors for the specified compiled workflow.
    /// </summary>
    /// <param name="workflow">The versioned workflow key.</param>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>A consistent runtime snapshot for the workflow.</returns>
    ValueTask<InspectorWorkflowRuntimeSnapshot> GetWorkflowRuntimeAsync(
        VersionedKey workflow,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads live capacity, concurrency, and per-tenant/per-fairness-key queue slices across all compiled pools.
    /// </summary>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>Ordered pool snapshots for the service.</returns>
    ValueTask<IReadOnlyList<InspectorPoolSnapshot>> GetPoolsAsync(
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads pending (and optionally previously resolved) approval gates across workflow runs.
    /// </summary>
    /// <param name="includeResolved">Whether to include already decided approvals.</param>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>Ordered approval items.</returns>
    ValueTask<IReadOnlyList<InspectorApprovalItem>> GetApprovalsAsync(
        bool includeResolved = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Applies an interactive approval or rejection decision to a parked workflow approval gate.
    /// </summary>
    /// <param name="approvalId">The target approval item identifier.</param>
    /// <param name="request">The operator decision payload.</param>
    /// <param name="cancellationToken">Cancels the asynchronous operation.</param>
    /// <param name="principal">The authenticated host principal. Verify its grant against the approval and derive the receipt actor from this principal before committing.</param>
    /// <returns>A decision result, including <see cref="InspectorApprovalDisposition.NotFound"/> for an unknown approval.</returns>
    ValueTask<InspectorApprovalDecisionResult> DecideApprovalAsync(
        string approvalId,
        InspectorApprovalDecisionRequest request,
        ClaimsPrincipal principal,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Live counters for a single workflow node.
/// </summary>
/// <param name="ActiveCount">Number of active runs currently executing at this node.</param>
/// <param name="ParkedCount">Number of runs currently suspended for approval at this node.</param>
/// <param name="VisitCount">Cumulative visits observed at this node.</param>
public sealed record InspectorNodeLiveCounts(int ActiveCount, int ParkedCount, long VisitCount)
{
    internal static InspectorNodeLiveCounts ForNode(string key, InspectorWorkflowRunSnapshot[] runs, long visits)
    {
        int active = 0;
        int parked = 0;
        foreach (var run in runs)
        {
            if (!StringComparer.Ordinal.Equals(run.CurrentNode, key))
            {
                continue;
            }

            if (run.Status == "WaitingApproval")
            {
                parked++;
            }
            else if (run.Status == "Running")
            {
                active++;
            }
        }

        return new InspectorNodeLiveCounts(active, parked, visits);
    }
}

/// <summary>
/// Snapshot of an individual workflow run tracked by the inspector state provider.
/// </summary>
/// <param name="RunId">Stable run identifier.</param>
/// <param name="WorkflowName">Workflow key name.</param>
/// <param name="WorkflowVersion">Workflow key version.</param>
/// <param name="Tenant">Authorized tenant identifier.</param>
/// <param name="Scope">Application workflow scope.</param>
/// <param name="Generation">Positive workflow generation.</param>
/// <param name="CurrentNode">Current node key where the run cursor sits.</param>
/// <param name="Status">Human-readable run state (<c>Running</c>, <c>WaitingApproval</c>, <c>Completed</c>).</param>
/// <param name="StartedAt">UTC timestamp when the run began.</param>
/// <param name="UpdatedAt">UTC timestamp of the latest transition.</param>
/// <param name="VisitedNodes">Ordered sequence of visited node keys.</param>
public sealed record InspectorWorkflowRunSnapshot(
    string RunId,
    string WorkflowName,
    int WorkflowVersion,
    string Tenant,
    string Scope,
    long Generation,
    string CurrentNode,
    string Status,
    DateTimeOffset StartedAt,
    DateTimeOffset UpdatedAt,
    IReadOnlyList<string> VisitedNodes);

/// <summary>
/// Aggregated runtime state for a compiled workflow version.
/// </summary>
/// <param name="WorkflowName">Workflow key name.</param>
/// <param name="WorkflowVersion">Workflow key version.</param>
/// <param name="NodeCounts">Live active, parked, and total visit counts keyed by node key.</param>
/// <param name="ActiveRuns">Currently tracked runs for this workflow.</param>
public sealed record InspectorWorkflowRuntimeSnapshot(
    string WorkflowName,
    int WorkflowVersion,
    IReadOnlyDictionary<string, InspectorNodeLiveCounts> NodeCounts,
    IReadOnlyList<InspectorWorkflowRunSnapshot> ActiveRuns);

/// <summary>
/// Per-tenant and per-fairness-key occupancy slice inside a pool.
/// </summary>
/// <param name="Tenant">Tenant identifier.</param>
/// <param name="FairnessKey">Projected fairness key (or <c>(unkeyed)</c> for non-keyed pools).</param>
/// <param name="Active">Currently executing handlers for this tenant and key.</param>
/// <param name="Pending">Currently queued jobs waiting for a turn.</param>
/// <param name="Completed">Cumulative completed jobs for this slice.</param>
/// <param name="Failed">Cumulative failed jobs for this slice.</param>
/// <param name="LastWorkClass">Most recent work class (<c>Interactive</c>, <c>Batch</c>, <c>Default</c>).</param>
public sealed record InspectorFairnessSliceSnapshot(
    string Tenant,
    string FairnessKey,
    int Active,
    int Pending,
    long Completed,
    long Failed,
    string LastWorkClass);

/// <summary>
/// Combined static declaration and live runtime snapshot for a compiled pool.
/// </summary>
/// <param name="PoolKey">Stable pool key.</param>
/// <param name="Ordering">Compiled pool ordering policy.</param>
/// <param name="ConfiguredCapacity">Default declared pending capacity.</param>
/// <param name="MinimumCapacity">Minimum allowed pending capacity.</param>
/// <param name="MaximumCapacity">Maximum allowed pending capacity.</param>
/// <param name="PerTenantConcurrency">Maximum concurrent handlers per tenant.</param>
/// <param name="HasFairnessKey">Whether the pool declares a sub-tenant fairness key selector.</param>
/// <param name="FairnessBindingId">Optional portable binding ID for the fairness key projection.</param>
/// <param name="Accepting">Whether the runtime pool is currently accepting admissions.</param>
/// <param name="ActiveWorkers">Current active worker count across the pool.</param>
/// <param name="TargetConcurrency">Current target worker concurrency.</param>
/// <param name="ConcurrencyCeiling">Configured worker concurrency ceiling.</param>
/// <param name="TotalPending">Total queued jobs across all tenants.</param>
/// <param name="PendingCapacity">Effective runtime pending capacity.</param>
/// <param name="RelaxedStripes">Relaxed priority stripe count when <see cref="PoolOrdering.TenantRotationRelaxedPriority"/> is active.</param>
/// <param name="Slices">Ordered tenant and fairness-key occupancy rows.</param>
public sealed record InspectorPoolSnapshot(
    string PoolKey,
    string Ordering,
    int ConfiguredCapacity,
    int MinimumCapacity,
    int MaximumCapacity,
    int PerTenantConcurrency,
    bool HasFairnessKey,
    string? FairnessBindingId,
    bool Accepting,
    int ActiveWorkers,
    int TargetConcurrency,
    int ConcurrencyCeiling,
    int TotalPending,
    int PendingCapacity,
    int? RelaxedStripes,
    IReadOnlyList<InspectorFairnessSliceSnapshot> Slices);

/// <summary>
/// Represents a pending or resolved workflow approval gate item.
/// </summary>
/// <param name="ApprovalId">Unique approval gate instance identifier.</param>
/// <param name="RunId">Associated workflow run identifier.</param>
/// <param name="WorkflowName">Workflow key name.</param>
/// <param name="WorkflowVersion">Workflow key version.</param>
/// <param name="NodeKey">Approval node key in the workflow transition table.</param>
/// <param name="RequiredGrant">Required authorization grant declared on the approval node.</param>
/// <param name="Tenant">Tenant owning the parked workflow run.</param>
/// <param name="Scope">Application scope of the workflow run.</param>
/// <param name="Summary">Operator-facing summary of the item awaiting review.</param>
/// <param name="RequestedAt">UTC instant when the run parked at the approval gate.</param>
/// <param name="Timeout">Optional compiled approval timeout.</param>
/// <param name="Status">Current status (<c>Pending</c>, <c>Approved</c>, <c>Rejected</c>).</param>
/// <param name="DecidedBy">Actor that resolved the gate, when decided.</param>
/// <param name="DecidedAt">UTC instant when the gate was resolved, when decided.</param>
/// <param name="Reason">Optional operator note attached to the decision.</param>
public sealed record InspectorApprovalItem(
    string ApprovalId,
    string RunId,
    string WorkflowName,
    int WorkflowVersion,
    string NodeKey,
    string RequiredGrant,
    string Tenant,
    string Scope,
    string Summary,
    DateTimeOffset RequestedAt,
    TimeSpan? Timeout,
    string Status,
    string? DecidedBy = null,
    DateTimeOffset? DecidedAt = null,
    string? Reason = null);

/// <summary>
/// Request body submitted to resolve a pending approval gate.
/// </summary>
/// <param name="Decision">Either <c>Approved</c> or <c>Rejected</c>.</param>
/// <param name="Actor">Legacy field ignored for HTTP decisions.</param>
/// <param name="Reason">Optional decision justification.</param>
public sealed record InspectorApprovalDecisionRequest(
    string Decision,
    string? Actor = null,
    string? Reason = null);

/// <summary>
/// Receipt emitted when an operator approves or rejects a parked approval gate.
/// </summary>
/// <param name="ReceiptId">Deterministic or generated receipt identifier.</param>
/// <param name="ApprovalId">Resolved approval item identifier.</param>
/// <param name="RunId">Associated workflow run identifier.</param>
/// <param name="WorkflowName">Workflow key name.</param>
/// <param name="WorkflowVersion">Workflow key version.</param>
/// <param name="NodeKey">Approval node key that was decided.</param>
/// <param name="RequiredGrant">Grant satisfied by the decision.</param>
/// <param name="Outcome">Normalized decision outcome (<c>Approved</c> or <c>Rejected</c>).</param>
/// <param name="NextNode">Target node selected from the compiled <c>WorkflowTransitionTable</c>.</param>
/// <param name="Actor">Operator identity recorded on the receipt.</param>
/// <param name="Reason">Optional decision note.</param>
/// <param name="DecidedAt">UTC commit timestamp.</param>
public sealed record InspectorApprovalDecisionReceipt(
    string ReceiptId,
    string ApprovalId,
    string RunId,
    string WorkflowName,
    int WorkflowVersion,
    string NodeKey,
    string RequiredGrant,
    string Outcome,
    string NextNode,
    string Actor,
    string? Reason,
    DateTimeOffset DecidedAt);

/// <summary>
/// Disposition of an approval decision request.
/// </summary>
public enum InspectorApprovalDisposition
{
    /// <summary>The decision was committed (or idempotently replayed).</summary>
    Committed,

    /// <summary>No approval item exists with the requested ID.</summary>
    NotFound,

    /// <summary>The supplied decision value was neither Approved nor Rejected.</summary>
    InvalidDecision,

    /// <summary>The approval was already resolved with a conflicting outcome.</summary>
    Conflict,

    /// <summary>The authenticated operator lacks the required grant or actor identity.</summary>
    Forbidden,
}

/// <summary>
/// Wraps the outcome of <see cref="IBifrostInspectorStateProvider.DecideApprovalAsync"/>.
/// </summary>
/// <param name="Disposition">The outcome classification.</param>
/// <param name="Receipt">The committed receipt when <paramref name="Disposition"/> is <see cref="InspectorApprovalDisposition.Committed"/>.</param>
/// <param name="ErrorMessage">Diagnostic detail when rejected.</param>
public sealed record InspectorApprovalDecisionResult(
    InspectorApprovalDisposition Disposition,
    InspectorApprovalDecisionReceipt? Receipt = null,
    string? ErrorMessage = null);
