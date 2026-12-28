// =============================================================================
// <copyright file="IWorkflowInspectionSource.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Collections;
using Bifrost.Services;

namespace Bifrost.Execution;

/// <summary>
/// Storage-agnostic inspection port implemented by durable execution backends so operational UIs
/// such as <c>LevelUp.Bifrost.Inspector</c> can inspect live workflow cursors, pool occupancy,
/// and approval gates without taking direct database driver dependencies.
/// </summary>
public interface IWorkflowInspectionSource
{
    /// <summary>
    /// Reads every open workflow run and the most recent closed runs for the specified compiled workflow version.
    /// </summary>
    /// <param name="workflow">The versioned workflow key.</param>
    /// <param name="maxRuns">Maximum number of runs to return. Open runs are always returned, so the result can exceed this bound.</param>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>Durable run cursor records for the workflow.</returns>
    ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsAsync(
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads every open workflow run and the most recent closed runs belonging to <paramref name="tenant"/>
    /// before applying <paramref name="maxRuns"/>.
    /// </summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="workflow">The versioned workflow key.</param>
    /// <param name="maxRuns">Maximum number of runs to return. Open runs are always returned, so the result can exceed this bound.</param>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>Durable run cursor records for the tenant and workflow.</returns>
    async ValueTask<IReadOnlyList<WorkflowInspectedRun>> ReadWorkflowRunsForTenantAsync(
        string tenant,
        VersionedKey workflow,
        int maxRuns,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var all = await this.ReadWorkflowRunsAsync(workflow, maxRuns, cancellationToken);
        return all.Where(tenant, static (tenant, run) => string.Equals(run.Tenant, tenant, StringComparison.Ordinal)).ToArray();
    }

    /// <summary>
    /// Reads live pool configuration overrides and tenant/fairness-key occupancy slices from the durable allocator.
    /// </summary>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>Pool configuration overrides and occupancy slices.</returns>
    ValueTask<WorkflowInspectedPoolStore> ReadPoolStoreAsync(
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads pending (and optionally resolved) workflow approval gate records.
    /// </summary>
    /// <param name="includeResolved">Whether to include already decided approvals.</param>
    /// <param name="maxApprovals">Maximum number of approval items to return.</param>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>Durable approval records.</returns>
    ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsAsync(
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads pending (and optionally resolved) workflow approval gate records belonging to <paramref name="tenant"/>
    /// before applying <paramref name="maxApprovals"/>.
    /// </summary>
    /// <param name="tenant">The owning tenant identifier.</param>
    /// <param name="includeResolved">Whether to include already decided approvals.</param>
    /// <param name="maxApprovals">Maximum number of approval items to return.</param>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>Durable approval records for the tenant.</returns>
    async ValueTask<IReadOnlyList<WorkflowInspectedApproval>> ReadApprovalsForTenantAsync(
        string tenant,
        bool includeResolved,
        int maxApprovals,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var approvals = await this.ReadApprovalsAsync(includeResolved, maxApprovals, cancellationToken);
        return approvals.Where(tenant, static (tenant, item) => string.Equals(item.Tenant, tenant, StringComparison.Ordinal)).ToArray();
    }

    /// <summary>
    /// Finds a single durable approval record by its cursor identifier.
    /// </summary>
    /// <param name="cursorId">The approval cursor identifier.</param>
    /// <param name="cancellationToken">Cancels the asynchronous read.</param>
    /// <returns>The matching approval record, or <see langword="null"/> when absent.</returns>
    ValueTask<WorkflowInspectedApproval?> FindApprovalAsync(
        Guid cursorId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Commits an authorized operator approval or rejection decision through the durable workflow coordinator.
    /// </summary>
    /// <param name="cursorId">The approval cursor identifier.</param>
    /// <param name="decisionId">Deterministic decision identifier.</param>
    /// <param name="actor">Authenticated operator identifier.</param>
    /// <param name="approved">Whether the operator approved the gate.</param>
    /// <param name="grants">Authenticated grants held by the operator.</param>
    /// <param name="cancellationToken">Cancels the asynchronous operation.</param>
    /// <returns>The committed approval state after arbitration, or <see langword="null"/> if no longer actionable.</returns>
    ValueTask<WorkflowInspectedApproval?> DecideApprovalAsync(
        Guid cursorId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Storage-neutral view of a durable workflow run cursor and its visited node trail.
/// </summary>
/// <param name="RunId">Deterministic run document identifier.</param>
/// <param name="Workflow">Versioned workflow key.</param>
/// <param name="Tenant">Owning tenant identifier.</param>
/// <param name="Scope">Workflow scope identifier.</param>
/// <param name="Generation">Positive workflow generation.</param>
/// <param name="NextNode">Current active/parked node key, or <see langword="null"/> when terminal.</param>
/// <param name="TerminalOutcome">Terminal edge disposition when <paramref name="NextNode"/> is <see langword="null"/>.</param>
/// <param name="StartedAt">UTC start timestamp.</param>
/// <param name="UpdatedAt">UTC timestamp of latest observed transition.</param>
/// <param name="VisitedNodes">Ordered sequence of visited node keys.</param>
public sealed record WorkflowInspectedRun(
    Guid RunId,
    VersionedKey Workflow,
    string Tenant,
    string Scope,
    long Generation,
    string? NextNode,
    EdgeKind? TerminalOutcome,
    DateTimeOffset StartedAt,
    DateTimeOffset UpdatedAt,
    IReadOnlyList<string> VisitedNodes);

/// <summary>
/// Durable pool configuration overrides and live tenant/fairness occupancy slices.
/// </summary>
/// <param name="Pools">Database pool configuration overrides keyed by pool name.</param>
/// <param name="Slices">Live occupancy slices across pools, tenants, and fairness keys.</param>
public sealed record WorkflowInspectedPoolStore(
    IReadOnlyDictionary<string, WorkflowInspectedPoolConfig> Pools,
    IReadOnlyList<WorkflowInspectedPoolSlice> Slices);

/// <summary>
/// Database-configured capacity and stripe overrides for a durable pool.
/// </summary>
/// <param name="WorkflowCapacity">Configured pending workflow capacity override.</param>
/// <param name="WorkflowTenantCapacity">Configured per-tenant concurrency override.</param>
/// <param name="RelaxedStripes">Active relaxed stripe count, or zero when unstriped.</param>
public sealed record WorkflowInspectedPoolConfig(
    int? WorkflowCapacity,
    int? WorkflowTenantCapacity,
    int RelaxedStripes);

/// <summary>
/// Live occupancy counters for one `(Pool, Tenant, FairnessKey)` slice in the durable allocator.
/// </summary>
/// <param name="PoolKey">Compiled pool key.</param>
/// <param name="Tenant">Tenant identifier.</param>
/// <param name="FairnessKey">Projected fairness key or <c>(unkeyed)</c>.</param>
/// <param name="Active">Active leased work count.</param>
/// <param name="Pending">Queued unleased work count.</param>
/// <param name="Completed">Retained succeeded work count.</param>
/// <param name="Failed">Retained failed, timed-out, or review-required work count.</param>
public sealed record WorkflowInspectedPoolSlice(
    string PoolKey,
    string Tenant,
    string FairnessKey,
    int Active,
    int Pending,
    long Completed,
    long Failed);

/// <summary>
/// Storage-neutral view of a durable workflow approval gate cursor.
/// </summary>
/// <param name="CursorId">Approval document / cursor identifier.</param>
/// <param name="RunId">Associated workflow run document identifier.</param>
/// <param name="Workflow">Versioned workflow key.</param>
/// <param name="NodeKey">Approval node key.</param>
/// <param name="Tenant">Owning tenant identifier.</param>
/// <param name="Scope">Workflow scope identifier.</param>
/// <param name="Generation">Positive workflow generation.</param>
/// <param name="OpenedAt">UTC timestamp when the run parked at the gate.</param>
/// <param name="Status">Normalized status (<c>Pending</c>, <c>Approved</c>, <c>Rejected</c>, <c>TimedOut</c>).</param>
/// <param name="DecisionId">Committed decision identifier, when decided.</param>
/// <param name="Actor">Operator identity recorded on the committed decision, when decided.</param>
/// <param name="DecidedAt">UTC decision timestamp, when decided.</param>
public sealed record WorkflowInspectedApproval(
    Guid CursorId,
    Guid RunId,
    VersionedKey Workflow,
    string NodeKey,
    string Tenant,
    string Scope,
    long Generation,
    DateTimeOffset OpenedAt,
    string Status,
    Guid? DecisionId = null,
    string? Actor = null,
    DateTimeOffset? DecidedAt = null);
