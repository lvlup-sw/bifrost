// =============================================================================
// <copyright file="DurableInspectorStateProvider.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Inspector;

/// <summary>
/// Durable <see cref="IBifrostInspectorStateProvider"/> reading workflow cursors, approval gates,
/// and pool occupancy slices through the storage-neutral <see cref="IWorkflowInspectionSource"/> port.
/// </summary>
public sealed class DurableInspectorStateProvider : IBifrostInspectorStateProvider
{
    private const int MaxRunsPerWorkflow = 256;
    private const int MaxApprovals = 256;

    private readonly CompiledService service;
    private readonly IWorkflowInspectionSource source;
    private readonly TimeProvider clock;
    private long revision;

    /// <summary>
    /// Initializes a new instance of the <see cref="DurableInspectorStateProvider"/> class.
    /// </summary>
    /// <param name="service">The compiled Bifrost service graph.</param>
    /// <param name="source">The durable workflow inspection backend.</param>
    /// <param name="clock">Optional clock used for timestamps and SSE polling cadence.</param>
    public DurableInspectorStateProvider(
        CompiledService service,
        IWorkflowInspectionSource source,
        TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(service);
        ArgumentNullException.ThrowIfNull(source);
        this.service = service;
        this.source = source;
        this.clock = clock ?? TimeProvider.System;
    }

    /// <inheritdoc/>
    public async ValueTask<InspectorWorkflowRuntimeSnapshot> GetWorkflowRuntimeAsync(
        VersionedKey workflow,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);

        var table = this.RequireWorkflow(workflow);
        var durableRuns = await this.source.ReadWorkflowRunsAsync(workflow, MaxRunsPerWorkflow, cancellationToken);

        var visitTotals = new Dictionary<string, long>(table.Nodes.Count, StringComparer.Ordinal);
        var runSnapshots = new List<InspectorWorkflowRunSnapshot>(durableRuns.Count);

        foreach (var doc in durableRuns)
        {
            foreach (var nodeKey in doc.VisitedNodes)
            {
                visitTotals[nodeKey] = visitTotals.GetValueOrDefault(nodeKey) + 1;
            }

            var status = ClassifyRunStatus(doc, table);
            var currentNode = doc.NextNode ?? ResolveTerminalNodeKey(table, doc.TerminalOutcome) ?? table.Entry;

            runSnapshots.Add(new InspectorWorkflowRunSnapshot(
                RunId: doc.RunId.ToString("N"),
                WorkflowName: workflow.Name,
                WorkflowVersion: workflow.Version,
                Tenant: doc.Tenant,
                Scope: doc.Scope,
                Generation: doc.Generation,
                CurrentNode: currentNode,
                Status: status,
                StartedAt: doc.StartedAt,
                UpdatedAt: doc.UpdatedAt,
                VisitedNodes: doc.VisitedNodes));
        }

        var orderedRuns = runSnapshots
            .OrderByDescending(run => run.UpdatedAt)
            .ThenBy(run => run.RunId, StringComparer.Ordinal)
            .ToArray();

        var counts = new Dictionary<string, InspectorNodeLiveCounts>(table.Nodes.Count, StringComparer.Ordinal);
        foreach (var nodeKey in table.Nodes.Keys)
        {
            int activeCount = 0;
            int parkedCount = 0;
            foreach (var run in orderedRuns)
            {
                if (!StringComparer.Ordinal.Equals(run.CurrentNode, nodeKey))
                {
                    continue;
                }

                if (StringComparer.Ordinal.Equals(run.Status, "WaitingApproval"))
                {
                    parkedCount++;
                }
                else if (StringComparer.Ordinal.Equals(run.Status, "Running"))
                {
                    activeCount++;
                }
            }

            counts[nodeKey] = new InspectorNodeLiveCounts(
                activeCount,
                parkedCount,
                visitTotals.GetValueOrDefault(nodeKey));
        }

        return new InspectorWorkflowRuntimeSnapshot(
            workflow.Name,
            workflow.Version,
            counts,
            orderedRuns);
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<InspectorPoolSnapshot>> GetPoolsAsync(
        CancellationToken cancellationToken = default)
    {
        var store = await this.source.ReadPoolStoreAsync(cancellationToken);
        var slicesByPool = store.Slices
            .GroupBy(slice => slice.PoolKey, StringComparer.Ordinal)
            .ToDictionary(
                group => group.Key,
                group => group
                    .OrderBy(item => item.Tenant, StringComparer.Ordinal)
                    .ThenBy(item => item.FairnessKey, StringComparer.Ordinal)
                    .Select(item => new InspectorFairnessSliceSnapshot(
                        Tenant: item.Tenant,
                        FairnessKey: item.FairnessKey,
                        Active: item.Active,
                        Pending: item.Pending,
                        Completed: item.Completed,
                        Failed: item.Failed,
                        LastWorkClass: nameof(PoolWorkClass.Default)))
                    .ToArray(),
                StringComparer.Ordinal);

        var compiledPools = this.service.Dispatcher.Pools;
        var results = new List<InspectorPoolSnapshot>(compiledPools.Length);
        foreach (var pool in compiledPools.OrderBy(item => item.Key, StringComparer.Ordinal))
        {
            var poolSlices = slicesByPool.TryGetValue(pool.Key, out var foundSlices)
                ? foundSlices
                : [];
            store.Pools.TryGetValue(pool.Key, out var dbConfig);

            int activeWorkers = poolSlices.Sum(slice => slice.Active);
            int totalPending = poolSlices.Sum(slice => slice.Pending);
            int effectiveCapacity = dbConfig?.WorkflowCapacity ?? pool.Capacity;
            int effectiveTenantConcurrency = dbConfig?.WorkflowTenantCapacity ?? pool.PerTenantConcurrency;
            int? stripes = dbConfig is { RelaxedStripes: > 0 } ? dbConfig.RelaxedStripes : null;

            results.Add(new InspectorPoolSnapshot(
                PoolKey: pool.Key,
                Ordering: pool.Ordering.ToString(),
                ConfiguredCapacity: pool.Capacity,
                MinimumCapacity: pool.MinimumCapacity,
                MaximumCapacity: pool.MaximumCapacity,
                PerTenantConcurrency: effectiveTenantConcurrency,
                HasFairnessKey: pool.FairnessKey is not null,
                FairnessBindingId: pool.FairnessKey?.Id,
                Accepting: totalPending < effectiveCapacity,
                ActiveWorkers: activeWorkers,
                TargetConcurrency: Math.Max(1, effectiveTenantConcurrency),
                ConcurrencyCeiling: Math.Max(1, pool.MaximumCapacity),
                TotalPending: totalPending,
                PendingCapacity: effectiveCapacity,
                RelaxedStripes: stripes,
                Slices: poolSlices));
        }

        return results;
    }

    /// <inheritdoc/>
    public async ValueTask<IReadOnlyList<InspectorApprovalItem>> GetApprovalsAsync(
        bool includeResolved = false,
        CancellationToken cancellationToken = default)
    {
        var docs = await this.source.ReadApprovalsAsync(includeResolved, MaxApprovals, cancellationToken);
        var items = new List<InspectorApprovalItem>(docs.Count);

        foreach (var doc in docs)
        {
            if (!this.TryFindWorkflow(doc.Workflow, out var table) ||
                !table.Nodes.TryGetValue(doc.NodeKey, out var node))
            {
                continue;
            }

            string requiredGrant = node.ApprovalGrant ?? "bifrost.approval";
            string summary = string.Create(
                CultureInfo.InvariantCulture,
                $"Workflow '{doc.Workflow.Name}' v{doc.Workflow.Version} scope '{doc.Scope}' parked at '{doc.NodeKey}'.");

            items.Add(new InspectorApprovalItem(
                ApprovalId: doc.CursorId.ToString("N"),
                RunId: doc.RunId.ToString("N"),
                WorkflowName: doc.Workflow.Name,
                WorkflowVersion: doc.Workflow.Version,
                NodeKey: doc.NodeKey,
                RequiredGrant: requiredGrant,
                Tenant: doc.Tenant,
                Scope: doc.Scope,
                Summary: summary,
                RequestedAt: doc.OpenedAt,
                Timeout: node.Timeout,
                Status: doc.Status,
                DecidedBy: doc.Actor,
                DecidedAt: doc.DecidedAt));
        }

        return items
            .OrderByDescending(item => StringComparer.Ordinal.Equals(item.Status, "Pending"))
            .ThenByDescending(item => item.RequestedAt)
            .ThenBy(item => item.ApprovalId, StringComparer.Ordinal)
            .ToArray();
    }

    /// <inheritdoc/>
    public async ValueTask<InspectorApprovalDecisionResult> DecideApprovalAsync(
        string approvalId,
        InspectorApprovalDecisionRequest request,
        ClaimsPrincipal principal,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(approvalId);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(principal);

        if (!TryParseDecision(request.Decision, out bool approved, out string normalizedOutcome))
        {
            return new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.InvalidDecision,
                ErrorMessage: "Decision must be 'Approved' or 'Rejected'.");
        }

        if (!Guid.TryParse(approvalId, out var cursorId) || cursorId == Guid.Empty)
        {
            return new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.NotFound,
                ErrorMessage: $"Approval '{approvalId}' was not found.");
        }

        var existing = await this.source.FindApprovalAsync(cursorId, cancellationToken);
        if (existing is null || !this.TryFindWorkflow(existing.Workflow, out var table) ||
            !table.Nodes.TryGetValue(existing.NodeKey, out var node))
        {
            return new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.NotFound,
                ErrorMessage: $"Approval '{approvalId}' was not found.");
        }

        string requiredGrant = node.ApprovalGrant ?? "bifrost.approval";
        var authorized = AuthorizeOperator(principal, existing.Tenant, requiredGrant);
        if (authorized is null)
        {
            return new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.Forbidden,
                ErrorMessage: "An authenticated operator with the required grant and tenant scope must decide this approval.");
        }

        string? reason = string.IsNullOrWhiteSpace(request.Reason) ? null : request.Reason.Trim();
        var grants = principal.Identities
            .Where(id => id.IsAuthenticated)
            .SelectMany(id => id.FindAll("grant"))
            .Select(claim => claim.Value)
            .ToHashSet(StringComparer.Ordinal);
        Guid decisionId = ComputeDecisionId(cursorId, authorized, approved);

        var committed = await this.source.DecideApprovalAsync(
            cursorId,
            decisionId,
            authorized,
            approved,
            grants,
            cancellationToken);

        if (committed is null || StringComparer.Ordinal.Equals(committed.Status, "Pending"))
        {
            return new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.Conflict,
                ErrorMessage: $"Approval '{approvalId}' is no longer actionable.");
        }

        if (!StringComparer.Ordinal.Equals(committed.Status, normalizedOutcome) ||
            !StringComparer.Ordinal.Equals(committed.Actor, authorized))
        {
            return new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.Conflict,
                ErrorMessage: $"Approval '{approvalId}' was already decided as '{committed.Status}'.");
        }

        Interlocked.Increment(ref this.revision);
        var edge = approved ? EdgeKind.Approved : EdgeKind.Rejected;
        string nextNode = table.FindEdge(existing.NodeKey, edge)?.Target ?? "(completed)";
        DateTimeOffset decidedAt = committed.DecidedAt ?? this.clock.GetUtcNow();

        return new InspectorApprovalDecisionResult(
            InspectorApprovalDisposition.Committed,
            new InspectorApprovalDecisionReceipt(
                ReceiptId: (committed.DecisionId ?? decisionId).ToString("N"),
                ApprovalId: committed.CursorId.ToString("N"),
                RunId: committed.RunId.ToString("N"),
                WorkflowName: committed.Workflow.Name,
                WorkflowVersion: committed.Workflow.Version,
                NodeKey: committed.NodeKey,
                RequiredGrant: requiredGrant,
                Outcome: committed.Status,
                NextNode: nextNode,
                Actor: authorized,
                Reason: reason,
                DecidedAt: decidedAt));
    }

    /// <summary>
    /// Emits revision ticks for SSE clients connected to a durable Inspector host.
    /// </summary>
    /// <param name="cancellationToken">Cancels the SSE watch stream.</param>
    /// <returns>An asynchronous stream of monotonic revision numbers.</returns>
    public async IAsyncEnumerable<long> WatchRevisionsAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        yield return Interlocked.Increment(ref this.revision);
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2), this.clock);
        while (await timer.WaitForNextTickAsync(cancellationToken))
        {
            yield return Interlocked.Increment(ref this.revision);
        }
    }

    private static string? AuthorizeOperator(ClaimsPrincipal principal, string runTenant, string requiredGrant)
    {
        foreach (var identity in principal.Identities)
        {
            if (!identity.IsAuthenticated)
            {
                continue;
            }

            if (!string.IsNullOrEmpty(requiredGrant) && !identity.HasClaim("grant", requiredGrant))
            {
                continue;
            }

            var tenantClaims = identity.FindAll("bifrost:tenant").Select(claim => claim.Value).Distinct(StringComparer.Ordinal).ToArray();
            if (tenantClaims.Length > 0 && (tenantClaims.Length != 1 || !StringComparer.Ordinal.Equals(tenantClaims[0], runTenant)))
            {
                continue;
            }

            string? actor = identity.FindFirst(ClaimTypes.NameIdentifier)?.Value
                ?? identity.FindFirst("sub")?.Value
                ?? identity.Name;
            if (!string.IsNullOrWhiteSpace(actor))
            {
                return actor;
            }
        }

        return null;
    }

    private static Guid ComputeDecisionId(Guid cursorId, string actor, bool approved)
    {
        string raw = string.Create(CultureInfo.InvariantCulture, $"inspector-approval:{cursorId:N}:{actor}:{(approved ? 1 : 0)}");
        Span<byte> digest = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(raw), digest);
        return new Guid(digest[..16]);
    }

    private static bool TryParseDecision(string? value, out bool approved, out string normalized)
    {
        if (string.Equals(value, "Approved", StringComparison.OrdinalIgnoreCase))
        {
            approved = true;
            normalized = "Approved";
            return true;
        }

        if (string.Equals(value, "Rejected", StringComparison.OrdinalIgnoreCase))
        {
            approved = false;
            normalized = "Rejected";
            return true;
        }

        approved = false;
        normalized = string.Empty;
        return false;
    }

    private static string ClassifyRunStatus(WorkflowInspectedRun doc, WorkflowTransitionTable table)
    {
        if (doc.NextNode is null)
        {
            return doc.TerminalOutcome switch
            {
                EdgeKind.Failure => "Failed",
                EdgeKind.Cancelled => "Cancelled",
                EdgeKind.TimedOut => "TimedOut",
                _ => "Completed",
            };
        }

        if (table.Nodes.TryGetValue(doc.NextNode, out var node))
        {
            if (node.Kind == NodeKind.Approval)
            {
                return "WaitingApproval";
            }

            if (node.Kind == NodeKind.Signal)
            {
                return "WaitingSignal";
            }

            if (node.Kind == NodeKind.Sleep)
            {
                return "Sleeping";
            }
        }

        return "Running";
    }

    private static string? ResolveTerminalNodeKey(WorkflowTransitionTable table, EdgeKind? outcome)
    {
        if (outcome is null)
        {
            return null;
        }

        return table.Nodes.Values.FirstOrDefault(node => node.Kind == NodeKind.End)?.Key;
    }

    private WorkflowTransitionTable RequireWorkflow(VersionedKey workflow) =>
        this.TryFindWorkflow(workflow, out var table)
            ? table
            : throw new ArgumentException($"Workflow '{workflow.Name}' version {workflow.Version} is not part of compiled service '{this.service.Graph.ServiceKey}'.", nameof(workflow));

    private bool TryFindWorkflow(VersionedKey workflow, out WorkflowTransitionTable table)
    {
        foreach (var candidate in this.service.Transitions)
        {
            if (candidate.Key == workflow)
            {
                table = candidate;
                return true;
            }
        }

        table = null!;
        return false;
    }
}
