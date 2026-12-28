// =============================================================================
// <copyright file="InMemoryInspectorStateProvider.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Claims;
using System.Threading.Channels;
using Bifrost.Conventions;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Inspector;

/// <summary>
/// Thread-safe in-process <see cref="IBifrostInspectorStateProvider"/> backed by <see cref="LocalDispatcher"/>
/// and an in-memory workflow run, keyed fairness slice, and approval gate tracker.
/// The tracker keeps the last 256 terminal runs and up to 256 visits per run.
/// Manual receipts can be replayed while their approval is among the last 256 resolved approvals.
/// </summary>
public sealed class InMemoryInspectorStateProvider : IBifrostInspectorStateProvider
{
    private const int CompletedRunCapacity = 256;
    private const int VisitsPerRun = 256;
    private const int ResolvedApprovalCapacity = 256;

    private readonly Lock gate = new();
    private readonly CompiledService service;
    private readonly LocalDispatcher? dispatcher;
    private readonly TimeProvider clock;
    private readonly Dictionary<string, MutableRun> runs = new(StringComparer.Ordinal);
    private readonly Dictionary<(VersionedKey Workflow, string Node), long> visits = [];
    private readonly Dictionary<string, MutableApproval> approvals = new(StringComparer.Ordinal);
    private readonly LinkedList<string> completedRuns = [];
    private readonly Queue<string> resolvedApprovals = new();
    private readonly Dictionary<(string Pool, string Tenant, string Key), MutableSlice> slices = [];
    private readonly List<Channel<long>> subscribers = [];
    private long revision;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryInspectorStateProvider"/> class.
    /// </summary>
    /// <param name="service">The compiled Bifrost service graph.</param>
    /// <param name="dispatcher">An optional process-local dispatcher for live pool health and relaxed stripe telemetry.</param>
    /// <param name="clock">An optional clock used for timestamps.</param>
    public InMemoryInspectorStateProvider(
        CompiledService service,
        LocalDispatcher? dispatcher = null,
        TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(service);
        this.service = service;
        this.dispatcher = dispatcher;
        this.clock = clock ?? TimeProvider.System;
    }

    /// <summary>Gets the monotonically increasing state revision incremented on every tracked mutation.</summary>
    public long Revision => Interlocked.Read(ref this.revision);

    /// <summary>
    /// Records that a job entered a pool queue for a specific tenant and fairness key.
    /// </summary>
    /// <param name="poolKey">The compiled pool key.</param>
    /// <param name="tenant">The tenant identifier.</param>
    /// <param name="fairnessKey">The sub-tenant fairness key, or <c>(unkeyed)</c>.</param>
    /// <param name="workClass">The work priority class.</param>
    public void RecordJobQueued(
        string poolKey,
        string tenant,
        string fairnessKey = "(unkeyed)",
        PoolWorkClass workClass = PoolWorkClass.Default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(poolKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var normalizedKey = string.IsNullOrWhiteSpace(fairnessKey) ? "(unkeyed)" : fairnessKey;

        lock (this.gate)
        {
            var slice = this.GetOrCreateSlice(poolKey, tenant, normalizedKey);
            slice.Pending++;
            slice.LastWorkClass = workClass.ToString();
            this.BumpRevisionLocked();
        }
    }

    /// <summary>Removes a queued attempt that ended before its handler started.</summary>
    /// <param name="poolKey">The compiled pool key.</param>
    /// <param name="tenant">The tenant identifier.</param>
    /// <param name="fairnessKey">The sub-tenant fairness key.</param>
    public void RecordJobRemovedBeforeStart(string poolKey, string tenant, string fairnessKey)
    {
        var normalizedKey = string.IsNullOrWhiteSpace(fairnessKey) ? "(unkeyed)" : fairnessKey;
        lock (this.gate)
        {
            if (!this.slices.TryGetValue((poolKey, tenant, normalizedKey), out var slice) || slice.Pending <= 0)
            {
                return;
            }

            slice.Pending--;
            this.BumpRevisionLocked();
        }
    }

    /// <summary>
    /// Transitions a previously queued job slice from pending to active execution.
    /// </summary>
    /// <param name="poolKey">The compiled pool key.</param>
    /// <param name="tenant">The tenant identifier.</param>
    /// <param name="fairnessKey">The sub-tenant fairness key, or <c>(unkeyed)</c>.</param>
    /// <param name="workClass">The work priority class.</param>
    public void RecordJobStarted(
        string poolKey,
        string tenant,
        string fairnessKey = "(unkeyed)",
        PoolWorkClass workClass = PoolWorkClass.Default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(poolKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var normalizedKey = string.IsNullOrWhiteSpace(fairnessKey) ? "(unkeyed)" : fairnessKey;

        lock (this.gate)
        {
            var slice = this.GetOrCreateSlice(poolKey, tenant, normalizedKey);
            if (slice.Pending > 0)
            {
                slice.Pending--;
            }

            slice.Active++;
            slice.LastWorkClass = workClass.ToString();
            this.BumpRevisionLocked();
        }
    }

    /// <summary>
    /// Records completion or failure of an active job attempt for a tenant and fairness key.
    /// </summary>
    /// <param name="poolKey">The compiled pool key.</param>
    /// <param name="tenant">The tenant identifier.</param>
    /// <param name="fairnessKey">The sub-tenant fairness key, or <c>(unkeyed)</c>.</param>
    /// <param name="succeeded">Whether the handler completed without error.</param>
    public void RecordJobCompleted(
        string poolKey,
        string tenant,
        string fairnessKey = "(unkeyed)",
        bool succeeded = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(poolKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var normalizedKey = string.IsNullOrWhiteSpace(fairnessKey) ? "(unkeyed)" : fairnessKey;

        lock (this.gate)
        {
            var slice = this.GetOrCreateSlice(poolKey, tenant, normalizedKey);
            if (slice.Active > 0)
            {
                slice.Active--;
            }
            else if (slice.Pending > 0)
            {
                slice.Pending--;
            }

            if (succeeded)
            {
                slice.Completed++;
            }
            else
            {
                slice.Failed++;
            }

            this.BumpRevisionLocked();
        }
    }

    /// <summary>
    /// Starts or advances a tracked workflow run cursor to the specified compiled node.
    /// </summary>
    /// <param name="runId">Stable workflow run identifier.</param>
    /// <param name="workflow">Compiled workflow versioned key.</param>
    /// <param name="tenant">Tenant owning the run.</param>
    /// <param name="scope">Application workflow scope.</param>
    /// <param name="currentNode">Compiled node key where the run cursor now sits.</param>
    /// <param name="status">Optional status override; defaults based on whether <paramref name="currentNode"/> is an <see cref="NodeKind.End"/> node.</param>
    /// <param name="generation">Positive workflow generation.</param>
    /// <returns>The updated immutable run snapshot.</returns>
    public InspectorWorkflowRunSnapshot RecordWorkflowVisit(
        string runId,
        VersionedKey workflow,
        string tenant,
        string scope,
        string currentNode,
        string? status = null,
        long generation = 1)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(runId);
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(currentNode);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);

        var table = this.RequireWorkflow(workflow);
        if (!table.Nodes.TryGetValue(currentNode, out var node))
        {
            throw new ArgumentException($"Workflow '{workflow.Name}@{workflow.Version}' has no node '{currentNode}'.", nameof(currentNode));
        }

        var now = this.clock.GetUtcNow();
        var effectiveStatus = status ?? (node.Kind == NodeKind.End ? "Completed" : "Running");

        lock (this.gate)
        {
            var run = this.FindRunForUpdate(runId, workflow, tenant, scope, generation);
            if (run is null)
            {
                run = new MutableRun(runId, workflow, tenant, scope, generation, currentNode, effectiveStatus, now);
                this.runs[runId] = run;
            }
            else
            {
                run.CurrentNode = currentNode;
                run.Status = effectiveStatus;
                run.UpdatedAt = now;
                run.AddVisit(currentNode);
            }

            this.UpdateCompletedHistory(run);
            this.visits[(workflow, currentNode)] = this.visits.GetValueOrDefault((workflow, currentNode)) + 1;
            this.BumpRevisionLocked();
            return run.ToSnapshot();
        }
    }

    /// <summary>
    /// Parks a workflow run at an <see cref="NodeKind.Approval"/> gate and registers a pending operator review item.
    /// </summary>
    /// <param name="runId">Stable workflow run identifier.</param>
    /// <param name="workflow">Compiled workflow versioned key.</param>
    /// <param name="nodeKey">Compiled approval node key.</param>
    /// <param name="tenant">Tenant owning the run.</param>
    /// <param name="scope">Application workflow scope.</param>
    /// <param name="summary">Operator-readable context shown in the Pending Approvals drawer.</param>
    /// <param name="approvalId">Optional globally unique approval identifier; generated if omitted. Only reuse it to retry the same park operation.</param>
    /// <param name="generation">Positive workflow generation.</param>
    /// <returns>The created pending approval item.</returns>
    public InspectorApprovalItem ParkForApproval(
        string runId,
        VersionedKey workflow,
        string nodeKey,
        string tenant,
        string scope,
        string summary,
        string? approvalId = null,
        long generation = 1)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(runId);
        ArgumentNullException.ThrowIfNull(workflow);
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(summary);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);

        var table = this.RequireWorkflow(workflow);
        if (!table.Nodes.TryGetValue(nodeKey, out var node) || node.Kind != NodeKind.Approval)
        {
            throw new ArgumentException($"Node '{nodeKey}' is not an Approval gate in workflow '{workflow.Name}@{workflow.Version}'.", nameof(nodeKey));
        }

        var id = string.IsNullOrWhiteSpace(approvalId) ? $"apr-{Guid.NewGuid():N}" : approvalId.Trim();
        var now = this.clock.GetUtcNow();
        var grant = node.ApprovalGrant ?? "bifrost.approval";

        lock (this.gate)
        {
            if (this.approvals.TryGetValue(id, out var existing))
            {
                if (existing.RunId == runId && existing.Generation == generation && existing.Workflow == workflow
                    && existing.NodeKey == nodeKey && existing.Tenant == tenant && existing.Scope == scope
                    && existing.Summary == summary)
                {
                    return existing.ToSnapshot();
                }

                throw new InvalidOperationException($"Approval ID '{id}' is already used by another park operation.");
            }

            var run = this.FindRunForUpdate(runId, workflow, tenant, scope, generation);
            if (run is null)
            {
                run = new MutableRun(runId, workflow, tenant, scope, generation, table.Entry, "WaitingApproval", now);
                this.runs[runId] = run;
                CountEntryVisit(workflow, nodeKey, table);
            }

            run.CurrentNode = nodeKey;
            run.Status = "WaitingApproval";
            run.UpdatedAt = now;
            if (run.Visited[^1] != nodeKey)
            {
                run.AddVisit(nodeKey);
            }

            this.UpdateCompletedHistory(run);
            this.visits[(workflow, nodeKey)] = this.visits.GetValueOrDefault((workflow, nodeKey)) + 1;

            var item = new MutableApproval(
                id,
                runId,
                generation,
                workflow,
                nodeKey,
                grant,
                tenant,
                scope,
                summary,
                now,
                node.Timeout);
            this.approvals.Add(id, item);
            run.CurrentApprovalId = id;
            this.BumpRevisionLocked();
            return item.ToSnapshot();
        }

        void CountEntryVisit(VersionedKey workflow, string nodeKey, WorkflowTransitionTable table)
        {
            if (table.Entry != nodeKey)
            {
                this.visits[(workflow, table.Entry)] = this.visits.GetValueOrDefault((workflow, table.Entry)) + 1;
            }
        }
    }

    /// <inheritdoc/>
    public ValueTask<InspectorWorkflowRuntimeSnapshot> GetWorkflowRuntimeAsync(
        VersionedKey workflow,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workflow);
        cancellationToken.ThrowIfCancellationRequested();
        var table = this.RequireWorkflow(workflow);

        lock (this.gate)
        {
            return SnapshotWorkflowLocked(workflow, table);
        }

        ValueTask<InspectorWorkflowRuntimeSnapshot> SnapshotWorkflowLocked(VersionedKey workflow, WorkflowTransitionTable table)
        {
            this.ResolveExpiredApprovals();
            var matchingRuns = this.runs.Values
                .Where(run => run.Workflow == workflow)
                .OrderByDescending(run => run.UpdatedAt)
                .ThenBy(run => run.RunId, StringComparer.Ordinal)
                .Select(run => run.ToSnapshot())
                .ToArray();

            var counts = new Dictionary<string, InspectorNodeLiveCounts>(table.Nodes.Count, StringComparer.Ordinal);
            foreach (var nodeKey in table.Nodes.Keys)
            {
                var visits = this.visits.GetValueOrDefault((workflow, nodeKey));
                counts[nodeKey] = InspectorNodeLiveCounts.ForNode(nodeKey, matchingRuns, visits);
            }

            return ValueTask.FromResult(new InspectorWorkflowRuntimeSnapshot(
                workflow.Name,
                workflow.Version,
                counts,
                matchingRuns));
        }
    }

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<InspectorPoolSnapshot>> GetPoolsAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var pools = this.service.Dispatcher.Pools;
        var results = new List<InspectorPoolSnapshot>(pools.Length);

        lock (this.gate)
        {
            foreach (var pool in pools.OrderBy(p => p.Key, StringComparer.Ordinal))
            {
                results.Add(SnapshotPool(pool));
            }
        }

        return ValueTask.FromResult<IReadOnlyList<InspectorPoolSnapshot>>(results);

        InspectorPoolSnapshot SnapshotPool(PoolDefinition pool)
        {
            var health = this.dispatcher?.FindPoolHealth(pool.Key);
            var topology = this.dispatcher?.GetRelaxedTopology(pool.Key);

            var poolSlices = this.slices
                .Where(kvp => StringComparer.Ordinal.Equals(kvp.Key.Pool, pool.Key))
                .OrderBy(kvp => kvp.Key.Tenant, StringComparer.Ordinal)
                .ThenBy(kvp => kvp.Key.Key, StringComparer.Ordinal)
                .Select(kvp => new InspectorFairnessSliceSnapshot(
                    kvp.Key.Tenant,
                    kvp.Key.Key,
                    kvp.Value.Active,
                    kvp.Value.Pending,
                    kvp.Value.Completed,
                    kvp.Value.Failed,
                    kvp.Value.LastWorkClass))
                .ToArray();

            int trackedActive = poolSlices.Sum(s => s.Active);
            int trackedPending = poolSlices.Sum(s => s.Pending);

            bool accepting = health?.Accepting ?? true;
            int activeWorkers = health?.Concurrency.Active ?? trackedActive;
            int targetConcurrency = health?.Concurrency.Target ?? Math.Max(1, pool.PerTenantConcurrency);
            int ceiling = health?.Concurrency.Ceiling ?? Math.Max(targetConcurrency, pool.PerTenantConcurrency);
            int totalPending = health?.Pending ?? trackedPending;
            int pendingCapacity = health?.PendingCapacity ?? pool.Capacity;

            return new InspectorPoolSnapshot(
                PoolKey: pool.Key,
                Ordering: pool.Ordering.ToString(),
                ConfiguredCapacity: pool.Capacity,
                MinimumCapacity: pool.MinimumCapacity,
                MaximumCapacity: pool.MaximumCapacity,
                PerTenantConcurrency: pool.PerTenantConcurrency,
                HasFairnessKey: pool.FairnessKey is not null,
                FairnessBindingId: pool.FairnessKey?.Id,
                Accepting: accepting,
                ActiveWorkers: activeWorkers,
                TargetConcurrency: targetConcurrency,
                ConcurrencyCeiling: ceiling,
                TotalPending: totalPending,
                PendingCapacity: pendingCapacity,
                RelaxedStripes: topology?.StripeCount,
                Slices: poolSlices);
        }
    }

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<InspectorApprovalItem>> GetApprovalsAsync(
        bool includeResolved = false,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (this.gate)
        {
            this.ResolveExpiredApprovals();
            var items = this.approvals.Values
                .Where(item => includeResolved || StringComparer.Ordinal.Equals(item.Status, "Pending"))
                .OrderByDescending(item => StringComparer.Ordinal.Equals(item.Status, "Pending"))
                .ThenByDescending(item => item.RequestedAt)
                .ThenBy(item => item.ApprovalId, StringComparer.Ordinal)
                .Select(item => item.ToSnapshot())
                .ToArray();

            return ValueTask.FromResult<IReadOnlyList<InspectorApprovalItem>>(items);
        }
    }

    /// <inheritdoc/>
    public ValueTask<InspectorApprovalDecisionResult> DecideApprovalAsync(
        string approvalId,
        InspectorApprovalDecisionRequest request,
        ClaimsPrincipal principal,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(approvalId);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(principal);
        cancellationToken.ThrowIfCancellationRequested();

        if (!TryParseDecision(request.Decision, out var edgeKind, out var normalizedOutcome))
        {
            return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.InvalidDecision,
                ErrorMessage: "Decision must be 'Approved' or 'Rejected'."));
        }

        string? reason = string.IsNullOrWhiteSpace(request.Reason) ? null : request.Reason.Trim();

        lock (this.gate)
        {
            return ApplyDecisionLocked(approvalId, principal, edgeKind, normalizedOutcome, reason);
        }

        ValueTask<InspectorApprovalDecisionResult> ApplyDecisionLocked(
            string approvalId,
            ClaimsPrincipal principal,
            EdgeKind edgeKind,
            string normalizedOutcome,
            string? reason)
        {
            if (!this.approvals.TryGetValue(approvalId, out var item))
            {
                return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                    InspectorApprovalDisposition.NotFound,
                    ErrorMessage: $"Approval '{approvalId}' was not found."));
            }

            var actor = principal.Identities.Where(identity =>
                    identity.IsAuthenticated && identity.HasClaim("grant", item.RequiredGrant))
                .Select(identity => identity.FindFirst(ClaimTypes.NameIdentifier)?.Value
                    ?? identity.FindFirst("sub")?.Value ?? identity.Name)
                .FirstOrDefault(name => !string.IsNullOrWhiteSpace(name));
            if (actor is null)
            {
                return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                    InspectorApprovalDisposition.Forbidden,
                    ErrorMessage: "An authenticated operator with the required grant must decide this approval."));
            }

            var now = this.clock.GetUtcNow();
            if (item.Status == "Pending" && this.TryGetCurrentRun(item, out var run))
            {
                if (!item.HasExpired(now))
                {
                    var receipt = this.ResolveApproval(item, run, edgeKind, normalizedOutcome, actor, reason, now);
                    return ValueTask.FromResult(new InspectorApprovalDecisionResult(InspectorApprovalDisposition.Committed, receipt));
                }

                this.ResolveApproval(item, run, EdgeKind.Rejected, "TimedOut", actor: null, reason: null, now);
            }

            if (item.Status == normalizedOutcome && item.Receipt is { } existingReceipt)
            {
                return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                    InspectorApprovalDisposition.Committed,
                    existingReceipt));
            }

            return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.Conflict,
                ErrorMessage: $"Approval '{approvalId}' is no longer actionable ({item.Status})."));
        }
    }

    private MutableRun? FindRunForUpdate(string runId, VersionedKey workflow, string tenant, string scope, long generation)
    {
        if (!this.runs.TryGetValue(runId, out var run))
        {
            return null;
        }

        if (run.Workflow != workflow || run.Tenant != tenant || run.Scope != scope || run.Generation > generation)
        {
            throw new InvalidOperationException($"The workflow event does not match the current run '{runId}'.");
        }

        if (run.CurrentApprovalId is { } approvalId)
        {
            var approval = this.approvals[approvalId];
            approval.Status = "Superseded";
            approval.DecidedAt = this.clock.GetUtcNow();
            run.CurrentApprovalId = null;
            this.RetainResolvedApproval(approvalId);
        }

        if (run.Generation == generation)
        {
            return run;
        }

        if (run.CompletedHistoryNode is { } completed)
        {
            this.completedRuns.Remove(completed);
        }

        return null;
    }

    private void UpdateCompletedHistory(MutableRun run)
    {
        if (run.CompletedHistoryNode is { } existing)
        {
            this.completedRuns.Remove(existing);
            run.CompletedHistoryNode = null;
        }

        if (run.Status is not ("Completed" or "Failed" or "Cancelled" or "Superseded"))
        {
            return;
        }

        run.CompletedHistoryNode = this.completedRuns.AddLast(run.RunId);
        if (this.completedRuns.Count <= CompletedRunCapacity)
        {
            return;
        }

        this.runs.Remove(this.completedRuns.First!.Value);
        this.completedRuns.RemoveFirst();
    }

    private void RetainResolvedApproval(string approvalId)
    {
        this.resolvedApprovals.Enqueue(approvalId);
        if (this.resolvedApprovals.Count > ResolvedApprovalCapacity)
        {
            this.approvals.Remove(this.resolvedApprovals.Dequeue());
        }
    }

    private bool TryGetCurrentRun(MutableApproval item, out MutableRun run) =>
        this.runs.TryGetValue(item.RunId, out run!)
        && run.CurrentApprovalId == item.ApprovalId && run.Generation == item.Generation;

    private void ResolveExpiredApprovals()
    {
        var now = this.clock.GetUtcNow();
        foreach (var item in this.approvals.Values.Where(item => item.Status == "Pending" && item.HasExpired(now)).ToArray())
        {
            if (this.TryGetCurrentRun(item, out var run))
            {
                this.ResolveApproval(item, run, EdgeKind.Rejected, "TimedOut", actor: null, reason: null, now);
            }
        }
    }

    private InspectorApprovalDecisionReceipt? ResolveApproval(
        MutableApproval item, MutableRun run, EdgeKind edgeKind, string outcome, string? actor, string? reason, DateTimeOffset now)
    {
        var table = this.RequireWorkflow(item.Workflow);
        var target = table.FindEdge(item.NodeKey, edgeKind)?.Target;

        item.Status = outcome;
        item.DecidedBy = actor;
        item.DecidedAt = now;
        item.Reason = reason;

        run.CurrentApprovalId = null;
        run.UpdatedAt = now;
        run.Status = "Completed";
        if (target is not null && table.Nodes.TryGetValue(target, out var targetNode))
        {
            run.CurrentNode = target;
            run.AddVisit(target);
            this.visits[(item.Workflow, target)] = this.visits.GetValueOrDefault((item.Workflow, target)) + 1;
            run.Status = targetNode.Kind == NodeKind.End ? "Completed" : "Running";
        }

        if (actor is not null)
        {
            item.Receipt = new InspectorApprovalDecisionReceipt(
                string.Create(CultureInfo.InvariantCulture, $"rcpt-{item.ApprovalId}-{now.ToUnixTimeMilliseconds()}"),
                item.ApprovalId,
                item.RunId,
                item.Workflow.Name,
                item.Workflow.Version,
                item.NodeKey,
                item.RequiredGrant,
                outcome,
                target ?? "(completed)",
                actor,
                reason,
                now);
        }

        this.UpdateCompletedHistory(run);
        this.RetainResolvedApproval(item.ApprovalId);
        this.BumpRevisionLocked();
        return item.Receipt;
    }

    /// <summary>
    /// Streams state revision ticks whenever workflow cursors, pool slices, or approval states change.
    /// </summary>
    /// <param name="cancellationToken">Cancels the subscription.</param>
    /// <returns>An asynchronous stream of monotonic state revisions.</returns>
    public async IAsyncEnumerable<long> WatchRevisionsAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        using var subscription = new RevisionSubscription(this);
        await foreach (var revision in subscription.Reader.ReadAllAsync(cancellationToken))
        {
            yield return revision;
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct RevisionSubscription : IDisposable
    {
        private readonly InMemoryInspectorStateProvider owner;
        private readonly Channel<long> channel;

        internal RevisionSubscription(InMemoryInspectorStateProvider owner)
        {
            this.owner = owner;
            this.channel = Channel.CreateBounded<long>(new BoundedChannelOptions(16)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
            });

            lock (owner.gate)
            {
                owner.subscribers.Add(this.channel);
                this.channel.Writer.TryWrite(owner.revision);
            }
        }

        internal ChannelReader<long> Reader => this.channel.Reader;

        public void Dispose()
        {
            lock (this.owner.gate)
            {
                this.owner.subscribers.Remove(this.channel);
            }

            this.channel.Writer.TryComplete();
        }
    }

    private static bool TryParseDecision(string? raw, out EdgeKind edgeKind, out string normalized)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            edgeKind = default;
            normalized = string.Empty;
            return false;
        }

        switch (raw.Trim().ToLowerInvariant())
        {
            case "approve":
            case "approved":
                edgeKind = EdgeKind.Approved;
                normalized = "Approved";
                return true;
            case "reject":
            case "rejected":
                edgeKind = EdgeKind.Rejected;
                normalized = "Rejected";
                return true;
            default:
                edgeKind = default;
                normalized = string.Empty;
                return false;
        }
    }

    private WorkflowTransitionTable RequireWorkflow(VersionedKey workflow)
    {
        foreach (var table in this.service.Transitions)
        {
            if (table.Key == workflow)
            {
                return table;
            }
        }

        throw new ArgumentException($"Compiled service '{this.service.Graph.ServiceKey}' has no workflow '{workflow.Name}@{workflow.Version}'.", nameof(workflow));
    }

    private MutableSlice GetOrCreateSlice(string poolKey, string tenant, string fairnessKey)
    {
        var key = (poolKey, tenant, fairnessKey);
        if (!this.slices.TryGetValue(key, out var slice))
        {
            slice = new MutableSlice();
            this.slices.Add(key, slice);
        }

        return slice;
    }

    private void BumpRevisionLocked()
    {
        var next = Interlocked.Increment(ref this.revision);
        foreach (var subscriber in this.subscribers)
        {
            subscriber.Writer.TryWrite(next);
        }
    }

    private sealed class MutableSlice
    {
        public int Active { get; set; }

        public int Pending { get; set; }

        public long Completed { get; set; }

        public long Failed { get; set; }

        public string LastWorkClass { get; set; } = "Default";
    }

    private sealed class MutableRun(
        string runId,
        VersionedKey workflow,
        string tenant,
        string scope,
        long generation,
        string currentNode,
        string status,
        DateTimeOffset startedAt)
    {
        public string RunId { get; } = runId;

        public VersionedKey Workflow { get; } = workflow;

        public string Tenant { get; } = tenant;

        public string Scope { get; } = scope;

        public long Generation { get; } = generation;

        public string CurrentNode { get; set; } = currentNode;

        public string Status { get; set; } = status;

        public DateTimeOffset StartedAt { get; } = startedAt;

        public DateTimeOffset UpdatedAt { get; set; } = startedAt;

        public List<string> Visited { get; } = [currentNode];

        public string? CurrentApprovalId { get; set; }

        public LinkedListNode<string>? CompletedHistoryNode { get; set; }

        public void AddVisit(string nodeKey)
        {
            if (this.Visited.Count == VisitsPerRun)
            {
                this.Visited.RemoveAt(0);
            }

            this.Visited.Add(nodeKey);
        }

        public InspectorWorkflowRunSnapshot ToSnapshot() => new(
            this.RunId,
            this.Workflow.Name,
            this.Workflow.Version,
            this.Tenant,
            this.Scope,
            this.Generation,
            this.CurrentNode,
            this.Status,
            this.StartedAt,
            this.UpdatedAt,
            [.. this.Visited]);
    }

    private sealed class MutableApproval(
        string approvalId,
        string runId,
        long generation,
        VersionedKey workflow,
        string nodeKey,
        string requiredGrant,
        string tenant,
        string scope,
        string summary,
        DateTimeOffset requestedAt,
        TimeSpan? timeout)
    {
        public string ApprovalId { get; } = approvalId;

        public long Generation { get; } = generation;

        public InspectorApprovalDecisionReceipt? Receipt { get; set; }

        public bool HasExpired(DateTimeOffset now) =>
            this.Timeout is { } duration && now - this.RequestedAt >= duration;

        public string RunId { get; } = runId;

        public VersionedKey Workflow { get; } = workflow;

        public string NodeKey { get; } = nodeKey;

        public string RequiredGrant { get; } = requiredGrant;

        public string Tenant { get; } = tenant;

        public string Scope { get; } = scope;

        public string Summary { get; } = summary;

        public DateTimeOffset RequestedAt { get; } = requestedAt;

        public TimeSpan? Timeout { get; } = timeout;

        public string Status { get; set; } = "Pending";

        public string? DecidedBy { get; set; }

        public DateTimeOffset? DecidedAt { get; set; }

        public string? Reason { get; set; }

        public InspectorApprovalItem ToSnapshot() => new(
            this.ApprovalId,
            this.RunId,
            this.Workflow.Name,
            this.Workflow.Version,
            this.NodeKey,
            this.RequiredGrant,
            this.Tenant,
            this.Scope,
            this.Summary,
            this.RequestedAt,
            this.Timeout,
            this.Status,
            this.DecidedBy,
            this.DecidedAt,
            this.Reason);
    }
}
