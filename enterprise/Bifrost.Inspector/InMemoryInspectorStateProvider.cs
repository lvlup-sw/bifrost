// =============================================================================
// <copyright file="InMemoryInspectorStateProvider.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Inspector;

/// <summary>
/// Thread-safe in-process <see cref="IBifrostInspectorStateProvider"/> backed by <see cref="LocalDispatcher"/>
/// and an in-memory workflow run, keyed fairness slice, and approval gate tracker.
/// </summary>
public sealed class InMemoryInspectorStateProvider : IBifrostInspectorStateProvider
{
    private readonly Lock gate = new();
    private readonly CompiledService service;
    private readonly LocalDispatcher? dispatcher;
    private readonly TimeProvider clock;
    private readonly Dictionary<string, MutableRun> runs = new(StringComparer.Ordinal);
    private readonly Dictionary<(VersionedKey Workflow, string Node), long> visits = [];
    private readonly Dictionary<string, MutableApproval> approvals = new(StringComparer.Ordinal);
    private readonly Dictionary<string, InspectorApprovalDecisionReceipt> receipts = new(StringComparer.Ordinal);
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
            if (!this.runs.TryGetValue(runId, out var run))
            {
                run = new MutableRun(runId, workflow, tenant, scope, generation, currentNode, effectiveStatus, now);
                this.runs.Add(runId, run);
            }
            else
            {
                run.CurrentNode = currentNode;
                run.Status = effectiveStatus;
                run.UpdatedAt = now;
                run.Visited.Add(currentNode);
            }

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
    /// <param name="approvalId">Optional explicit approval identifier; generated if omitted.</param>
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

        var id = string.IsNullOrWhiteSpace(approvalId) ? $"apr-{Guid.NewGuid():N}"[..16] : approvalId.Trim();
        var now = this.clock.GetUtcNow();
        var grant = node.ApprovalGrant ?? "bifrost.approval";

        lock (this.gate)
        {
            if (!this.runs.TryGetValue(runId, out var run))
            {
                run = new MutableRun(runId, workflow, tenant, scope, generation, nodeKey, "WaitingApproval", now);
                if (!StringComparer.Ordinal.Equals(table.Entry, nodeKey))
                {
                    run.Visited.Insert(0, table.Entry);
                    this.visits[(workflow, table.Entry)] = this.visits.GetValueOrDefault((workflow, table.Entry)) + 1;
                }

                this.runs.Add(runId, run);
            }
            else
            {
                run.CurrentNode = nodeKey;
                run.Status = "WaitingApproval";
                run.UpdatedAt = now;
                if (run.Visited.Count == 0 || !StringComparer.Ordinal.Equals(run.Visited[^1], nodeKey))
                {
                    run.Visited.Add(nodeKey);
                }
            }

            this.visits[(workflow, nodeKey)] = this.visits.GetValueOrDefault((workflow, nodeKey)) + 1;

            var item = new MutableApproval(
                id,
                runId,
                workflow,
                nodeKey,
                grant,
                tenant,
                scope,
                summary,
                now,
                node.Timeout);
            this.approvals[id] = item;
            this.BumpRevisionLocked();
            return item.ToSnapshot();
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
            var matchingRuns = this.runs.Values
                .Where(run => run.Workflow == workflow)
                .OrderByDescending(run => run.UpdatedAt)
                .ThenBy(run => run.RunId, StringComparer.Ordinal)
                .Select(run => run.ToSnapshot())
                .ToArray();

            var counts = new Dictionary<string, InspectorNodeLiveCounts>(table.Nodes.Count, StringComparer.Ordinal);
            foreach (var nodeKey in table.Nodes.Keys)
            {
                int activeCount = 0;
                int parkedCount = 0;
                foreach (var run in matchingRuns)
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

                long visitCount = this.visits.GetValueOrDefault((workflow, nodeKey));
                counts[nodeKey] = new InspectorNodeLiveCounts(activeCount, parkedCount, visitCount);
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
                int activeWorkers = health is { } h ? Math.Max(h.Concurrency.Active, trackedActive) : trackedActive;
                int targetConcurrency = health?.Concurrency.Target ?? Math.Max(1, pool.PerTenantConcurrency);
                int ceiling = health?.Concurrency.Ceiling ?? Math.Max(targetConcurrency, pool.PerTenantConcurrency);
                int totalPending = health is { } hp ? Math.Max(hp.Pending, trackedPending) : trackedPending;
                int pendingCapacity = health?.PendingCapacity ?? pool.Capacity;

                results.Add(new InspectorPoolSnapshot(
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
                    Slices: poolSlices));
            }
        }

        return ValueTask.FromResult<IReadOnlyList<InspectorPoolSnapshot>>(results);
    }

    /// <inheritdoc/>
    public ValueTask<IReadOnlyList<InspectorApprovalItem>> GetApprovalsAsync(
        bool includeResolved = false,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (this.gate)
        {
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
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(approvalId);
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();

        if (!TryParseDecision(request.Decision, out var edgeKind, out var normalizedOutcome))
        {
            return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.InvalidDecision,
                ErrorMessage: "Decision must be 'Approved' or 'Rejected'."));
        }

        string actor = string.IsNullOrWhiteSpace(request.Actor) ? "aspire-operator" : request.Actor.Trim();
        string? reason = string.IsNullOrWhiteSpace(request.Reason) ? null : request.Reason.Trim();

        lock (this.gate)
        {
            if (!this.approvals.TryGetValue(approvalId, out var item))
            {
                return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                    InspectorApprovalDisposition.NotFound,
                    ErrorMessage: $"Approval '{approvalId}' was not found."));
            }

            if (!StringComparer.Ordinal.Equals(item.Status, "Pending"))
            {
                if (StringComparer.Ordinal.Equals(item.Status, normalizedOutcome)
                    && this.receipts.TryGetValue(approvalId, out var existingReceipt))
                {
                    return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                        InspectorApprovalDisposition.Committed,
                        existingReceipt));
                }

                return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                    InspectorApprovalDisposition.Conflict,
                    ErrorMessage: $"Approval '{approvalId}' was already resolved as '{item.Status}'."));
            }

            var table = this.RequireWorkflow(item.Workflow);
            var edge = table.FindEdge(item.NodeKey, edgeKind);
            var nextNode = edge?.Target ?? "(completed)";
            var now = this.clock.GetUtcNow();

            item.Status = normalizedOutcome;
            item.DecidedBy = actor;
            item.DecidedAt = now;
            item.Reason = reason;

            if (this.runs.TryGetValue(item.RunId, out var run))
            {
                run.UpdatedAt = now;
                if (edge?.Target is { } targetKey && table.Nodes.TryGetValue(targetKey, out var targetNode))
                {
                    run.CurrentNode = targetKey;
                    run.Visited.Add(targetKey);
                    this.visits[(item.Workflow, targetKey)] = this.visits.GetValueOrDefault((item.Workflow, targetKey)) + 1;
                    run.Status = targetNode.Kind == NodeKind.End ? "Completed" : "Running";
                }
                else
                {
                    run.Status = "Completed";
                }
            }

            var receiptId = string.Create(
                CultureInfo.InvariantCulture,
                $"rcpt-{approvalId}-{now.ToUnixTimeMilliseconds()}");
            var receipt = new InspectorApprovalDecisionReceipt(
                ReceiptId: receiptId,
                ApprovalId: item.ApprovalId,
                RunId: item.RunId,
                WorkflowName: item.Workflow.Name,
                WorkflowVersion: item.Workflow.Version,
                NodeKey: item.NodeKey,
                RequiredGrant: item.RequiredGrant,
                Outcome: normalizedOutcome,
                NextNode: nextNode,
                Actor: actor,
                Reason: reason,
                DecidedAt: now);

            this.receipts[approvalId] = receipt;
            this.BumpRevisionLocked();
            return ValueTask.FromResult(new InspectorApprovalDecisionResult(
                InspectorApprovalDisposition.Committed,
                receipt));
        }
    }

    /// <summary>
    /// Streams state revision ticks whenever workflow cursors, pool slices, or approval states change.
    /// </summary>
    /// <param name="cancellationToken">Cancels the subscription.</param>
    /// <returns>An asynchronous stream of monotonic state revisions.</returns>
    public async IAsyncEnumerable<long> WatchRevisionsAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var channel = Channel.CreateBounded<long>(new BoundedChannelOptions(16)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
        });

        lock (this.gate)
        {
            this.subscribers.Add(channel);
            channel.Writer.TryWrite(this.revision);
        }

        try
        {
            await foreach (var rev in channel.Reader.ReadAllAsync(cancellationToken))
            {
                yield return rev;
            }
        }
        finally
        {
            lock (this.gate)
            {
                this.subscribers.Remove(channel);
            }

            channel.Writer.TryComplete();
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
