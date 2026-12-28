// =============================================================================
// <copyright file="DependencyDemand.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using Bifrost.Durable.Allocation;

namespace Bifrost.Durable;

internal readonly record struct CapacityLane(string Tenant, string Key, string? Provider, long Slots, long Active, long Due);

/// <summary>Computes the maximum simultaneous starts allowed by overlapping tenant and dependency capacities.</summary>
internal sealed class DependencyDemand
{
    // Each unit of flow represents one start: source -> tenant -> dependency -> sink.
    // Residual edges can move a flexible tenant to another key so a constrained tenant can start.
    private readonly Node _source = new();
    private readonly Node _sink = new();
    private readonly Dictionary<string, Node> _tenants = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Node> _keys = new(StringComparer.Ordinal);

    private List<Node>? _capacityNodes;

    // An unused protected slot has an edge only to its owner. Unreserved slots can
    // reach any eligible tenant. A nested reservation bypasses both shared edges.
    internal WorkerDemand Measure(AllocationLimits limits, int concurrency, List<CapacityLane> rows, CancellationToken token)
    {
        var policy = limits.Capacity!;
        var plan = new CapacityPlan(policy, limits.Pool, limits.PerTenant, limits.FairnessKey?.Concurrency);
        bool protect = policy.Mode == CapacityMode.Protected;
        long active = SumActive(rows);
        long due = SumDue(rows);
        var common = new Node();
        _capacityNodes = [common];
        var byTenant = rows.ToLookup(row => row.Tenant);
        var keys = policy.Shares.Where(item => item.Key is not null).ToLookup(item => item.Tenant);
        long reserved = 0;
        var tenants = policy.Shares.Select(item => item.Tenant).Concat(byTenant.Select(group => group.Key)).Distinct();
        foreach (var tenant in tenants)
        {
            var uses = byTenant[tenant];
            var byKey = uses.ToLookup(item => item.Key);
            var occupied = SumActive(uses);
            long nested = protect ? ComputeNestedProtectedFloor(keys[tenant], byKey) : 0;
            long needed = protect ? Math.Max(nested, plan.Floor(tenant) - occupied) : 0;
            reserved += needed;
            var owner = new Node();
            _tenants.Add(tenant, owner);
            var free = Math.Max(0, Math.Min(concurrency, plan.Ceiling(tenant)) - occupied);
            Connect(common, owner, Math.Max(0, free - needed));
            Connect(_source, owner, Math.Max(0, Math.Min(free, needed) - nested));
            this.ConnectTenantKeyGroups(owner, tenant, byKey, plan, protect);
        }

        Connect(_source, common, Math.Max(0, limits.Pool - active - reserved));
        long runnable = MaximumStarts(token);
        return new(active, runnable, due - runnable);
    }

    private static long SumActive(IEnumerable<CapacityLane> rows)
    {
        long sum = 0;
        foreach (var row in rows)
        {
            sum += row.Active;
        }

        return sum;
    }

    private static long SumDue(IEnumerable<CapacityLane> rows)
    {
        long sum = 0;
        foreach (var row in rows)
        {
            sum += row.Due;
        }

        return sum;
    }

    private static long ComputeNestedProtectedFloor(
        IEnumerable<CapacityShare> tenantShares,
        ILookup<string, CapacityLane> byKey)
    {
        long nested = 0;
        foreach (var item in tenantShares)
        {
            nested += Math.Max(0, item.Floor - SumActive(byKey[item.Key!]));
        }

        return nested;
    }

    private void ConnectTenantKeyGroups(
        Node owner,
        string tenant,
        ILookup<string, CapacityLane> byKey,
        CapacityPlan plan,
        bool protect)
    {
        var capacityNodes = _capacityNodes!;
        foreach (var group in byKey)
        {
            long held = SumActive(group);
            long owed = protect ? Math.Max(0, plan.Floor(tenant, group.Key) - held) : 0;
            var lane = new Node();
            capacityNodes.Add(lane);
            Connect(_source, lane, owed);
            Connect(owner, lane, Math.Max(0, plan.KeyCeiling(tenant, group.Key) - held - owed));
            this.ConnectGroupRows(lane, group);
        }
    }

    private void ConnectGroupRows(Node lane, IEnumerable<CapacityLane> group)
    {
        foreach (var row in group)
        {
            if (row.Due == 0) continue;
            if (row.Provider is not { } provider)
            {
                Connect(lane, _sink, row.Due);
                continue;
            }

            var resource = this.GetOrConnectResourceNode(provider, row.Slots);
            Connect(lane, resource, row.Due);
        }
    }

    private Node GetOrConnectResourceNode(string provider, long slots)
    {
        if (!_keys.TryGetValue(provider, out var resource))
        {
            resource = new Node();
            _keys.Add(provider, resource);
            Connect(resource, _sink, slots);
        }

        return resource;
    }

    internal void Add(string tenant, string key, long tenantSlots, long keySlots, long due)
    {
        if (!_tenants.TryGetValue(tenant, out var tenantNode))
        {
            tenantNode = new Node();
            _tenants.Add(tenant, tenantNode);
            Connect(_source, tenantNode, tenantSlots);
        }

        if (!_keys.TryGetValue(key, out var keyNode))
        {
            keyNode = new Node();
            _keys.Add(key, keyNode);
            Connect(keyNode, _sink, keySlots);
        }

        Connect(tenantNode, keyNode, due);
    }

    /// <remarks>
    /// Dinic's algorithm pushes whole batches along shortest residual paths.
    /// An explicit stack handles alternating paths that span many tenants and dependency keys.
    /// </remarks>
    internal long MaximumStarts(CancellationToken cancellationToken)
    {
        var queue = new Queue<Node>();
        var path = new Stack<Edge>();
        long total = 0;
        while (BuildLevels(queue, cancellationToken))
        {
            var node = _source;
            while (this.TryAdvanceDinicStep(path, ref node, ref total, cancellationToken))
            {
            }
        }

        return total;
    }

    private bool TryAdvanceDinicStep(
        Stack<Edge> path,
        ref Node node,
        ref long total,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (node == _sink)
        {
            total += AugmentBlockingPath(path);
            path.Clear();
            node = _source;
            return true;
        }

        if (node.Next < node.Edges.Count)
        {
            var edge = node.Edges[node.Next];
            if (edge.Remaining > 0 && edge.To.Level == node.Level + 1)
            {
                path.Push(edge);
                node = edge.To;
            }
            else
            {
                node.Next++;
            }

            return true;
        }

        if (path.TryPop(out var used))
        {
            node = used.Reverse.To;
            node.Next++;
            return true;
        }

        return false;
    }

    private static long AugmentBlockingPath(Stack<Edge> path)
    {
        long starts = long.MaxValue;
        foreach (var edge in path)
        {
            if (edge.Remaining < starts)
            {
                starts = edge.Remaining;
            }
        }

        foreach (var edge in path)
        {
            edge.Remaining -= starts;
            edge.Reverse.Remaining += starts;
        }

        return starts;
    }

    private bool BuildLevels(Queue<Node> queue, CancellationToken cancellationToken)
    {
        foreach (var node in _tenants.Values)
        {
            node.Reset();
        }

        foreach (var node in _keys.Values)
        {
            node.Reset();
        }

        if (_capacityNodes is not null)
        {
            foreach (var node in _capacityNodes) node.Reset();
        }

        _sink.Reset();
        _source.Reset();
        _source.Level = 0;
        queue.Enqueue(_source);
        while (queue.TryDequeue(out var node))
        {
            cancellationToken.ThrowIfCancellationRequested();
            EnqueueUnvisitedNeighbors(queue, node);
        }

        return _sink.Level >= 0;
    }

    private static void EnqueueUnvisitedNeighbors(Queue<Node> queue, Node node)
    {
        foreach (var edge in node.Edges)
        {
            if (edge.Remaining <= 0 || edge.To.Level >= 0)
            {
                continue;
            }

            edge.To.Level = node.Level + 1;
            queue.Enqueue(edge.To);
        }
    }

    private static void Connect(Node from, Node to, long capacity)
    {
        var forward = new Edge(to, capacity);
        var reverse = new Edge(from, 0);
        forward.Reverse = reverse;
        reverse.Reverse = forward;
        from.Edges.Add(forward);
        to.Edges.Add(reverse);
    }

    private sealed class Node
    {
        public List<Edge> Edges { get; } = [];

        public int Next { get; set; }

        public int Level { get; set; }

        public void Reset()
        {
            Next = 0;
            Level = -1;
        }
    }

    private sealed class Edge(Node to, long remaining)
    {
        public Node To { get; } = to;

        public long Remaining { get; set; } = remaining;

        public Edge Reverse { get; set; } = null!;
    }
}
