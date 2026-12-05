// =============================================================================
// <copyright file="DependencyDemand.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Durable;

/// <summary>Computes the maximum simultaneous starts allowed by overlapping tenant and dependency capacities.</summary>
internal sealed class DependencyDemand
{
    // Each unit of flow represents one start: source -> tenant -> dependency -> sink.
    // Residual edges can move a flexible tenant to another key so a constrained tenant can start.
    private readonly Node _source = new();
    private readonly Node _sink = new();
    private readonly Dictionary<string, Node> _tenants = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Node> _keys = new(StringComparer.Ordinal);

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
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (node == _sink)
                {
                    var starts = path.Min(edge => edge.Remaining);
                    foreach (var edge in path)
                    {
                        edge.Remaining -= starts;
                        edge.Reverse.Remaining += starts;
                    }

                    total += starts;
                    path.Clear();
                    node = _source;
                }
                else if (node.Next < node.Edges.Count)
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
                }
                else if (path.TryPop(out var used))
                {
                    node = used.Reverse.To;
                    node.Next++;
                }
                else
                {
                    break;
                }
            }
        }

        return total;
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

        _sink.Reset();
        _source.Reset();
        _source.Level = 0;
        queue.Enqueue(_source);
        while (queue.TryDequeue(out var node))
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach (var edge in node.Edges)
            {
                if (edge.Remaining > 0 && edge.To.Level < 0)
                {
                    edge.To.Level = node.Level + 1;
                    queue.Enqueue(edge.To);
                }
            }
        }

        return _sink.Level >= 0;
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
