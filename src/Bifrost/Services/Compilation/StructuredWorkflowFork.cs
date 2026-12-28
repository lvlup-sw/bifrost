// =============================================================================
// <copyright file="StructuredWorkflowFork.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Collections;

#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>One statically resolved arm in a structured fork.</summary>
public sealed record WorkflowForkArm(string Label, string Entry, string JoinSource);

/// <summary>A fixed fork and all-terminal join in the original declared-arm order.</summary>
public sealed record WorkflowForkPlan(string Fork, string Join, ImmutableArray<WorkflowForkArm> Arms);

internal static class StructuredWorkflowFork
{
    internal static WorkflowForkPlan? Resolve(IReadOnlyDictionary<string, NodeDefinition> nodes, NodeDefinition fork)
    {
        var arms = ImmutableArray.CreateBuilder<WorkflowForkArm>();
        var occupied = new HashSet<string>(StringComparer.Ordinal);
        string? join = null;
        foreach (var edge in fork.Edges)
        {
            if (ResolveArm(nodes, fork.Key, edge, occupied, ref join) is not { } arm)
            {
                return null;
            }

            arms.Add(arm);
        }

        if (join is null || arms.Count < 2 || nodes[join].Function is null ||
            !arms.Select(arm => arm.JoinSource).OrderBy(static item => item, StringComparer.Ordinal)
                .SequenceEqual(nodes[join].JoinSources.OrderBy(static item => item, StringComparer.Ordinal), StringComparer.Ordinal))
        {
            return null;
        }

        return new(fork.Key, join, arms.ToImmutable());
    }

    private static WorkflowForkArm? ResolveArm(
        IReadOnlyDictionary<string, NodeDefinition> nodes,
        string forkKey,
        EdgeDefinition? edge,
        HashSet<string> occupied,
        ref string? join)
    {
        if (edge is not { Target: { } entry })
        {
            return null;
        }

        using var paths = BoundedGraphWalk<string>.Create(StringComparer.Ordinal);
        (string Join, string Source)? terminal = null;
        if (!TryQueue(nodes, entry, forkKey, paths, ref terminal))
        {
            return null;
        }

        while (paths.TryPopDfs(out var current))
        {
            var node = nodes[current];
            if (node.Kind == NodeKind.End)
            {
                continue;
            }

            if (node.Kind is NodeKind.Fork or NodeKind.Subworkflow or NodeKind.Approval or NodeKind.Sleep or NodeKind.Signal
                || !occupied.Add(current))
            {
                return null;
            }

            foreach (var outgoing in node.Edges)
            {
                if (outgoing?.Target is { } target && !TryQueue(nodes, target, node.Key, paths, ref terminal))
                {
                    return null;
                }
            }
        }

        if (terminal is not { } reached)
        {
            return null;
        }

        join ??= reached.Join;
        if (join != reached.Join)
        {
            return null;
        }

        return new(edge.Label, entry, reached.Source);
    }

    // A join reached from two different sources is ambiguous. Check each incoming edge
    // before deduplicating ordinary nodes in the arm traversal.
    private static bool TryQueue(
        IReadOnlyDictionary<string, NodeDefinition> nodes,
        string key,
        string source,
        BoundedGraphWalk<string> paths,
        ref (string Join, string Source)? terminal)
    {
        if (!nodes.TryGetValue(key, out var node))
        {
            return false;
        }

        if (node.Kind == NodeKind.Join)
        {
            terminal ??= (node.Key, source);
            return terminal.Value == (node.Key, source);
        }

        paths.TryEnqueue(key);
        return true;
    }
}
