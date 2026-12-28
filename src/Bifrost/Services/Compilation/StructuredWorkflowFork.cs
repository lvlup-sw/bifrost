// =============================================================================
// <copyright file="StructuredWorkflowFork.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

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

        var reached = new HashSet<(string Join, string Source)>();
        var visited = new HashSet<string>(StringComparer.Ordinal);
        var paths = new Stack<(string Node, string Source)>();
        paths.Push((entry, forkKey));
        while (paths.Count > 0)
        {
            var path = paths.Pop();
            if (!nodes.TryGetValue(path.Node, out var node))
            {
                return null;
            }

            if (node.Kind == NodeKind.Join)
            {
                reached.Add((node.Key, path.Source));
                continue;
            }

            if (node.Kind == NodeKind.End || !visited.Add(path.Node))
            {
                continue;
            }

            if (node.Kind is NodeKind.Fork or NodeKind.Subworkflow or NodeKind.Approval or NodeKind.Sleep or NodeKind.Signal
                || !occupied.Add(path.Node))
            {
                return null;
            }

            PushOutgoingTargets(node, paths);
        }

        if (reached.Count != 1)
        {
            return null;
        }

        var terminal = reached.Single();
        join ??= terminal.Join;
        if (join != terminal.Join)
        {
            return null;
        }

        return new(edge.Label, entry, terminal.Source);
    }

    private static void PushOutgoingTargets(NodeDefinition node, Stack<(string Node, string Source)> paths)
    {
        foreach (var outgoing in node.Edges)
        {
            if (outgoing?.Target is { } target)
            {
                paths.Push((target, node.Key));
            }
        }
    }
}
