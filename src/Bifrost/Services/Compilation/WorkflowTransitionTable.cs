// =============================================================================
// <copyright file="WorkflowTransitionTable.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using System.Threading;
#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Compilation;
#else
namespace Strategos.Services.Compilation;
#endif

/// <summary>The normalized transitions used by coordinator and local runtimes.</summary>
public sealed class WorkflowTransitionTable
{
    private readonly Dictionary<string, NodeDefinition> _nodeMap;
    private ImmutableDictionary<string, NodeDefinition>? _lazyNodes;

    internal WorkflowTransitionTable(WorkflowDefinition workflow)
    {
        this.Key = workflow.Key;
        this.StateSchema = workflow.StateSchema;
        this.Entry = workflow.Entry!;
        var map = new Dictionary<string, NodeDefinition>(workflow.Nodes.Length, StringComparer.Ordinal);
        foreach (var node in workflow.Nodes)
        {
            map.Add(node.Key, node);
        }

        this._nodeMap = map;
    }

    /// <summary>The versioned workflow key.</summary>
    public VersionedKey Key { get; }

    /// <summary>The state schema shared across the workflow's named bindings.</summary>
    public string StateSchema { get; }

    /// <summary>The first node visited by new workflow instances.</summary>
    public string Entry { get; }

    /// <summary>All validated nodes, addressed by their stable key.</summary>
    public ImmutableDictionary<string, NodeDefinition> Nodes =>
        LazyInitializer.EnsureInitialized(
            ref this._lazyNodes,
            () => this._nodeMap.ToImmutableDictionary(StringComparer.Ordinal))!;

    // Independently deserialized immutable arrays have different backing storage.
    // The role artifact includes ordered edges, named bindings, and every node policy.
    internal bool Matches(WorkflowDefinition workflow)
    {
        if (workflow.Key != this.Key || workflow.StateSchema != this.StateSchema || workflow.Entry != this.Entry
            || workflow.Nodes.Length != this._nodeMap.Count)
        {
            return false;
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var node in workflow.Nodes)
        {
            if (!seen.Add(node.Key) || !this._nodeMap.TryGetValue(node.Key, out var compiled))
            {
                return false;
            }

            if (compiled != node && JsonSerializer.Serialize(compiled, CompilerJsonContext.Default.NodeDefinition)
                != JsonSerializer.Serialize(node, CompilerJsonContext.Default.NodeDefinition))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Selects the edge for a committed dispatch disposition or approval decision.</summary>
    public EdgeDefinition? FindEdge(string node, EdgeKind disposition)
    {
        if (!this._nodeMap.TryGetValue(node, out var definition))
        {
            return null;
        }

        foreach (var edge in definition.Edges)
        {
            if (edge.Kind == disposition)
            {
                return edge;
            }
        }

        return null;
    }

    /// <summary>Selects the first matching branch guard, or the declared fallback.</summary>
    public EdgeDefinition SelectBranch(string node, Func<BindingReference, bool> evaluate)
    {
        PortablePlatform.ThrowIfNull(evaluate, nameof(evaluate));
        var branch = this.RequireKind(node, NodeKind.Branch);
        foreach (var edge in branch.Edges)
        {
            if (edge.Kind == EdgeKind.Otherwise || evaluate(edge.Function!))
            {
                return edge;
            }
        }

        throw new InvalidOperationException("Branch node is missing a fallback edge.");
    }

    /// <summary>Selects a bounded iteration or exits without evaluating the guard when the budget is exhausted.</summary>
    public EdgeDefinition SelectLoop(string node, int completedIterations, Func<BindingReference, bool> evaluate)
    {
        PortablePlatform.ThrowIfNegative(completedIterations, nameof(completedIterations));
        PortablePlatform.ThrowIfNull(evaluate, nameof(evaluate));
        var loop = this.RequireKind(node, NodeKind.Loop);
        var iterate = SingleEdge(loop.Edges, EdgeKind.Iterate);
        return completedIterations < loop.MaxIterations!.Value && evaluate(iterate.Function!)
            ? iterate
            : SingleEdge(loop.Edges, EdgeKind.Exit);
    }

    private static EdgeDefinition SingleEdge(ImmutableArray<EdgeDefinition> edges, EdgeKind kind)
    {
        EdgeDefinition? matched = null;
        foreach (var edge in edges)
        {
            if (edge.Kind == kind)
            {
                if (matched is not null)
                {
                    throw new InvalidOperationException("Sequence contains more than one matching element");
                }

                matched = edge;
            }
        }

        return matched ?? throw new InvalidOperationException("Sequence contains no matching element");
    }

    /// <summary>Gets the all-terminal join for this structured fork in declared arm order.</summary>
    public WorkflowForkPlan? FindFork(string node) => StructuredWorkflowFork.Resolve(this._nodeMap, this.RequireKind(node, NodeKind.Fork));

    /// <summary>Checks that every named branch has arrived under the runtime's current fork visit.</summary>
#if STRATEGOS_ANALYZER
    public bool IsJoinReady(string node, ISet<string> arrivedFrom)
#else
    public bool IsJoinReady(string node, IReadOnlySet<string> arrivedFrom)
#endif
    {
        PortablePlatform.ThrowIfNull(arrivedFrom, nameof(arrivedFrom));
        foreach (var source in this.RequireKind(node, NodeKind.Join).JoinSources)
        {
            if (!arrivedFrom.Contains(source))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Identifies the compiled compensation for a specific completed visit.</summary>
    public CompensationTransition? FindCompensation(string node, CompensationContext visit)
    {
        PortablePlatform.ThrowIfNull(visit, nameof(visit));
        return this._nodeMap.TryGetValue(node, out var definition) && definition.Compensation is { } compensation
            ? new(this.Key, node, compensation.Key, visit.InvocationId, visit.EffectId, compensation.Function)
            : null;
    }

    private NodeDefinition RequireKind(string node, NodeKind kind) =>
        this._nodeMap.TryGetValue(node, out var definition) && definition.Kind == kind
            ? definition
            : throw new ArgumentException($"Node '{node}' is not a {kind} in this transition table.", nameof(node));
}

/// <summary>Portable compensation binding and the stable identity of the completed visit and effect.</summary>
public sealed record CompensationTransition(
    VersionedKey Workflow,
    string Node,
    string Compensation,
    string Invocation,
    string Effect,
    BindingReference Function);
