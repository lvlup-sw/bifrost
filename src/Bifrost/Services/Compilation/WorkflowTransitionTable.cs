// =============================================================================
// <copyright file="WorkflowTransitionTable.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using System.Threading;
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

/// <summary>The normalized transitions used by coordinator and local runtimes.</summary>
public sealed class WorkflowTransitionTable
{
    private readonly Dictionary<string, NodeDefinition> _nodeMap;
    private ImmutableDictionary<string, NodeDefinition>? _lazyNodes;

    internal WorkflowTransitionTable(WorkflowDefinition workflow)
    {
        if (workflow is null
            || workflow.Key is null
            || workflow.StateSchema is null
            || workflow.Entry is null
            || workflow.Nodes.IsDefault)
        {
            throw new InvalidOperationException("The workflow definition is incomplete.");
        }

        this.Key = workflow.Key;
        this.StateSchema = workflow.StateSchema;
        this.Entry = workflow.Entry;
        var map = new Dictionary<string, NodeDefinition>(workflow.Nodes.Length, StringComparer.Ordinal);
        foreach (var node in workflow.Nodes)
        {
            if (node is null || node.Key is null)
            {
                throw new InvalidOperationException("The workflow contains an incomplete node definition.");
            }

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
        PortablePlatform.ThrowIfNull(node, nameof(node));
        if (!this._nodeMap.TryGetValue(node, out var definition))
        {
            return null;
        }

        if (definition.Edges.IsDefault)
        {
            throw new InvalidOperationException($"Node '{node}' has uninitialized edges.");
        }

        foreach (var edge in definition.Edges)
        {
            if (edge is not null && edge.Kind == disposition)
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
        if (branch.Edges.IsDefault)
        {
            throw new InvalidOperationException($"Branch node '{node}' has uninitialized edges.");
        }

        foreach (var edge in branch.Edges)
        {
            if (edge is null)
            {
                throw new InvalidOperationException($"Branch node '{node}' contains a null edge.");
            }

            if (edge.Kind == EdgeKind.Otherwise)
            {
                return edge;
            }

            if (edge.Kind != EdgeKind.Case)
            {
                throw new InvalidOperationException($"Branch node '{node}' contains unsupported edge kind '{edge.Kind}'.");
            }

            if (edge.Function is null)
            {
                throw new InvalidOperationException($"Branch case edge '{edge.Label}' is missing a guard binding.");
            }

            if (evaluate(edge.Function))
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
        if (loop.MaxIterations is not > 0)
        {
            throw new InvalidOperationException($"Loop node '{node}' requires a positive MaxIterations bound.");
        }

        if (loop.Edges.IsDefault)
        {
            throw new InvalidOperationException($"Loop node '{node}' has uninitialized edges.");
        }

        EdgeDefinition? iterate = null;
        EdgeDefinition? exit = null;
        foreach (var edge in loop.Edges)
        {
            if (edge is null)
            {
                throw new InvalidOperationException($"Loop node '{node}' contains a null edge.");
            }

            if (edge.Kind == EdgeKind.Iterate)
            {
                if (iterate is not null)
                {
                    throw new InvalidOperationException("Sequence contains more than one matching element");
                }

                iterate = edge;
            }
            else if (edge.Kind == EdgeKind.Exit)
            {
                if (exit is not null)
                {
                    throw new InvalidOperationException("Sequence contains more than one matching element");
                }

                exit = edge;
            }
        }

        if (iterate is null || exit is null)
        {
            throw new InvalidOperationException("Sequence contains no matching element");
        }

        if (iterate.Function is null)
        {
            throw new InvalidOperationException($"Loop iterate edge '{iterate.Label}' is missing a guard binding.");
        }

        return completedIterations < loop.MaxIterations.Value && evaluate(iterate.Function)
            ? iterate
            : exit;
    }

    /// <summary>Gets the all-terminal join for this structured fork in declared arm order.</summary>
    public WorkflowForkPlan? FindFork(string node) => StructuredWorkflowFork.Resolve(this._nodeMap, this.RequireKind(node, NodeKind.Fork));

    /// <summary>Checks that every named branch has arrived under the runtime's current fork visit.</summary>
#if BIFROST_ANALYZER
    public bool IsJoinReady(string node, ISet<string> arrivedFrom)
#else
    public bool IsJoinReady(string node, IReadOnlySet<string> arrivedFrom)
#endif
    {
        PortablePlatform.ThrowIfNull(arrivedFrom, nameof(arrivedFrom));
        var join = this.RequireKind(node, NodeKind.Join);
        if (join.JoinSources.IsDefault)
        {
            throw new InvalidOperationException($"Join node '{node}' has uninitialized JoinSources.");
        }

        foreach (var source in join.JoinSources)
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
        PortablePlatform.ThrowIfNull(node, nameof(node));
        PortablePlatform.ThrowIfNull(visit, nameof(visit));
        if (!this._nodeMap.TryGetValue(node, out var definition) || definition.Compensation is not { } compensation)
        {
            return null;
        }

        if (compensation.Key is null || (compensation.Function is null && compensation.Dispatch is null))
        {
            throw new InvalidOperationException($"Node '{node}' contains an incomplete compensation definition.");
        }

        return new(this.Key, node, compensation.Key, visit.InvocationId, visit.EffectId, compensation.Function, compensation.Dispatch);
    }

    private NodeDefinition RequireKind(string node, NodeKind kind)
    {
        PortablePlatform.ThrowIfNull(node, nameof(node));
        return this._nodeMap.TryGetValue(node, out var definition) && definition.Kind == kind
            ? definition
            : throw new ArgumentException($"Node '{node}' is not a {kind} in this transition table.", nameof(node));
    }
}

/// <summary>Portable compensation binding and the stable identity of the completed visit and effect.</summary>
public sealed record CompensationTransition(
    VersionedKey Workflow,
    string Node,
    string Compensation,
    string Invocation,
    string Effect,
    BindingReference? Function = null,
    CompensationDispatchDefinition? Dispatch = null);
