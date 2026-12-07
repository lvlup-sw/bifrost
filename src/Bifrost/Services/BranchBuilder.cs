// =============================================================================
// <copyright file="BranchBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel;
#else
namespace Strategos.Services;
#endif

/// <summary>Orders named guards and the fallback for a conditional branch.</summary>
internal sealed class BranchBuilder<TState>
{
    private readonly List<EdgeDefinition> edges = [];
    private readonly Schema<TState> state;

    internal BranchBuilder(Schema<TState> state) => this.state = state;

    /// <summary>Adds a named guard in evaluation order.</summary>
    public BranchBuilder<TState> When(string label, string binding, Func<TState, bool> guard, string target)
    {
        var function = ServiceBuilder.Bind(binding, guard, PlatformSchemas.Boolean, this.state.Id);
        this.edges.Add(WorkflowBuilder<TState>.Edge(EdgeKind.Case, label, target, function));
        return this;
    }

    /// <summary>Sets the edge followed when no guard succeeds.</summary>
    public BranchBuilder<TState> Otherwise(string target)
    {
        this.edges.Add(WorkflowBuilder<TState>.Edge(EdgeKind.Otherwise, "otherwise", target));
        return this;
    }

    internal ImmutableArray<EdgeDefinition> Build() => [.. this.edges];
}
