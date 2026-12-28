// =============================================================================
// <copyright file="DispatchBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Supplies typed named projections and disposition reducers for one visit to a dispatch.</summary>
internal sealed class DispatchBuilder<TState, TRequest, TResult>
{
    private readonly Schema<TState> state;
    private readonly JobBuilder<TRequest, TResult> job;
    private readonly List<EdgeDefinition> edges = [];
    private BindingReference? request;
    private BindingReference? operation;
    private BindingReference? deadline;

    internal DispatchBuilder(Schema<TState> state, JobBuilder<TRequest, TResult> job)
    {
        this.state = state;
        this.job = job;
    }

    /// <summary>Selects the immutable request for this visit.</summary>
    public DispatchBuilder<TState, TRequest, TResult> Request(string binding, Func<TState, TRequest> projection)
    {
        this.request = ServiceBuilder.Bind(binding, projection, this.job.Input.Id, this.state.Id);
        return this;
    }

    /// <summary>Selects the operation key retained across admission retries.</summary>
    public DispatchBuilder<TState, TRequest, TResult> Operation(string binding, Func<TState, OperationKey> selector)
    {
        this.operation = ServiceBuilder.Bind(binding, selector, PlatformSchemas.OperationKey, this.state.Id);
        return this;
    }

    /// <summary>Selects the deadline retained across admission retries.</summary>
    public DispatchBuilder<TState, TRequest, TResult> Deadline(string binding, Func<TState, DateTimeOffset> selector)
    {
        this.deadline = ServiceBuilder.Bind(binding, selector, PlatformSchemas.Instant, this.state.Id);
        return this;
    }

    /// <summary>Reduces the committed job result and optionally enters another node.</summary>
    public DispatchBuilder<TState, TRequest, TResult> OnSuccess(string binding, Func<TState, TResult, TState> reducer, string? target = null) =>
        this.Outcome(EdgeKind.Success, "success", binding, reducer, this.job.Result.Id, target);

    /// <summary>Reduces a committed, typed failure and optionally enters another node.</summary>
    public DispatchBuilder<TState, TRequest, TResult> OnFailure(
        string binding, Func<TState, DispatchFailure, TState> reducer, string? target = null) =>
        this.Outcome(EdgeKind.Failure, "failure", binding, reducer, PlatformSchemas.Failure, target);

    /// <summary>Reduces a committed cancellation and optionally enters another node.</summary>
    public DispatchBuilder<TState, TRequest, TResult> OnCancelled(
        string binding, Func<TState, DispatchCancellation, TState> reducer, string? target = null) =>
        this.Outcome(EdgeKind.Cancelled, "cancelled", binding, reducer, PlatformSchemas.Cancellation, target);

    /// <summary>Reduces a committed supersession and optionally enters another node.</summary>
    public DispatchBuilder<TState, TRequest, TResult> OnSuperseded(
        string binding, Func<TState, DispatchSupersession, TState> reducer, string? target = null) =>
        this.Outcome(EdgeKind.Superseded, "superseded", binding, reducer, PlatformSchemas.Supersession, target);

    /// <summary>Reduces a committed review requirement and optionally enters its review node.</summary>
    public DispatchBuilder<TState, TRequest, TResult> OnReviewRequired(
        string binding, Func<TState, DispatchReviewRequired, TState> reducer, string? target = null) =>
        this.Outcome(EdgeKind.ReviewRequired, "review-required", binding, reducer, PlatformSchemas.ReviewRequired, target);

    internal NodeDefinition Build(string key)
    {
        ImmutableArray<EdgeDefinition> allEdges = [
            .. DispatchOutcomeDefaults.Fill(this.edges).OrderBy(edge => edge.Kind),
        ];
        return new(key, NodeKind.Dispatch, allEdges, Dispatch: new(this.job.Key, this.request, this.operation, this.deadline));
    }

    /// <summary>Routes a non-success outcome without changing workflow state.</summary>
    public DispatchBuilder<TState, TRequest, TResult> RouteOutcome(EdgeKind disposition, string? target)
    {
        var edge = DispatchOutcomeDefaults.For(disposition);
        this.edges.Add(WorkflowBuilder<TState>.Edge(disposition, edge.Label, target));
        return this;
    }

    private DispatchBuilder<TState, TRequest, TResult> Outcome(
        EdgeKind kind, string label, string binding, Delegate reducer, string inputSchema, string? target)
    {
        var function = ServiceBuilder.Bind(binding, reducer, this.state.Id, this.state.Id, inputSchema);
        this.edges.Add(WorkflowBuilder<TState>.Edge(kind, label, target, function));
        return this;
    }
}

internal static class DispatchOutcomeDefaults
{
    private static readonly EdgeDefinition[] Defaults = [
        new(EdgeKind.Failure, "failure"),
        new(EdgeKind.Cancelled, "cancelled"),
        new(EdgeKind.Superseded, "superseded"),
        new(EdgeKind.ReviewRequired, "review-required"),
    ];

    internal static EdgeDefinition For(EdgeKind disposition)
    {
        foreach (var edge in Defaults)
        {
            if (edge.Kind == disposition)
            {
                return edge;
            }
        }

        throw new ArgumentOutOfRangeException(nameof(disposition), "Select a non-success dispatch outcome.");
    }

    internal static IEnumerable<EdgeDefinition> Fill(IReadOnlyCollection<EdgeDefinition> edges)
    {
        foreach (var edge in edges)
        {
            yield return edge;
        }

        foreach (var fallback in Defaults)
        {
            if (!HasOutcome(edges, fallback.Kind))
            {
                yield return fallback;
            }
        }
    }

    private static bool HasOutcome(IReadOnlyCollection<EdgeDefinition> edges, EdgeKind disposition)
    {
        foreach (var edge in edges)
        {
            if (edge?.Kind == disposition)
            {
                return true;
            }
        }

        return false;
    }
}
