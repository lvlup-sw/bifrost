// =============================================================================
// <copyright file="NodePolicyBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if !BIFROST_ANALYZER
using Bifrost.Definitions;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Configures visit-scoped policies for a workflow transition.</summary>
internal sealed class NodePolicyBuilder<TState>
{
    private readonly Schema<TState> state;
    private RetryPolicy? retry;
    private TimeSpan? timeout;
    private CompensationDefinition? compensation;
    private WorkflowActionReference? action;
    private string? context;
    private string? diagnostic;

    internal NodePolicyBuilder(Schema<TState> state) => this.state = state;

    /// <summary>Binds an ontology action reference to this node occurrence.</summary>
    public NodePolicyBuilder<TState> Action(WorkflowActionReference reference)
    {
        PortablePlatform.ThrowIfNull(reference, nameof(reference));
        this.action = reference;
        return this;
    }

    /// <summary>Sets the number of attempts, including the first attempt, and the retry delay.</summary>
    public NodePolicyBuilder<TState> Retry(int maxAttempts, TimeSpan delay)
    {
        PortablePlatform.ThrowIfNegativeOrZero(maxAttempts, nameof(maxAttempts));
        PortablePlatform.ThrowIfLessThan(delay, TimeSpan.Zero, nameof(delay));
        this.retry = new(maxAttempts, delay);
        return this;
    }

    /// <summary>Sets a deadline duration for the node's execution.</summary>
    public NodePolicyBuilder<TState> Timeout(TimeSpan duration)
    {
        PortablePlatform.ThrowIfLessThanOrEqual(duration, TimeSpan.Zero, nameof(duration));
        this.timeout = duration;
        return this;
    }

    /// <summary>Names compensation for one completed visit and binds its static reducer.</summary>
    public NodePolicyBuilder<TState> Compensate(
        string key,
        string binding,
        Func<TState, CompensationContext, TState> reducer,
        WorkflowActionReference? inverseAction = null)
    {
        var function = ServiceBuilder.Bind(binding, reducer, this.state.Id, this.state.Id, PlatformSchemas.Compensation);
        this.compensation = new(PortableIdentity.RequireIdentifier(key), function) { InverseAction = inverseAction };
        return this;
    }

    /// <summary>Names asynchronous job-backed compensation for one completed visit.</summary>
    public NodePolicyBuilder<TState> CompensateJob<TRequest, TResult>(
        string key,
        JobBuilder<TRequest, TResult> job,
        string requestBinding,
        Func<TState, CompensationContext, TRequest> request,
        string? onSuccessBinding = null,
        Func<TState, TResult, TState>? onSuccess = null,
        string? operationBinding = null,
        Func<TState, CompensationContext, OperationKey>? operation = null,
        string? deadlineBinding = null,
        Func<TState, CompensationContext, DateTimeOffset>? deadline = null,
        RetryPolicy? retry = null,
        WorkflowActionReference? inverseAction = null)
    {
        PortablePlatform.ThrowIfNull(job, nameof(job));
        var reqRef = ServiceBuilder.Bind(requestBinding, request, job.Input.Id, this.state.Id, PlatformSchemas.Compensation);
        var applyRef = onSuccessBinding is not null && onSuccess is not null
            ? ServiceBuilder.Bind(onSuccessBinding, onSuccess, this.state.Id, this.state.Id, job.Result.Id)
            : null;
        var opRef = operationBinding is not null && operation is not null
            ? ServiceBuilder.Bind(operationBinding, operation, PlatformSchemas.OperationKey, this.state.Id, PlatformSchemas.Compensation)
            : null;
        var dlRef = deadlineBinding is not null && deadline is not null
            ? ServiceBuilder.Bind(deadlineBinding, deadline, PlatformSchemas.Instant, this.state.Id, PlatformSchemas.Compensation)
            : null;
        var dispatch = new CompensationDispatchDefinition(job.Key, reqRef, opRef, dlRef, applyRef, retry);
        this.compensation = new(PortableIdentity.RequireIdentifier(key))
        {
            Dispatch = dispatch,
            InverseAction = inverseAction,
        };
        return this;
    }

    /// <summary>Names a bounded context policy supplied by the coordinator.</summary>
    public NodePolicyBuilder<TState> Context(string policy)
    {
        this.context = PortableIdentity.RequireIdentifier(policy);
        return this;
    }

    /// <summary>Names a diagnostic policy supplied by the coordinator.</summary>
    public NodePolicyBuilder<TState> Diagnostic(string policy)
    {
        this.diagnostic = PortableIdentity.RequireIdentifier(policy);
        return this;
    }

    internal NodeDefinition Apply(NodeDefinition node) => node with
    {
        Retry = this.retry ?? node.Retry,
        Timeout = this.timeout ?? node.Timeout,
        Compensation = this.compensation ?? node.Compensation,
        Action = this.action ?? node.Action,
        Context = this.context ?? node.Context,
        Diagnostic = this.diagnostic ?? node.Diagnostic,
    };
}
