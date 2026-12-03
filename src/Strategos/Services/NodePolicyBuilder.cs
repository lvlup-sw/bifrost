// =============================================================================
// <copyright file="NodePolicyBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Services;

/// <summary>Configures visit-scoped policies for a workflow transition.</summary>
public sealed class NodePolicyBuilder<TState>
{
    private readonly Schema<TState> state;
    private RetryPolicy? retry;
    private TimeSpan? timeout;
    private CompensationDefinition? compensation;
    private string? context;
    private string? diagnostic;

    internal NodePolicyBuilder(Schema<TState> state) => this.state = state;

    /// <summary>Sets the number of attempts, including the first attempt, and the retry delay.</summary>
    public NodePolicyBuilder<TState> Retry(int maxAttempts, TimeSpan delay)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxAttempts);
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);
        this.retry = new(maxAttempts, delay);
        return this;
    }

    /// <summary>Sets a deadline duration for the node's execution.</summary>
    public NodePolicyBuilder<TState> Timeout(TimeSpan duration)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(duration, TimeSpan.Zero);
        this.timeout = duration;
        return this;
    }

    /// <summary>Names compensation for one completed visit and binds its static reducer.</summary>
    public NodePolicyBuilder<TState> Compensate(string key, string binding, Func<TState, CompensationContext, TState> reducer)
    {
        var function = ServiceBuilder.Bind(binding, reducer, this.state.Id, this.state.Id, PlatformSchemas.Compensation);
        this.compensation = new(PortableIdentity.RequireIdentifier(key), function);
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
        Retry = this.retry,
        Timeout = this.timeout,
        Compensation = this.compensation,
        Context = this.context,
        Diagnostic = this.diagnostic,
    };
}
