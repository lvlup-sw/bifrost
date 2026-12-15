// =============================================================================
// <copyright file="JobBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>A typed handle to a versioned job declaration.</summary>
internal sealed class JobBuilder<TRequest, TResult>
{
    private string? pool;
    private JobRecovery recovery;
    private string? dependency;
    private System.Collections.Immutable.ImmutableArray<string> operations;
    internal BatchPolicy? Batch { get; set; }
    private TimeSpan? retention;
    private RetryPolicy? standaloneRetry;
    private BindingReference? handler;

    internal JobBuilder(ServiceBuilder service, VersionedKey key, Schema<TRequest> input, Schema<TResult> result)
    {
        this.Service = service;
        this.Key = key;
        this.Input = input;
        this.Result = result;
    }

    internal ServiceBuilder Service { get; }

    /// <summary>The portable job key.</summary>
    public VersionedKey Key { get; }

    /// <summary>The typed request schema.</summary>
    public Schema<TRequest> Input { get; }

    /// <summary>The typed result schema.</summary>
    public Schema<TResult> Result { get; }

    /// <summary>Assigns the job's pool.</summary>
    public JobBuilder<TRequest, TResult> In(PoolBuilder pool)
    {
        PortablePlatform.ThrowIfNull(pool, nameof(pool));
        this.Service.RequireOwn(pool.Service);
        this.pool = pool.Key;
        return this;
    }

    /// <summary>Declares the job's ambiguous-attempt policy.</summary>
    public JobBuilder<TRequest, TResult> Recovery(JobRecovery recovery)
    {
        this.recovery = recovery;
        return this;
    }

    /// <summary>Sets the attempt limit and delay for a durable standalone invocation of this job.</summary>
    /// <remarks>The supervisor must confirm termination and safe effect replay before another attempt.
    /// Workflow nodes retain their own retry policy. The default is one attempt.</remarks>
    public JobBuilder<TRequest, TResult> RetryDurableStandaloneAttempts(int maxAttempts, TimeSpan delay)
    {
        PortablePlatform.ThrowIfNegativeOrZero(maxAttempts, nameof(maxAttempts));
        PortablePlatform.ThrowIfLessThan(delay, TimeSpan.Zero, nameof(delay));
        this.standaloneRetry = new(maxAttempts, delay);
        return this;
    }

    /// <summary>Declares a dependency whose limits are supplied by deployment.</summary>
    public JobBuilder<TRequest, TResult> RequiresDependency(string dependency)
    {
        this.dependency = PortableIdentity.RequireIdentifier(dependency);
        return this;
    }

    internal JobBuilder<TRequest, TResult> MeterOperations(params string[] names)
    {
        operations = [.. names];
        return this;
    }

    /// <summary>Declares the job's minimum receipt retention.</summary>
    public JobBuilder<TRequest, TResult> KeepReceiptsFor(TimeSpan duration)
    {
        PortablePlatform.ThrowIfLessThanOrEqual(duration, TimeSpan.Zero, nameof(duration));
        this.retention = duration;
        return this;
    }

    /// <summary>Names the handler contract that a worker supplies when it starts.</summary>
    public JobBuilder<TRequest, TResult> Handler(string binding)
    {
        this.handler = ServiceBuilder.DeclareBinding(binding, this.Result.Id, this.Input.Id);
        return this;
    }

    internal JobDefinition Build() => new(
        this.Key,
        this.pool ?? string.Empty,
        this.Input.Id,
        this.Result.Id,
        this.recovery,
        this.dependency,
        this.retention,
        this.handler ?? ServiceBuilder.DeclareBinding(this.Key.Name, this.Result.Id, this.Input.Id))
    {
        Batch = this.Batch,
        OperationDependencies = operations,
        StandaloneRetry = this.standaloneRetry,
    };
}
