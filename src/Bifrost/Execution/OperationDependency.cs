using System.Collections.Frozen;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Services;

namespace Bifrost.Execution;

/// <summary>Identifies a logical supplier declared by a job. Only the host can bind it to capacity.</summary>
public sealed record OperationDependency
{
    /// <summary>The capability required by workers and dispatchers for metered operations.</summary>
    public const string Capability = JobDefinition.OperationCapability;

    /// <summary>Creates a reference to a portable operation dependency.</summary>
    public OperationDependency(string name) => this.Name = PortableIdentity.RequireIdentifier(name);

    /// <summary>Gets the exact declared identifier.</summary>
    public string Name { get; }
}

/// <summary>Local token bucket and in-flight limit for one supplier in a dispatcher.</summary>
public sealed record LocalOperationQuota
{
    /// <summary>Gets the maximum number of callbacks in progress.</summary>
    public required int MaximumConcurrent { get; init; }

    /// <summary>Gets the initial and maximum start credit.</summary>
    public required int Burst { get; init; }

    /// <summary>Gets the sustained starts per second, between 0.0000001 and 10000000.</summary>
    public required decimal StartsPerSecond { get; init; }

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(this.MaximumConcurrent);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(this.Burst);
        ArgumentOutOfRangeException.ThrowIfLessThan(this.StartsPerSecond, 0.0000001m);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(this.StartsPerSecond, 10000000m);
    }
}

internal interface IAttemptOperations
{
    IAttemptStepMemoizer? Memoizer { get; }

    ValueTask<T> RunAsync<T>(JobAttemptContext context, string stepKey, OperationDependency dependency, JsonTypeInfo<T> typeInfo,
        Func<CancellationToken, ValueTask<T>> action, string schemaId, CancellationToken token);
}

/// <summary>Coalesces concurrent sends for one logical step without serializing unrelated work.</summary>
internal sealed class LocalOperations(InMemoryAttemptStepMemoizer memoizer)
{
    private InMemoryAttemptStepMemoizer Memoizer => memoizer;

    internal Func<JobAttemptContext, TInput, CancellationToken, ValueTask<TResult>> Bind<TInput, TResult>(
        FrozenDictionary<string, LocalDependency> resources, Func<JobAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler,
        LocalPool? pool = null, string fairnessKey = "")
    {
        return new BoundOperation<TInput, TResult>(this, resources, handler, pool, fairnessKey).InvokeAsync;
    }

    private sealed class BoundOperation<TInput, TResult>(
        LocalOperations owner,
        FrozenDictionary<string, LocalDependency> resources,
        Func<JobAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler,
        LocalPool? pool,
        string fairnessKey)
    {
        internal ValueTask<TResult> InvokeAsync(JobAttemptContext context, TInput input, CancellationToken token) =>
            owner.RunBoundAsync(resources, handler, pool, fairnessKey, context, input, token);
    }

    private async ValueTask<TResult> RunBoundAsync<TInput, TResult>(
        FrozenDictionary<string, LocalDependency> resources,
        Func<JobAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler,
        LocalPool? pool,
        string fairnessKey,
        JobAttemptContext context,
        TInput input,
        CancellationToken token)
    {
        var key = (context.Tenant, context.EffectId.ToString("N"));
        using var pin = new MemoPinScope(this.Memoizer, key);
        QuotaWait? reserved = null;
        while (true)
        {
            var (result, pending) = await this.RunAttemptOnceAsync(resources, handler, context, input, token, reserved);
            if (pending is not { } wait)
            {
                return result;
            }

            if (pool is null)
            {
                throw new InvalidOperationException("A quota wait requires local dispatch.");
            }

            using var linked = Bifrost.Concurrency.DeadlineScope.Link(token, wait.Signal, reuseSource: true);
            await pool.ParkOperationAsync(context.Tenant, fairnessKey, wait.Resource, linked.Token);
            reserved = wait;
            context = context with { AttemptId = Guid.NewGuid() };
        }
    }

    // A sibling waiting for the same memo can encounter a quota wait as the attempt drains.
    // Only the closed scope contains the final disposition of every operation.
    private async ValueTask<(TResult Result, QuotaWait? Pending)> RunAttemptOnceAsync<TInput, TResult>(
        FrozenDictionary<string, LocalDependency> resources,
        Func<JobAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler,
        JobAttemptContext context,
        TInput input,
        CancellationToken token,
        QuotaWait? reserved)
    {
        Scope completed;
        TResult result;
        await using (var scope = new Scope(this, resources, context, token, reserved))
        {
            try
            {
                token.ThrowIfCancellationRequested();
                result = await handler(context with { Operations = scope }, input, token);
            }
            catch (QuotaWait) when (scope.Pending is not null)
            {
                result = default!;
            }

            completed = scope;
        }

        return (result, completed.Pending);
    }

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct MemoPinScope : IDisposable
    {
        private readonly InMemoryAttemptStepMemoizer memoizer;
        private readonly (string Tenant, string EffectScope) key;

        public MemoPinScope(InMemoryAttemptStepMemoizer memoizer, (string Tenant, string EffectScope) key)
        {
            this.memoizer = memoizer;
            this.key = key;
            memoizer.Pin(key);
        }

        public void Dispose() => this.memoizer.Unpin(this.key);
    }

    private sealed class QuotaWait(LocalDependency resource, string step, CancellationToken signal) : Exception("Waiting for a supplier quota.")
    {
        internal LocalDependency Resource => resource;
        internal string Step => step;
        internal CancellationToken Signal => signal;
    }

    private sealed class Scope(LocalOperations owner, FrozenDictionary<string, LocalDependency> resources,
        JobAttemptContext issued, CancellationToken attemptToken, QuotaWait? reservation) : IAttemptOperations, IAsyncDisposable
    {
        private static readonly AsyncLocal<bool> InsideCallback = new();
        private readonly Lock gate = new();
        private bool closed;
        private int active;
        private TaskCompletionSource? drained;

        public IAttemptStepMemoizer? Memoizer => issued.StepMemoizer;

        internal QuotaWait? Pending { get; private set; }

        public async ValueTask DisposeAsync()
        {
            TaskCompletionSource? draining = null;
            lock (this.gate)
            {
                this.closed = true;
                if (this.active != 0) this.drained = draining = new(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            if (draining is not null) await draining.Task;
            reservation?.Resource.ReturnReservation();
        }

        public async ValueTask<T> RunAsync<T>(JobAttemptContext context, string stepKey, OperationDependency dependency,
            JsonTypeInfo<T> typeInfo, Func<CancellationToken, ValueTask<T>> action, string schemaId, CancellationToken token)
        {
            if (InsideCallback.Value || issued.Tenant != context.Tenant || issued.AttemptId != context.AttemptId
                || issued.InvocationId != context.InvocationId || issued.WorkId != context.WorkId
                || issued.EffectId != context.EffectId || issued.ActivationId != context.ActivationId
                || !ReferenceEquals(context.StepMemoizer, owner.Memoizer) || !resources.TryGetValue(dependency.Name, out var resource))
            {
                throw new InvalidOperationException("A metered operation requires its live attempt, declared supplier and original memoizer. Nested acquisition is unsupported.");
            }

            using var activeScope = new ActiveCallScope(this);
            return await this.ExecuteAsync(resource, dependency.Name, stepKey, schemaId, typeInfo, action, token);
        }

        private async ValueTask<T> ExecuteAsync<T>(LocalDependency resource, string dependency, string stepKey, string schemaId,
            JsonTypeInfo<T> typeInfo, Func<CancellationToken, ValueTask<T>> action, CancellationToken token)
        {
            using var linked = Bifrost.Concurrency.DeadlineScope.Link(token, attemptToken);
            var signal = linked.Token;
            var key = new AttemptStepKey(issued.Tenant, issued.EffectId.ToString("N"), stepKey);
            signal.ThrowIfCancellationRequested();
            using var gate = await owner.Memoizer.AcquireOperationAsync(key, dependency, schemaId, signal, out var memo);
            if (memo.Result is { } cached) return AttemptStepMemoizerRunner.DeserializeStepValue(cached, typeInfo);

            signal.ThrowIfCancellationRequested();
            this.AcquireOperationQuota(resource, stepKey, token);

            using var callbackScope = new CallbackReleaseScope(resource);
            var result = await action(signal);
            var serialized = JsonSerializer.SerializeToElement(result, typeInfo);
            memo.Result = serialized;
            return AttemptStepMemoizerRunner.DeserializeStepValue(serialized, typeInfo);
        }

        private void AcquireOperationQuota(LocalDependency resource, string stepKey, CancellationToken token)
        {
            lock (this.gate)
            {
                bool reserved = reservation?.Step == stepKey && reservation.Resource == resource;
                if (!resource.TryStartOperation(reserved))
                {
                    throw this.Pending ??= new QuotaWait(resource, stepKey, token);
                }

                if (reserved)
                {
                    reservation = null;
                }
            }
        }

        [Bifrost.Conventions.MustScopeResource]
        [Bifrost.Conventions.ResourcePrimitive]
        private readonly struct ActiveCallScope : IDisposable
        {
            private readonly Scope owner;

            public ActiveCallScope(Scope owner)
            {
                this.owner = owner;
                lock (owner.gate)
                {
                    ObjectDisposedException.ThrowIf(owner.closed, owner);
                    ++owner.active;
                }
            }

            public void Dispose()
            {
                lock (this.owner.gate)
                {
                    if (--this.owner.active == 0)
                    {
                        this.owner.drained?.TrySetResult();
                    }
                }
            }
        }

        [Bifrost.Conventions.MustScopeResource]
        [Bifrost.Conventions.ResourcePrimitive]
        private readonly struct CallbackReleaseScope : IDisposable
        {
            private readonly LocalDependency resource;

            public CallbackReleaseScope(LocalDependency resource)
            {
                this.resource = resource;
                InsideCallback.Value = true;
            }

            public void Dispose()
            {
                InsideCallback.Value = false;
                this.resource.ReleaseOperation();
            }
        }
    }
}
