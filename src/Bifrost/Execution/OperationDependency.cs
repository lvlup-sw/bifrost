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
    internal Func<JobAttemptContext, TInput, CancellationToken, ValueTask<TResult>> Bind<TInput, TResult>(
        FrozenDictionary<string, LocalDependency> resources, Func<JobAttemptContext, TInput, CancellationToken, ValueTask<TResult>> handler,
        LocalPool? pool = null, string fairnessKey = "")
    {
        return async (context, input, token) =>
        {
            var key = (context.Tenant, context.EffectId.ToString("N"));
            this.Memoizer.Pin(key);
            try
            {
                QuotaWait? reserved = null;
                while (true)
                {
                    var scope = new Scope(this, resources, context, token, reserved);
                    TResult result;
                    try
                    {
                        token.ThrowIfCancellationRequested();
                        result = await handler(context with { Operations = scope }, input, token);
                    }
                    catch (QuotaWait) when (scope.Pending is not null)
                    {
                        result = default!;
                    }
                    finally
                    {
                        await scope.DisposeAsync();
                    }

                    if (scope.Pending is not { } wait) return result;
                    if (pool is null) throw new InvalidOperationException("A quota wait requires local dispatch.");
                    using var linked = wait.Signal.CanBeCanceled && wait.Signal != token
                        ? CancellationTokenSource.CreateLinkedTokenSource(token, wait.Signal) : null;
                    await pool.ParkOperationAsync(context.Tenant, fairnessKey, wait.Resource, linked?.Token ?? token);
                    reserved = wait;
                    context = context with { AttemptId = Guid.NewGuid() };
                }
            }
            finally
            {
                this.Memoizer.Unpin(key);
            }
        };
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

            lock (this.gate)
            {
                ObjectDisposedException.ThrowIf(this.closed, this);
                ++this.active;
            }

            try
            {
                return await this.ExecuteAsync(resource, dependency.Name, stepKey, schemaId, typeInfo, action, token);
            }
            finally
            {
                lock (this.gate)
                {
                    if (--this.active == 0) this.drained?.TrySetResult();
                }
            }
        }

        private async ValueTask<T> ExecuteAsync<T>(LocalDependency resource, string dependency, string stepKey, string schemaId,
            JsonTypeInfo<T> typeInfo, Func<CancellationToken, ValueTask<T>> action, CancellationToken token)
        {
            using var linked = token.CanBeCanceled && token != attemptToken && attemptToken.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(token, attemptToken) : null;
            var signal = linked?.Token ?? (token.CanBeCanceled ? token : attemptToken);
            var key = new AttemptStepKey(issued.Tenant, issued.EffectId.ToString("N"), stepKey);
            signal.ThrowIfCancellationRequested();
            var memo = owner.Memoizer.BindOperation(key, dependency, schemaId);
            await memo.Gate.WaitAsync(signal);
            try
            {
                if (memo.Result is { } cached) return AttemptStepMemoizerRunner.DeserializeStepValue(cached, typeInfo);

                signal.ThrowIfCancellationRequested();
                lock (this.gate)
                {
                    bool reserved = reservation?.Step == stepKey && reservation.Resource == resource;
                    if (!resource.TryStartOperation(reserved))
                        throw this.Pending ??= new QuotaWait(resource, stepKey, token);
                    if (reserved) reservation = null;
                }

                try
                {
                    InsideCallback.Value = true;
                    var result = await action(signal);
                    var serialized = JsonSerializer.SerializeToElement(result, typeInfo);
                    memo.Result = serialized;
                    return AttemptStepMemoizerRunner.DeserializeStepValue(serialized, typeInfo);
                }
                finally
                {
                    InsideCallback.Value = false;
                    resource.ReleaseOperation();
                }
            }
            finally
            {
                memo.Gate.Release();
            }
        }
    }

    private InMemoryAttemptStepMemoizer Memoizer => memoizer;
}
