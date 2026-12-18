using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Execution;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Workflow.Supervisor;

internal sealed class OperationAuthority(IServiceScopeFactory scopes, SupervisedClaim claim, IsolatedWorkerRequest request,
    JobAttemptContext issued, CancellationToken lifetime) : IAttemptOperations, IAsyncDisposable
{
    private static readonly AsyncLocal<bool> Sending = new();
    private readonly Lock gate = new();
    private readonly Dictionary<string, SemaphoreSlim> steps = new(StringComparer.Ordinal);
    private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool closed;
    private int active;
    private JobDeferredException? deferred;

    public IAttemptStepMemoizer? Memoizer => issued.StepMemoizer;

    internal static (SupervisedClaim Claim, IsolatedWorkerRequest Request) RemoteLaunch(JobAttemptContext context) =>
        context.Operations is OperationAuthority authority
            ? authority.Launch
            : throw new InvalidOperationException("A remote operation requires an active supervised launch.");

    private (SupervisedClaim Claim, IsolatedWorkerRequest Request) Launch => (claim, request);

    internal ValueTask DrainAsync()
    {
        lock (this.gate)
        {
            this.closed = true;
            if (this.active == 0) this.drained.TrySetResult();
        }

        return new(this.drained.Task);
    }

    internal void ThrowIfDeferred()
    {
        if (this.deferred is { } wait) throw wait;
    }

    public async ValueTask DisposeAsync()
    {
        await this.DrainAsync();
        foreach (var step in this.steps.Values) step.Dispose();
    }

    public async ValueTask<T> RunAsync<T>(JobAttemptContext context, string stepKey, OperationDependency dependency,
        JsonTypeInfo<T> typeInfo, Func<CancellationToken, ValueTask<T>> action, string schemaId, CancellationToken token)
    {
        if (Sending.Value || context.Tenant != issued.Tenant || context.InvocationId != issued.InvocationId ||
            context.EffectId != issued.EffectId || context.AttemptId != issued.AttemptId || context.WorkId != issued.WorkId ||
            context.ActivationId != issued.ActivationId || !ReferenceEquals(issued.StepMemoizer, context.StepMemoizer))
            throw new InvalidOperationException("Nested or foreign operation.");

        SemaphoreSlim step;
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.closed, this);
            if (this.steps.TryGetValue(stepKey, out var existing)) step = existing;
            else
                this.steps.Add(stepKey, step = new SemaphoreSlim(1, 1));
            ++this.active;
        }

        try
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(lifetime, token);
            var ct = linked.Token;
            await step.WaitAsync(ct);
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                var drain = scope.ServiceProvider.GetService<Hosting.DurableWorkerDrain>();
                drain?.Cutoff.ThrowIfCancellationRequested();
                var store = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>().Operations;
                var call = new OperationCall(claim, request, dependency.Name, stepKey, schemaId);
                var decision = await store.AcquireAsync(call, ct);
                if (decision.Result is { } memo)
                    return AttemptStepMemoizerRunner.DeserializeStepValue(memo, typeInfo);
                if (decision.Wait is { } wait)
                {
                    var signal = new JobDeferredException(wait.At, wait.Reason);
                    lock (this.gate)
                    {
                        if (this.deferred is null || this.deferred.RetryAt > wait.At) this.deferred = signal;
                    }

                    throw signal;
                }

                var dispatched = await store.DispatchAsync(call, decision.Grant, ct);
                if (dispatched.Result is { } cached)
                    return AttemptStepMemoizerRunner.DeserializeStepValue(cached, typeInfo);
                ct.ThrowIfCancellationRequested();
                using var send = drain is null ? null : CancellationTokenSource.CreateLinkedTokenSource(ct, drain.Cutoff);
                var sendToken = send?.Token ?? ct;
                sendToken.ThrowIfCancellationRequested();
                Sending.Value = true;
                var value = await action(sendToken);
                var result = await store.CompleteAsync(call, decision.Grant, JsonSerializer.SerializeToElement(value, typeInfo), CancellationToken.None);
                return AttemptStepMemoizerRunner.DeserializeStepValue(result.Result ?? throw new InvalidOperationException("Missing completion result."), typeInfo);
            }
            finally
            {
                Sending.Value = false;
                step.Release();
            }
        }
        finally
        {
            lock (this.gate)
            {
                if (--this.active == 0 && this.closed) this.drained.TrySetResult();
            }
        }
    }
}
