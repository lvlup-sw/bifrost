using System.Collections.Immutable;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Workflow.Supervisor;

public sealed partial class DurableWorkerHandlerBuilder
{
    /// <summary>Binds a supervised batch handler to a generated per-member job. Metered handlers must be replay-safe.</summary>
    public DurableWorkerHandlerBuilder AddBatchHandler<T, TResult>(JobHandle<T, TResult> job,
        Func<IServiceProvider, BatchRequest<T>, JobAttemptContext, CancellationToken, ValueTask<ImmutableArray<BatchOutcome<TResult>>>> handler,
        string? operationPolicy = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(handler);
        var contract = this.FindDeclared(job);
        if (job.Key.Service != this.activations[0].Role.Header.ServiceKey || contract?.Batch is null ||
            contract.OperationDependencies.IsDefaultOrEmpty != (operationPolicy is null))
            throw new ArgumentException("Batch binding requires the declared job, exact schemas and a policy only when metered.", nameof(job));

        var binding = new BatchHandler<T, TResult>(new(contract.Key, new(job.InputSchema), new(job.ResultSchema)),
            DurableSerializerContracts.Reader<T>(this.serializers), DurableSerializerContracts.Reader<TResult>(this.serializers),
            handler, operationPolicy);
        this.registrations.Add((contract.Key, contract.InputSchema, contract.ResultSchema), binding);
        return this;
    }

    private sealed record BatchHandler<T, TResult>(TypedJob<JsonElement, JsonElement> Job, JsonTypeInfo<T> Input,
        JsonTypeInfo<TResult> Output,
        Func<IServiceProvider, BatchRequest<T>, JobAttemptContext, CancellationToken, ValueTask<ImmutableArray<BatchOutcome<TResult>>>> Handler,
        string? Policy) : IHandlerBinding
    {
        public bool Serves(WorkerJobContract contract) =>
            contract.Batch is not null && contract.InputSchema == Job.Input.Id && contract.ResultSchema == Job.Result.Id;

        public void Register(WorkerBindings worker, WorkerJobContract contract, IServiceScopeFactory scopes)
        {
            var scoped = new ScopedBatch(this, scopes);
            worker.BindLocal(Job, contract.Handler.Id, scoped.ExecuteAsync, null, resumable: Policy is not null, batch: true);
        }

        private sealed class ScopedBatch(BatchHandler<T, TResult> binding, IServiceScopeFactory scopes)
        {
            internal async ValueTask<JsonElement> ExecuteAsync(JobAttemptContext attempt, JsonElement value, CancellationToken token)
            {
                await using var scope = scopes.CreateAsyncScope();
                var batch = value.Deserialize(DurableDefaultJsonContext.Default.BatchInput)
                    ?? throw new InvalidOperationException("Batch input deserialized to null.");
                var members = ImmutableArray.CreateBuilder<BatchMember<T>>(batch.Members.Length);
                foreach (var member in batch.Members)
                {
                    var input = member.Input.Deserialize(binding.Input)
                        ?? throw new InvalidOperationException("Batch member input deserialized to null.");
                    members.Add(new(member.Id, input));
                }

                var typed = new BatchRequest<T>(batch.Id, batch.Key, members.MoveToImmutable());
                var results = await binding.Handler(scope.ServiceProvider, typed, attempt, token);
                if (!BatchRules.Valid(batch.Members.Select(static member => member.Id), results))
                {
                    return JsonElement.Parse("null");
                }

                var wire = ImmutableArray.CreateBuilder<BatchOutcome<JsonElement>>(results.Length);
                foreach (var item in results)
                {
                    var output = item.Disposition == BatchDisposition.Succeeded
                        ? JsonSerializer.SerializeToElement(
                            item.Value ?? throw new InvalidOperationException("Succeeded batch outcome had null value."), binding.Output)
                        : JsonElement.Parse("null");
                    wire.Add(new(item.Id, item.Disposition, output, item.Reason));
                }

                return JsonSerializer.SerializeToElement(wire.MoveToImmutable(), DurableDefaultJsonContext.Default.BatchOutputs);
            }
        }

        public DurableJobInvoker CreateInvoker(BoundWorker worker, WorkerJobContract contract, ActivatedJobExecutable executable) =>
            new(contract, Policy, worker.CreateJsonInvoker(Job, DurableDefaultJsonContext.Default.JsonElement,
                DurableDefaultJsonContext.Default.JsonElement, executable.InputReaderDigest, executable.ResultReaderDigest));
    }
}

internal sealed partial class SupervisorStore
{
    internal Task<BatchRequest<JsonElement>> BeginBatchAsync(SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken token) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, claim.Address.InvocationId,
            null, Scope(claim.Address), (owner: this, claim, request),
            static async Task<BatchRequest<JsonElement>> (state, context, ct) =>
            {
                var (owner, claim, request) = state;
                var id = claim.Address.InvocationId;
                var launch = await RenewAsync(context, claim, null, ct) is null ? null :
                    await owner.LoadLaunchForUpdateAsync(context, request.LaunchId, ct);
                if (launch is not { Phase: SupervisorLaunchPhase.Reserved, Request.IsBatch: true } ||
                    launch.WorkId != claim.WorkId || launch.Request.Address != claim.Address ||
                    launch.Request.RecoveryEpoch != owner.RecoveryEpoch || launch.Request.ActivationId != request.ActivationId ||
                    launch.Request.Executable != request.Executable || launch.Request.EffectId != request.EffectId ||
                    !JsonElement.DeepEquals(launch.Request.Input, request.Input) || request.Input.GetString() != id.ToString("N"))
                    throw new InvalidOperationException("Stale or mismatched batch authority.");

                var group = await WorkflowBatchGroup.LockGroupAsync(context, id, ct);
                if (group.Settled || group.Open || group.CheckAt is not null || group.Template.Visit.Intent.Address != claim.Address ||
                    group.Template.Visit.Intent.Run.ActivationId != request.ActivationId ||
                    await RenewAsync(context, claim, null, ct) is not { } now || now >= launch.Request.ExecutionDeadline)
                    throw new InvalidOperationException("Only the current batch execution can begin.");

                if (group.Started is { IsEmpty: false } && !group.CanReplay && request.HandlerReentryPolicy is null)
                    throw new NonRetryableJobException("Unconfirmed batch send requires reconciliation.");

                var members = await group.LoadAsync(context, ct);
                var active = ImmutableArray.CreateBuilder<BatchMember<JsonElement>>();
                var started = group.Started?.ToHashSet();
                foreach (var item in members)
                {
                    if (await TryActivateBatchMemberAsync(context, item, started, now, ct))
                    {
                        active.Add(new(item.Id, JsonElement.Parse(item.Payload)));
                    }
                }

                if (started is null)
                {
                    await SqlSupervisorAndBatchStore.StoreBatchGroupAsync(
                        context,
                        group with { Started = [.. active.Select(item => item.Id)] },
                        ct);
                    await context.ObserveWriteAsync("batch-execution-started", ct);
                }

                return new(id, group.Key, active.ToImmutable());
            }, token);

    private static async ValueTask<bool> TryActivateBatchMemberAsync(
        WorkflowTransactionContext context,
        WorkflowBatchItem item,
        HashSet<Guid>? started,
        DateTimeOffset now,
        CancellationToken ct)
    {
        if (started is not null)
        {
            return started.Contains(item.Id);
        }

        if (!item.Pending)
        {
            return false;
        }

        if (item.CancelRequested || item.Receipt.AdmissionDeadline <= now)
        {
            await SqlSupervisorAndBatchStore.StoreBatchItemAsync(
                context,
                item with
                {
                    Pending = false,
                    State = item.CancelRequested ? JobStateV1.Cancelled : JobStateV1.Failed,
                    Reason = item.CancelRequested ? "cancelled" : "expired",
                },
                ct);
            return false;
        }

        await SqlSupervisorAndBatchStore.StoreBatchItemAsync(
            context,
            item with { State = JobStateV1.Running, Attempts = checked(item.Attempts + 1) },
            ct);
        return true;
    }
}
