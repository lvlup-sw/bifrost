using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Execution;

internal abstract class LocalStartBinding(string pool, string schema)
{
    internal string Pool { get; } = pool;

    internal string Schema { get; } = schema;

    internal abstract JobResultV1? Result(ReceiptV1 receipt, Task completion, LocalResultSnapshot snapshot);

    internal abstract void Bind(WorkerBindings worker, IServiceScopeFactory scopes);

    internal abstract LocalStartTicket Submit(LocalDispatcher dispatcher, JsonElement input, string tenant, Guid invocation,
        string operation, DateTimeOffset deadline);
}

internal sealed class LocalResultSnapshot
{
    // Published by the worker before its completion task releases readers.
    internal JsonElement Value { get; set; }
}

internal sealed record LocalStartTicket(LocalAdmissionOutcome? Outcome, Guid WorkId, Task? Completion, LocalResultSnapshot? Snapshot = null);

internal sealed class LocalStartBinding<TRequest, TResult>(TypedJob<TRequest, TResult> job, string pool, string handlerId,
    JsonTypeInfo<TRequest> metadata, JsonTypeInfo<TResult> resultMetadata, Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> handler,
    Func<TRequest, bool>? validate, LocalHandlerRetry? retry, PoolWorkClass workClass) : LocalStartBinding(pool, job.Input.Id)
{
    internal override JobResultV1? Result(ReceiptV1 receipt, Task completion, LocalResultSnapshot snapshot)
    {
        var task = completion;
        if (!task.IsCompleted)
        {
            return null;
        }

        var outcome = ClassifyOutcome(task);
        return new(1, receipt.Job, receipt.TenantId, receipt.InvocationId, receipt.WorkId, receipt.Generation, 1, outcome,
            task.IsCompletedSuccessfully ? job.Result.Id : null,
            task.IsCompletedSuccessfully ? snapshot.Value : default);
    }

    private static OutcomeKindV1 ClassifyOutcome(Task task)
    {
        if (task.IsCompletedSuccessfully)
        {
            return OutcomeKindV1.Succeeded;
        }

        return task.IsCanceled ? OutcomeKindV1.Cancelled : OutcomeKindV1.Failed;
    }

    internal override void Bind(WorkerBindings worker, IServiceScopeFactory scopes) =>
        worker.BindLocal(job, handlerId, new Invocation(scopes, handler, resultMetadata).RunAsync, retry);

    private sealed class Invocation(
        IServiceScopeFactory scopes,
        Func<IServiceProvider, TRequest, JobAttemptContext, CancellationToken, ValueTask<TResult>> invoke,
        JsonTypeInfo<TResult> resultType)
    {
        internal async ValueTask<TResult> RunAsync(JobAttemptContext context, TRequest request, CancellationToken token)
        {
            await using var scope = scopes.CreateAsyncScope();
            var result = await invoke(scope.ServiceProvider, request, context, token);
            if (context.ResultSnapshot is { } snapshot)
            {
                snapshot.Value = JsonSerializer.SerializeToElement(result, resultType);
            }

            return result;
        }
    }

    // Without a validator, preserve JSON null for handlers that accept a nullable TRequest.
    internal override LocalStartTicket Submit(LocalDispatcher dispatcher, JsonElement input, string tenant, Guid invocation,
        string operation, DateTimeOffset deadline)
    {
        TRequest? value;
        try
        {
            value = input.Deserialize(metadata);
        }
        catch (JsonException)
        {
            return new(null, default, null);
        }

        if (validate is not null && (value is null || !validate(value)))
        {
            return new(null, default, null);
        }

        var snapshot = new LocalResultSnapshot();
        var request = new LocalDispatchRequest<TRequest>(tenant, invocation, new(operation), deadline, value!, workClass) { ResultSnapshot = snapshot };
        var admitted = dispatcher.TryDispatchRetained(job, request, metadata);
        return new(admitted.Outcome, admitted.Ticket?.WorkId ?? default, admitted.Ticket?.Completion, snapshot);
    }
}

/// <summary>Bounds standalone receipts in one local host. Expired keys stay reserved until the host exits.</summary>
internal sealed record LocalReceiptOptions(int KeyCapacity, TimeSpan Lifetime);

internal sealed class LocalStartLedger(IReadOnlyDictionary<JobKeyV1, LocalStartBinding> bindings, LocalReceiptOptions options,
    LocalDispatcher dispatcher, TimeProvider clock)
{
    private readonly Lock gate = new();
    private readonly Dictionary<(string Tenant, JobKeyV1 Job, string Delivery), Entry> entries = [];
    private readonly Dictionary<Guid, Entry> byWork = [];
    private readonly Dictionary<(string Tenant, JobKeyV1 Job, string Delivery), TaskCompletionSource> starting = [];
    private readonly HashSet<(string Tenant, JobKeyV1 Job, string Delivery)> expired = [];
    private readonly PriorityQueue<(string Tenant, JobKeyV1 Job, string Delivery), DateTimeOffset> expirations = new();

    internal TimeSpan Lifetime => options.Lifetime;

    internal bool HasJob(JobKeyV1 job) => bindings.ContainsKey(job);

    // Run application validation and serialization outside the shared ledger lock.
    internal async ValueTask<JobStartResult> StartAsync(RemoteJobPrincipal caller, JobStartV1 start, JobStartResult? replayDenied, CancellationToken cancellationToken)
    {
        if (!bindings.TryGetValue(start.Job, out var binding))
        {
            return Reject(JobStartFailure.NotFound);
        }

        var key = (caller.TenantId, start.Job, start.DeliveryKey);
        TaskCompletionSource owner;
        while (true)
        {
            var claim = this.TryClaimStartSlot(key, start, binding, replayDenied, cancellationToken);
            if (claim.Immediate is not null)
            {
                return claim.Immediate;
            }

            if (claim.Owner is not null)
            {
                owner = claim.Owner;
                break;
            }

            await (claim.Pending ?? Task.CompletedTask).WaitAsync(cancellationToken);
        }

        using var slotScope = new StartingSlotScope(this, key, owner);
        var now = clock.GetUtcNow();
        var deadline = now.Add(options.Lifetime);
        var invocation = Guid.NewGuid();
        var input = start.Input.Clone();
        var ticket = binding.Submit(dispatcher, input, caller.TenantId, invocation, start.DeliveryKey, deadline);
        if (ticket.Outcome != LocalAdmissionOutcome.Accepted)
        {
            return Reject(ticket.Outcome switch
            {
                LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or LocalAdmissionOutcome.WatermarkExceeded => JobStartFailure.Full,
                LocalAdmissionOutcome.Stopped => JobStartFailure.Unsupported,
                _ => JobStartFailure.InvalidRequest,
            });
        }

        var receipt = new ReceiptV1(1, start.Job, caller.TenantId, invocation.ToString("N"), start.DeliveryKey, ticket.WorkId.ToString("N"),
            1, now, deadline);
        var entry = new Entry(receipt, start.InputSchema, input, binding.Pool, ticket.Completion!, ticket.Snapshot!);
        lock (this.gate)
        {
            this.entries.Add(key, entry);
            this.byWork.Add(ticket.WorkId, entry);
            this.expirations.Enqueue(key, deadline);
        }

        _ = ticket.Completion!.ContinueWith(static task => _ = task.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return new JobStartResult.Accepted(receipt, false);
    }

    internal JobStartResult Recover(string tenant, JobStartKeyV1 key)
    {
        lock (this.gate)
        {
            this.Expire(clock.GetUtcNow());
            var identity = (tenant, key.Job, key.DeliveryKey);
            if (this.entries.TryGetValue(identity, out var entry))
            {
                return new JobStartResult.Accepted(entry.Receipt, true);
            }

            return Reject(this.expired.Contains(identity) ? JobStartFailure.Expired : JobStartFailure.NotFound);
        }
    }

    internal ValueTask<JobResultV1?> ResultAsync(string tenant, JobKeyV1 job, Guid workId)
    {
        Entry? entry;
        lock (this.gate)
        {
            this.Expire(clock.GetUtcNow());
            if (!this.byWork.TryGetValue(workId, out entry) || entry.Receipt.Job != job || entry.Receipt.TenantId != tenant)
            {
                return ValueTask.FromResult<JobResultV1?>(null);
            }
        }

        return ValueTask.FromResult(bindings[job].Result(entry.Receipt, entry.Completion, entry.Snapshot));
    }

    internal JobStatusV1? Status(string tenant, JobKeyV1 job, Guid workId)
    {
        lock (this.gate)
        {
            this.Expire(clock.GetUtcNow());
            if (!this.byWork.TryGetValue(workId, out var entry) || entry.Receipt.Job != job || entry.Receipt.TenantId != tenant)
            {
                return null;
            }

            var local = dispatcher.FindWork(entry.Pool, tenant, workId);
            var state = local?.Current.State switch
            {
                LocalWorkState.Pending => JobStateV1.Pending,
                LocalWorkState.Running => JobStateV1.Running,
                LocalWorkState.Cancelled or LocalWorkState.Abandoned => JobStateV1.Cancelled,
                LocalWorkState.Failed => JobStateV1.Failed,
                LocalWorkState.Succeeded => JobStateV1.Succeeded,
                _ => ClassifyCompletionState(entry.Completion),
            };
            return new(1, entry.Receipt, state, state is JobStateV1.Pending or JobStateV1.Running ? 0 : 1);
        }
    }

    private static JobStateV1 ClassifyCompletionState(Task completion)
    {
        if (completion.IsCompletedSuccessfully)
        {
            return JobStateV1.Succeeded;
        }

        return completion.IsCanceled ? JobStateV1.Cancelled : JobStateV1.Failed;
    }

    private (JobStartResult? Immediate, TaskCompletionSource? Owner, Task? Pending) TryClaimStartSlot(
        (string Tenant, JobKeyV1 Job, string Delivery) key,
        JobStartV1 start,
        LocalStartBinding binding,
        JobStartResult? replayDenied,
        CancellationToken cancellationToken)
    {
        lock (this.gate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            this.Expire(clock.GetUtcNow());
            if (this.expired.Contains(key))
            {
                return (replayDenied ?? Reject(JobStartFailure.Expired), null, null);
            }

            if (this.entries.TryGetValue(key, out var existing))
            {
                if (replayDenied is not null)
                {
                    return (replayDenied, null, null);
                }

                JobStartResult replayResult = existing.Schema == start.InputSchema && JsonElement.DeepEquals(existing.Input, start.Input)
                    ? new JobStartResult.Accepted(existing.Receipt, true)
                    : Reject(JobStartFailure.Conflict);
                return (replayResult, null, null);
            }

            if (start.InputSchema != binding.Schema)
            {
                return (Reject(JobStartFailure.InvalidRequest), null, null);
            }

            if (this.starting.TryGetValue(key, out var current))
            {
                return (null, null, current.Task);
            }

            if (this.entries.Count + this.expired.Count + this.starting.Count >= options.KeyCapacity)
            {
                return (Reject(JobStartFailure.Full), null, null);
            }

            var owner = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            this.starting.Add(key, owner);
            return (null, owner, null);
        }
    }

    private void Expire(DateTimeOffset now)
    {
        while (this.expirations.TryPeek(out var key, out var deadline) && deadline <= now)
        {
            this.expirations.Dequeue();
            if (this.entries.Remove(key, out var entry))
            {
                this.byWork.Remove(Guid.ParseExact(entry.Receipt.WorkId, "N"));
            }

            this.expired.Add(key);
        }
    }

    private static JobStartResult.Rejected Reject(JobStartFailure reason) => new(reason);

    [Bifrost.Conventions.MustScopeResource]
    [Bifrost.Conventions.ResourcePrimitive]
    private readonly struct StartingSlotScope(
        LocalStartLedger ledger,
        (string Tenant, JobKeyV1 Job, string Delivery) key,
        TaskCompletionSource owner) : IDisposable
    {
        public void Dispose()
        {
            lock (ledger.gate)
            {
                ledger.starting.Remove(key);
            }

            owner.TrySetResult();
        }
    }

    private sealed record Entry(ReceiptV1 Receipt, string Schema, JsonElement Input, string Pool, Task Completion, LocalResultSnapshot Snapshot);
}

internal sealed class LocalStandaloneJobs(LocalStartLedger ledger, IJobStartPolicy policy, IServiceProviderIsService services) : IStandaloneJobStore, IStandaloneJobCapabilities
{
    public async ValueTask<JobCarrierCapabilities?> GetCapabilitiesAsync(RemoteJobPrincipal caller, JobKeyV1 job, CancellationToken cancellationToken) =>
        await policy.AuthorizeAsync(caller, job, JobStartOperation.Read, cancellationToken) == JobStartAccess.Allowed && ledger.HasJob(job)
            ? new(false, ledger.Lifetime, false, false,
                services.IsService(typeof(Bifrost.Services.Scheduling.IWorkflowScheduleOperations)),
                services.IsService(typeof(IRemoteRevisionCheckedJobWorkStop))) : null;

    public async ValueTask<JobStartResult> StartAsync(RemoteJobPrincipal caller, JobStartV1 start, CancellationToken cancellationToken)
    {
        var denied = await this.DeniedAsync(caller, start.Job, JobStartOperation.Start, cancellationToken);
        if (denied is not null)
        {
            return denied;
        }

        try
        {
            if (WireJson.MeasureSerializedByteCount(start) > 1_048_576)
            {
                return new JobStartResult.Rejected(JobStartFailure.InvalidRequest);
            }
        }
        catch (JsonException)
        {
            return new JobStartResult.Rejected(JobStartFailure.InvalidRequest);
        }

        var replayDenied = await this.DeniedAsync(caller, start.Job, JobStartOperation.Read, cancellationToken);
        return await ledger.StartAsync(caller, start, replayDenied, cancellationToken);
    }

    public async ValueTask<JobStartResult> RecoverAsync(RemoteJobPrincipal caller, JobStartKeyV1 key, CancellationToken cancellationToken)
    {
        var denied = await this.DeniedAsync(caller, key.Job, JobStartOperation.Read, cancellationToken);
        return denied ?? ledger.Recover(caller.TenantId, key);
    }

    public async ValueTask<JobStatusV1?> GetStatusAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken) =>
        await this.DeniedAsync(caller, job, JobStartOperation.Read, cancellationToken) is null ? ledger.Status(caller.TenantId, job, id) : null;

    public async ValueTask<JobResultV1?> GetResultAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken) =>
        await this.DeniedAsync(caller, job, JobStartOperation.Read, cancellationToken) is null ? await ledger.ResultAsync(caller.TenantId, job, id) : null;

    private async ValueTask<JobStartResult?> DeniedAsync(RemoteJobPrincipal caller, JobKeyV1 job, JobStartOperation operation, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return await policy.AuthorizeAsync(caller, job, operation, cancellationToken) switch
        {
            JobStartAccess.Allowed => null,
            JobStartAccess.Forbidden => new JobStartResult.Rejected(JobStartFailure.Forbidden),
            _ => new JobStartResult.Rejected(JobStartFailure.NotFound),
        };
    }
}
