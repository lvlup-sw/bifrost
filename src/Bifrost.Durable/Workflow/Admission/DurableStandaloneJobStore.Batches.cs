using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;

using Npgsql;

namespace Bifrost.Durable.Workflow;

internal sealed record WorkflowBatchItem(Guid Id, string Tenant, string Actor, string Budget, string Partition,
    Guid Group, ReceiptV1 Receipt, string InputSchema, string ResultSchema, byte[] Payload)
{
    public bool Pending { get; init; } = true;
    public JobStateV1 State { get; init; } = JobStateV1.Pending;
    public bool CancelRequested { get; init; }
    public int Attempts { get; init; }
    public string? Reason { get; init; }
    public string? Value { get; init; }

    internal bool Visible(RemoteJobPrincipal principal, JobKeyV1 job) =>
        principal.TenantId == Tenant && principal.ActorId == Actor && Receipt.Job == job;

    internal JobStatusV1 Status => new(1, Receipt, State, Pending ? 0 : 1);
}

internal sealed partial record WorkflowBatchGroup(Guid Id, string Budget, string Partition, string Key, BatchPolicy Policy,
    WorkflowVisitDocument Template, ImmutableArray<Guid> Members, int Bytes, DateTimeOffset Due)
{
    public bool Open { get; init; } = true;
    public bool DeadlineTimer { get; init; }

    internal BatchFlushReason TimerReason => DeadlineTimer ? BatchFlushReason.Deadline : BatchFlushReason.Age;
    public BatchFlushReason? Reason { get; init; }
    public DateTimeOffset? CheckAt { get; init; }
    public DateTimeOffset? CleanupAt { get; init; }
    public ImmutableArray<Guid>? Started { get; init; }
    public bool HasReview { get; init; }
    public bool CanReplay { get; init; }
    public bool Settled { get; init; }
    public Guid? Parent { get; init; }

    internal WorkflowBatchGroup Seal(BatchFlushReason reason, DateTimeOffset now) =>
        this with { Open = false, Reason = reason, CheckAt = now };

    /// <summary>Computes the SHA-256 digest over nullable batch key parts (JSON serializer accepts null array elements).</summary>
    internal static string Digest(params string?[] parts)
    {
        using var writer = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(writer.Writer, parts!, DurableDefaultJsonContext.Default.StringArray);
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(writer.WrittenSpan, hash);
        return Convert.ToHexString(hash);
    }

    // Lock the partition before the shared admission budget. Take just the partition for cancellation,
    // execution and settlement. The handler runs only after the transaction commits.
    internal static async Task<bool> LockAsync(WorkflowTransactionContext context, string key, bool wait, CancellationToken token)
    {
        await using var sql = new NpgsqlCommand(wait
            ? "SELECT pg_advisory_xact_lock(hashtextextended($1, 77219))"
            : "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 77219))", context.Transaction.Connection, context.Transaction);
        PgParamBuilder.For(sql.Parameters).Text(key);
        return await sql.ExecuteScalarAsync(token) is true || wait;
    }

    internal static WorkflowVisitDocument VisitFor(WorkflowVisitDocument template, Guid id)
    {
        var source = template.Visit.Intent;
        string scope = $"batch-{id:N}";
        var intent = source with
        {
            Run = source.Run with { Scope = scope },
            CursorId = id,
            InvocationId = id,
            Node = "batch",
            OperationKey = scope,
            AdmissionDeadline = DateTimeOffset.MaxValue.AddTicks(-9),
            InputBytes = [.. JsonSerializer.SerializeToUtf8Bytes(id.ToString("N"), DurableDefaultJsonContext.Default.String)],
        };
        var origin = template.Origin ?? throw new InvalidOperationException("Batch template visit requires an origin.");
        return template with
        {
            Id = id, Visit = new(intent, DispatchPhase.AwaitingAdmission),
            Route = template.Route with { Batch = null }, Submission = null,
            Origin = origin with { Key = origin.Key with { DeliveryKey = scope } },
        };
    }
}

public sealed partial class DurableStandaloneJobStore
{
    // A member uses its own standalone delivery scope only as a permanent deduplication fence.
    // The group uses a distinct scope for execution. Single-job writers can never reclaim a purged member.
    private const long BatchDeliveryFence = 2;

    private static JobStartResult ReplayMember(WorkflowBatchItem prior, RemoteJobPrincipal principal, JobStartKeyV1 key,
        JobStartV1? start = null)
    {
        if (!prior.Visible(principal, key.Job) || prior.Receipt.OperationKey != key.DeliveryKey)
            return new JobStartResult.Rejected(JobStartFailure.NotFound);
        if (start is not null && (start.InputSchema != prior.InputSchema ||
            !JsonElement.DeepEquals(JsonElement.Parse(prior.Payload), start.Input)))
            return new JobStartResult.Rejected(JobStartFailure.Conflict);
        return new JobStartResult.Accepted(prior.Receipt, true);
    }

    private static async Task<JobStartResult> BufferAsync(WorkflowTransactionContext context, WorkflowVisitDocument visit,
        BatchPolicy policy, bool canReplay, DurableBatchBinding binding, byte[] payload, PostgresJobAdmissionEffect? effect, CancellationToken token)
    {
        var origin = visit.Origin ?? throw new InvalidOperationException("Buffered batch visit requires an origin.");
        var intent = visit.Visit.Intent;
        var route = visit.Route;
        var job = origin.Key.Job;
        if (payload.Length > policy.MaxBytes || binding.Result != intent.ResultSchema ||
            visit.Submission is { NotBefore: not null } or { MaximumFailures: not null } or { ReplayExpiredClaims: true })
            throw new AdmissionRejected(JobStartFailure.InvalidRequest);
        string projected;
        try
        {
            projected = binding.Select(payload);
        }
        catch (JsonException)
        {
            throw new AdmissionRejected(JobStartFailure.InvalidRequest);
        }

        if (!BatchRules.IsKey(projected)) throw new AdmissionRejected(JobStartFailure.InvalidRequest);
        var budget = WorkflowBatchGroup.Digest(job.Service, job.Job, job.Version.ToString(CultureInfo.InvariantCulture));
        var operations = route.Operations?.OrderBy(pair => pair.Key, StringComparer.Ordinal)
            .SelectMany(pair => new[] { pair.Key, pair.Value.Key }).ToArray() ?? [];
        var partition = WorkflowBatchGroup.Digest(budget, intent.Run.Tenant, origin.Actor, intent.Run.GraphDigest, intent.Run.ActivationId,
            route.Pool, route.Dependency, WorkflowBatchGroup.Digest(operations), route.WorkClass?.ToString(), visit.FairnessKey, projected);
        await WorkflowBatchGroup.LockAsync(context, partition, true, token);
        await WorkflowBatchGroup.LockAsync(context, budget, true, token);
        var now = await EmbeddedWorkflowKernelStore.DatabaseNowAsync(context, token);
        if (intent.AdmissionDeadline <= now) throw new AdmissionRejected(JobStartFailure.Expired);
        if (await Supervisor.SqlSupervisorAndBatchStore.CountPendingBatchItemsByBudgetAsync(context, budget, token) >= binding.Pending ||
            await Supervisor.SqlSupervisorAndBatchStore.CountPendingBatchItemsByPartitionAsync(context, partition, token) >= binding.PendingPerKey)
            throw new AdmissionRejected(JobStartFailure.Full);
        var open = await Supervisor.SqlSupervisorAndBatchStore.FindOpenBatchGroupAsync(context, partition, token);
        if (open is not null && BatchRules.Before(policy, open.Due, now, open.Bytes, payload.Length) is { } before)
        {
            await Supervisor.SqlSupervisorAndBatchStore.StoreBatchGroupAsync(
                context, open.Seal(before == BatchFlushReason.Age ? open.TimerReason : before, now), token);
            open = null;
        }

        if (open is null)
        {
            var id = Guid.NewGuid();
            var due = DurableDispatchRoutes.CeilingMicrosecond(now.Add(policy.MaxAge));
            open = new(id, budget, partition, projected, policy, WorkflowBatchGroup.VisitFor(visit, id), [], 0, due) { CheckAt = due, CanReplay = canReplay };
        }

        var receipt = new ReceiptV1(1, job, intent.Run.Tenant, visit.Id.ToString("N"), origin.Key.DeliveryKey, visit.Id.ToString("N"),
            1, now, intent.AdmissionDeadline);
        var member = new WorkflowBatchItem(visit.Id, intent.Run.Tenant, origin.Actor, budget, partition, open.Id, receipt,
            intent.InputSchema, intent.ResultSchema, payload);
        var updated = open with { Members = open.Members.Add(member.Id), Bytes = checked(open.Bytes + payload.Length) };
        if (BatchRules.After(policy, updated.Members.Length, updated.Bytes) is { } after)
        {
            updated = updated.Seal(after, now);
        }
        else
        {
            var next = BatchRules.FlushAt(policy, open.Due, receipt.AdmissionDeadline, now);
            if (next < open.Due) updated = updated with { Due = next, CheckAt = next, DeadlineTimer = true };
            if (next <= now) updated = updated.Seal(updated.TimerReason, now);
        }

        await Supervisor.SqlSupervisorAndBatchStore.StoreBatchGroupAsync(context, updated, token);
        await Supervisor.SqlSupervisorAndBatchStore.InsertBatchItemAsync(context, member, token);
        if (effect is not null && await effect(context.Transaction, receipt, token) is { } rejected)
            throw new AdmissionRejected(rejected);
        await context.ObserveWriteAsync("batch-buffered", token);
        return new JobStartResult.Accepted(receipt, false);
    }

    internal async Task<int> FlushBatchesAsync(int limit, CancellationToken token)
    {
        await using var clock = database.CreateCommand("SELECT clock_timestamp()");
        var observed = (await clock.ExecuteScalarAsync(token)) is DateTime dbNow
            ? new DateTimeOffset(dbNow)
            : throw new InvalidOperationException("Expected DateTime from clock_timestamp().");
        var supported = activations.Activations.Select(entry => entry.Manifest.Identity).ToArray();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        string serviceSchema = documents.Options.DatabaseSchemaName;
        int issued = 0;
        int skipped = 0;
        int attempted = 0;
        while (attempted < limit)
        {
            var size = limit - attempted;
            var due = await Supervisor.SqlSupervisorAndBatchStore.ListDueBatchGroupsAsync(
                database, serviceSchema, observed, supported, skipped, size, token);
            if (due.Count == 0) break;
            foreach (var candidate in due)
            {
                var status = await this.FlushCandidateAsync(candidate, token);
                skipped += status == FlushResult.Issued ? 0 : 1;
                issued += status == FlushResult.Issued ? 1 : 0;
                attempted += status == FlushResult.Skipped ? 0 : 1;
            }

            if (due.Count < size) break;
        }

        await this.CleanupBatchesAsync(observed, limit, token);
        return issued;
    }

    private enum FlushResult
    {
        Skipped,
        Deferred,
        Issued,
    }

    /// <summary>Unsupported and quarantined groups do not consume the caller's dispatch budget.</summary>
    private async Task<FlushResult> FlushCandidateAsync(WorkflowBatchGroup candidate, CancellationToken token)
    {
        var intent = candidate.Template.Visit.Intent;
        if (intent.Run.ActivationId is not { } activationId || activations.Find(activationId) is null ||
            routes.Find(intent.Run.GraphDigest, intent.Job)?.Batch is null)
        {
            return FlushResult.Skipped;
        }

        try
        {
            return await this.TryFlushAsync(candidate, token) ? FlushResult.Issued : FlushResult.Deferred;
        }
        catch (RecoveryGateException error) when (error.ScopeQuarantined)
        {
            return FlushResult.Skipped;
        }
    }

    private Task<bool> TryFlushAsync(WorkflowBatchGroup candidate, CancellationToken token)
    {
        var intent = candidate.Template.Visit.Intent;
        return transactions.ExecuteScopedAsync(ExecutionTransaction.Admit, candidate.Id, null,
            new RecoveryScope(intent.Run.Tenant, intent.Run.Scope), (candidate, intent, allocator, dispatcher),
            static async (state, context, ct) =>
            {
                var (candidate, intent, allocator, dispatcher) = state;
                if (!await WorkflowBatchGroup.LockAsync(context, candidate.Partition, false, ct)) return false;
                var group = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchGroupAsync(context, candidate.Id, ct);
                var now = await EmbeddedWorkflowKernelStore.DatabaseNowAsync(context, ct);
                if (group?.CheckAt is not { } check || check > now) return false;
                if (group.Open) group = group.Seal(group.TimerReason, now);
                var visit = group.Template;
                var generation = await allocator.AdvanceGenerationAsync(context.Transaction, intent.Run.Tenant, intent.Run.Scope, 1, ct);
                if (!generation.Active) throw new InvalidOperationException("A batch dispatch generation was superseded.");
                var recorded = await allocator.RecordWorkflowIntentAsync(context.Transaction, DurableDispatchRoutes.Request(visit),
                    visit.Route.Pending, visit.Route.Priority, visit.Route.Limits, ct, adoptExisting: false);
                if (recorded == IntentStatus.PendingOverloaded)
                {
                    await Supervisor.SqlSupervisorAndBatchStore.StoreBatchGroupAsync(
                        context, group with { CheckAt = now.AddMilliseconds(250) }, ct);
                    return false;
                }

                if (recorded != IntentStatus.Recorded) throw new InvalidOperationException("A batch requires a unique allocator intent.");
                await Supervisor.SqlSupervisorAndBatchStore.StoreBatchGroupAsync(context, group with { CheckAt = null }, ct);
                var wake = new DurableAdmissionMessage(intent.Address);
                var admission = await dispatcher.AdmitCoreAsync(context, wake, null, ct, visit with { PendingReserved = true },
                    grantNext: visit.Route.Limits.Capacity is not null);
                if (admission.Status is not (AdmissionStatus.Accepted or AdmissionStatus.Full))
                    throw new InvalidOperationException($"Unexpected batch admission status {admission.Status}.");
                context.StagePoolWake(visit.Route.Pool);
                if (admission.Status == AdmissionStatus.Accepted) await context.SendTracedAsync(wake);
                await context.ObserveWriteAsync("batch-dispatched", ct);
                return true;
            }, token);
    }
}
