using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Npgsql;

namespace Bifrost.Durable.Workflow.Supervisor;

internal sealed record OperationWait(DateTimeOffset At, string Reason);

internal sealed record OperationDecision(Guid Grant, JsonElement? Result = null, OperationWait? Wait = null);

internal sealed record OperationCall(SupervisedClaim Claim, IsolatedWorkerRequest Request, string Dependency, string Step, string Schema);

internal sealed partial class SupervisorStore
{
    internal Task<OperationDecision> AcquireAsync(OperationCall call, CancellationToken token) =>
        this.MutateOperationAsync(call, null, null, token);

    internal Task<OperationDecision> DispatchAsync(OperationCall call, Guid grant, CancellationToken token) =>
        this.MutateOperationAsync(call, grant, null, token);

    internal Task<OperationDecision> CompleteAsync(OperationCall call, Guid grant, JsonElement value, CancellationToken token) =>
        this.MutateOperationAsync(call, grant, value, token);

    // The only transition permitting external I/O is Reserved -> Sending. Replaying a reservation
    // returns its original grant. Losing the dispatch acknowledgement leaves an uncertain send.
    private Task<OperationDecision> MutateOperationAsync(OperationCall call, Guid? grant, JsonElement? value, CancellationToken token)
    {
        var (claim, request, dependency, step, schema) = call;
        var address = claim.Address;
        return transactions.ExecuteScopedAsync<OperationDecision>(ExecutionTransaction.Admit, address.InvocationId, null, Scope(address),
            async (context, ct) =>
            {
                if (await PostgresAllocator.LockGenerationAsync(context.Transaction, address.Tenant, address.Scope, ct) != address.Generation)
                {
                    throw new InvalidOperationException("Stale operation authority.");
                }

                var visit = (await this.LoadSupervisedVisitAsync(context, address, claim.WorkId, ct))?.View;
                var lease = await Kernel.WorkflowKernel.LockedSupervisedLease.LockAsync(context.Transaction, claim, ct)
                    ?? throw new InvalidOperationException("Stale operation authority.");
                var launch = await this.LoadLaunchForUpdateAsync(context, request.LaunchId, ct);
                if (launch is not { Metered: true, Phase: SupervisorLaunchPhase.Reserved, EffectFreePlan: true } ||
                    launch.Budget != limits.Budget || launch.Request.Address != address || request.Address != address ||
                    launch.WorkId != claim.WorkId || request.WorkId != claim.WorkId || launch.Request.EffectId != request.EffectId ||
                    launch.Request.ActivationId != request.ActivationId || launch.Request.Executable != request.Executable ||
                    launch.Request.RecoveryEpoch != this.RecoveryEpoch || request.RecoveryEpoch != this.RecoveryEpoch)
                    throw new InvalidOperationException("Stale operation authority.");

                if (visit?.Visit.Intent.Address != address || visit.Visit.WorkId != claim.WorkId ||
                    visit.Visit.Phase != DispatchPhase.AwaitingOutcome ||
                    visit.Route.Operations is not { } operations || !operations.TryGetValue(dependency, out var resource))
                    throw new UnregisteredDependencyException();

                var key = new AttemptStepKey(address.Tenant, request.EffectId.ToString("N"), step);
                var id = OperationId(key);
                await LockStepAsync(context, id, ct);
                var prior = await SqlSupervisorAndBatchStore.LoadOperationAsync(context, id, ct);
                if (prior is not null && (prior.Tenant != key.Tenant || prior.Step != step || prior.EffectId != request.EffectId ||
                    prior.Resource != resource.Key || prior.Dependency != dependency || prior.Schema != schema))
                    throw new InvalidOperationException("An operation changed dependency or schema across replay.");

                await DurableDependencyAdministration.LockAsync(context.Transaction, resource.Key, ct);
                if (await lease.SampleAsync(ct) is not { } now || now >= launch.Request.ExecutionDeadline)
                    throw new InvalidOperationException("The operation lease or deadline has elapsed.");

                if (prior is null)
                    await PostgresAttemptStepMemoizer.BindOperationAsync(context.Transaction, key, id, ct);

                if (prior is { Phase: OperationPhase.Completed })
                {
                    if (grant is not null && (grant != prior.Grant || prior.LeaseId != claim.LeaseId || prior.LaunchId != launch.Id))
                        throw new InvalidOperationException("The operation grant has been superseded.");
                    var cached = await PostgresAttemptStepMemoizer.OperationResultAsync(context.Transaction, key, schema, value, ct)
                        ?? throw new InvalidOperationException("Missing committed operation result.");
                    return new(prior.Grant, cached);
                }

                if (grant is not null)
                {
                    if (prior is null || prior.Grant != grant || prior.LaunchId != launch.Id || prior.LeaseId != claim.LeaseId ||
                        prior.WorkId != claim.WorkId || !prior.Holding || prior.Activation != request.ActivationId)
                        throw new InvalidOperationException("The grant does not belong to the current launch.");
                    if (value is null && prior.Phase == OperationPhase.Reserved)
                    {
                        await SqlSupervisorAndBatchStore.StoreOperationAsync(context, prior with { Phase = OperationPhase.Sending }, ct);
                        await context.ObserveWriteAsync("operation-dispatched", ct);
                        return new(prior.Grant);
                    }

                    if (value is not null && prior.Phase == OperationPhase.Sending)
                    {
                        var committed = await PostgresAttemptStepMemoizer.OperationResultAsync(context.Transaction, key, schema, value, ct);
                        await ReleaseOperationAsync(context, prior, OperationPhase.Completed, now, null, ct);
                        await context.ObserveWriteAsync("operation-committed", ct);
                        return new(prior.Grant, committed);
                    }

                    throw new InvalidOperationException("This grant cannot be dispatched again.");
                }

                if (prior is { Phase: OperationPhase.Sending })
                    throw new InvalidOperationException("A previous operation may have been sent and requires reconciliation.");
                if (prior is { Phase: OperationPhase.Reserved })
                {
                    if (prior.LaunchId != launch.Id || prior.WorkId != claim.WorkId)
                        throw new InvalidOperationException("Another launch owns this reservation.");
                    if (prior.LeaseId != claim.LeaseId)
                        await SqlSupervisorAndBatchStore.StoreOperationAsync(context, prior with { LeaseId = claim.LeaseId }, ct);
                    return new(prior.Grant);
                }

                if (prior is { Phase: OperationPhase.Waiting, RetryAt: { } retry, Reason: { } reason } &&
                    prior.LaunchId == launch.Id && retry > now)
                    return new(Guid.Empty, Wait: new(retry, reason));

                var wait = await DebitAsync(context, resource.Key, resource.Quota, now, null, ct);
                var issued = wait is null ? Guid.NewGuid() : Guid.Empty;
                await SqlSupervisorAndBatchStore.StoreOperationAsync(
                    context,
                    new WorkflowOperation(id, key.Tenant, request.EffectId, step, schema, dependency, resource.Key,
                        claim.WorkId, launch.Id, claim.LeaseId, request.ActivationId, checked((prior?.Ordinal ?? 0) + (wait is null ? 1 : 0)),
                        issued, wait is null ? OperationPhase.Reserved : OperationPhase.Waiting,
                        wait is null ? now : null, wait?.At, wait?.Reason) { Holding = wait is null },
                    ct);
                await context.ObserveWriteAsync(wait is null ? "operation-granted" : "operation-parked", ct);
                return new(issued, Wait: wait);
            }, token);
    }

    private static async Task<bool> CapacityWakeDueAsync(WorkflowTransactionContext context, SupervisedClaim claim, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            SELECT supervisor_retry_at <= clock_timestamp() FROM bifrost_allocation.intent
            WHERE tenant=$1 AND work_id=$2 AND lease_id=$3
            """, context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(claim.Address.Tenant);
        command.Parameters.AddWithValue(claim.WorkId);
        command.Parameters.AddWithValue(claim.LeaseId);
        return await command.ExecuteScalarAsync(token) is true;
    }

    // The launch is locked, so no new dispatch can race closure. A reservation that never
    // entered Sending can release its place. It still spent the start credit.
    private static async Task<bool> CloseOperationsAsync(WorkflowTransactionContext context, WorkflowSupervisorLaunch launch,
        DateTimeOffset now, CancellationToken token)
    {
        var holders = await SqlSupervisorAndBatchStore.ListHoldingOperationsByLaunchAsync(context, launch.Id, token);
        foreach (var item in holders.Where(item => item.Phase == OperationPhase.Reserved))
            await ReleaseOperationAsync(context, item, OperationPhase.Stopped, now, "Closed before dispatch", token);
        return holders.Any(item => item.Phase == OperationPhase.Sending);
    }

    internal static string OperationId(AttemptStepKey key) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes($"{key.Tenant.Length}:{key.Tenant}{key.EffectScope}:{key.StepKey}")));

    internal static async Task LockStepAsync(WorkflowTransactionContext context, string id, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 76333))",
            context.Transaction.Connection, context.Transaction);
        command.Parameters.AddWithValue(id);
        await command.ExecuteNonQueryAsync(token);
    }

    internal static async Task ReleaseOperationAsync(WorkflowTransactionContext context, WorkflowOperation prior, OperationPhase phase,
        DateTimeOffset now, string? resolution, CancellationToken token)
    {
        await SqlSupervisorAndBatchStore.StoreOperationAsync(
            context,
            prior with { Phase = phase, Holding = false, ReleasedAt = now, Resolution = resolution },
            token);
        var resource = prior.Resource;
        var waiting = await SqlSupervisorAndBatchStore.ListWaitingOperationsByResourceAsync(context, resource, now, 8, token);
        foreach (var waiter in waiting)
        {
            if (waiter.RetryAt is not { } retryAt) continue;
            await using var wake = new NpgsqlCommand("""
                UPDATE bifrost_allocation.intent SET external_recheck_at = $3, supervisor_retry_at = $3
                WHERE (tenant,work_id) IN (SELECT tenant,work_id FROM bifrost_allocation.intent
                    WHERE tenant=$1 AND work_id=$2 AND lease_id IS NULL AND outcome_kind IS NULL
                        AND supervisor_retry_at=$4 AND external_recheck_at=$4 FOR UPDATE SKIP LOCKED)
                RETURNING pool
                """, context.Transaction.Connection, context.Transaction);
            wake.Parameters.AddWithValue(waiter.Tenant);
            wake.Parameters.AddWithValue(waiter.WorkId);
            wake.Parameters.AddWithValue(now);
            wake.Parameters.AddWithValue(retryAt);
            if (await wake.ExecuteScalarAsync(token) is string pool)
            {
                context.StagePoolWake(pool);
                break;
            }
        }
    }
}
