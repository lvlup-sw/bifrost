using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Outcome of an authorized retry of a refused pending reservation.</summary>
public enum DurablePendingRecovery
{
    /// <summary>The original intent was reserved and its admission was queued.</summary>
    Queued,

    /// <summary>An actor already recovered this intent and its admission was queued.</summary>
    AlreadyQueued,

    /// <summary>The original pending admission limit is still exhausted.</summary>
    Full,

    /// <summary>The original deadline passed before recovery.</summary>
    Expired,

    /// <summary>The request does not name an eligible overloaded visit.</summary>
    Unavailable,
}

public sealed partial class DurableCoordinator
{
    /// <summary>The grant required to recover a pending admission that exceeded its budget.</summary>
    public const string RecoverPendingGrant = "workflow.recover-pending-admission";

    /// <summary>Requeues the exact original intent, deadline and identity after an authorized overload decision.</summary>
    public Task<DurablePendingRecovery> RecoverPendingAdmissionAsync(
        WorkflowRunIdentity run, DispatchAddress address, string actor, IReadOnlySet<string> grants,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(address);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        ArgumentNullException.ThrowIfNull(grants);
        if (!grants.Contains(RecoverPendingGrant, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException("The actor lacks the pending admission recovery grant.");
        }

        if (transactions.EmbeddedKernel is { ManualDispatch: true })
        {
            return transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, address.InvocationId, null,
                new RecoveryScope(address.Tenant, address.Scope),
                (context, ct) => EmbeddedWorkflowKernelStore.RecoverAdmissionAsync(context,
                    transactions.DocumentStore.Options.DatabaseSchemaName, run, WorkflowRunDocument.Key(run), address, actor, ct), cancellationToken);
        }

        if (address.Tenant != run.Tenant || address.Scope != run.Scope || address.Generation != run.Generation ||
            address.InvocationId == Guid.Empty)
        {
            return Task.FromResult(DurablePendingRecovery.Unavailable);
        }

        return transactions.ExecuteScopedAsync<DurablePendingRecovery>(ExecutionTransaction.Resume, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), async (context, ct) =>
            {
                var generation = await PostgresAllocator.LockGenerationAsync(context.Transaction, address.Tenant, address.Scope, ct);
                var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct);
                if (generation != run.Generation || visit is null || visit.Visit.Intent.Address != address || visit.Visit.Intent.Run != run)
                {
                    return DurablePendingRecovery.Unavailable;
                }

                var reconciliation = await Supervisor.SqlSupervisorAndBatchStore.LoadReconciliationCaseAsync(
                    context, WorkflowReconciliationDocument.Key(address.InvocationId, 0), ct);
                if (reconciliation is null || reconciliation.Address != address || reconciliation.Reason != "pending-admission-overloaded")
                {
                    return DurablePendingRecovery.Unavailable;
                }

                if (reconciliation.RecoveredAt is not null)
                {
                    return DurablePendingRecovery.AlreadyQueued;
                }

                if (!visit.PendingOverloaded || visit.Visit is not { Phase: DispatchPhase.AwaitingReview, WorkId: null })
                {
                    return DurablePendingRecovery.Unavailable;
                }

                var current = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (current is null || current.Run != run ||
                    (visit.ForkArm is { } arm
                        ? current.CursorId != arm.Fork
                        : current.CurrentInvocation != address.InvocationId || current.CursorId != visit.Visit.Intent.CursorId))
                {
                    return DurablePendingRecovery.Unavailable;
                }

                if (visit.ForkArm is { } forkArm &&
                    await context.Documents.LoadAsync<WorkflowForkDocument>(forkArm.Fork, ct) is
                        { AdmissionParked: true } frame)
                {
                    return await this.RecoverForkAdmissionAsync(context, frame, current, actor, ct);
                }

                return await this.RecoverParkedVisitsAsync(context, [(visit, reconciliation)], actor, ct);
            }, cancellationToken);
    }

    private async Task<DurablePendingRecovery> RecoverForkAdmissionAsync(
        WorkflowTransactionContext context, WorkflowForkDocument frame, WorkflowRunDocument run, string actor,
        CancellationToken cancellationToken)
    {
        if (frame.Run != run.Run || frame.Joined || frame.Fork != run.NextNode)
        {
            return DurablePendingRecovery.Unavailable;
        }

        var entries = new List<(WorkflowVisitDocument Visit, WorkflowReconciliationDocument Case)>(frame.Arms.Length);
        for (var index = 0; index < frame.Arms.Length; index++)
        {
            var arm = frame.Arms[index];
            if (arm.Invocation is not { } invocation)
            {
                continue;
            }

            var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken);
            var reconciliation = await Supervisor.SqlSupervisorAndBatchStore.LoadReconciliationCaseAsync(
                context, WorkflowReconciliationDocument.Key(invocation, 0), cancellationToken);
            if (visit?.ForkArm != new WorkflowForkArmAddress(frame.Id, index) || visit.Visit.Intent.Run != frame.Run ||
                visit.Visit.Intent.CursorId != arm.Cursor || visit.Visit.Intent.Node != arm.Node || !visit.PendingOverloaded ||
                visit.Visit is not { Phase: DispatchPhase.AwaitingReview, WorkId: null } ||
                reconciliation is not { Reason: "pending-admission-overloaded", RecoveredAt: null } ||
                reconciliation.Address != visit.Visit.Intent.Address)
            {
                return DurablePendingRecovery.Unavailable;
            }

            entries.Add((visit, reconciliation));
        }

        if (entries.Count == 0)
        {
            return DurablePendingRecovery.Unavailable;
        }

        var result = await this.RecoverParkedVisitsAsync(context, entries, actor, cancellationToken);
        if (result == DurablePendingRecovery.Queued)
        {
            context.Documents.Store(frame with { AdmissionParked = false });
        }

        return result;
    }

    private async Task<DurablePendingRecovery> RecoverParkedVisitsAsync(
        WorkflowTransactionContext context,
        IReadOnlyList<(WorkflowVisitDocument Visit, WorkflowReconciliationDocument Case)> entries,
        string actor, CancellationToken cancellationToken)
    {
        var now = await DatabaseNowAsync(context, cancellationToken);
        var visits = new WorkflowVisitDocument[entries.Count];
        for (int i = 0; i < entries.Count; i++)
        {
            var visit = entries[i].Visit;
            if (visit.Visit.Intent.AdmissionDeadline <= now)
            {
                return DurablePendingRecovery.Expired;
            }

            visits[i] = visit;
        }

        var (reservation, checkedAt) = await this.ReservePendingBatchAsync(context, visits,
            recovering: true, cancellationToken);
        if (reservation != PendingBatchReservation.Reserved)
        {
            return reservation switch
            {
                PendingBatchReservation.Full => DurablePendingRecovery.Full,
                PendingBatchReservation.Expired => DurablePendingRecovery.Expired,
                _ => DurablePendingRecovery.Unavailable,
            };
        }

        now = checkedAt ?? await DatabaseNowAsync(context, cancellationToken);
        foreach (var (visit, reconciliation) in entries)
        {
            var token = Guid.NewGuid();
            context.Documents.Store(visit with
            {
                Visit = visit.Visit with { Phase = DispatchPhase.AwaitingAdmission },
                WakeToken = token,
                PendingReserved = true,
                PendingOverloaded = false,
            });
            await Supervisor.SqlSupervisorAndBatchStore.StoreReconciliationCaseAsync(
                context, reconciliation with { RecoveredBy = actor, RecoveredAt = now }, cancellationToken);
            await context.SendTracedAsync(new DurableAdmissionMessage(visit.Visit.Intent.Address, WakeToken: token));
        }

        await context.ObserveWriteAsync("pending-admission-recovered", cancellationToken);
        return DurablePendingRecovery.Queued;
    }

    // Reserve SQL capacity for every sibling before staging any visit documents or admission wakes.
    private async Task<(PendingBatchReservation Status, DateTimeOffset? CheckedAt)> ReservePendingBatchAsync(
        WorkflowTransactionContext context, IReadOnlyList<WorkflowVisitDocument> visits, bool recovering,
        CancellationToken cancellationToken)
    {
        const string reservation = "bifrost_workflow_pending_batch";
        await context.Transaction.SaveAsync(reservation, cancellationToken);
        var result = PendingBatchReservation.Reserved;
        IReadOnlyList<WorkflowVisitDocument> ordered = OrderVisitsByPool(visits);
        for (int index = 0; index < ordered.Count; index++)
        {
            var visit = ordered[index];
            var status = await allocator.RecordWorkflowIntentAsync(context.Transaction,
                DurableDispatchRoutes.Request(visit), visit.Route.Pending, visit.Route.Priority, visit.Route.Limits,
                cancellationToken);
            if (status != IntentStatus.Recorded)
            {
                result = status switch
                {
                    IntentStatus.PendingOverloaded => PendingBatchReservation.Full,
                    IntentStatus.Conflict => PendingBatchReservation.Conflict,
                    _ => throw new InvalidOperationException("A parked workflow entry requires its original active generation and fresh reservations."),
                };
                break;
            }
        }

        DateTimeOffset? checkedAt = null;
        if (recovering)
        {
            var now = await DatabaseNowAsync(context, cancellationToken);
            checkedAt = now;
            for (int index = 0; index < visits.Count; index++)
            {
                if (visits[index].Visit.Intent.AdmissionDeadline <= now)
                {
                    result = PendingBatchReservation.Expired;
                    break;
                }
            }
        }

        if (result != PendingBatchReservation.Reserved)
        {
            await context.Transaction.RollbackAsync(reservation, cancellationToken);
        }

        await context.Transaction.ReleaseAsync(reservation, cancellationToken);
        return (result, checkedAt);
    }

    private static IReadOnlyList<WorkflowVisitDocument> OrderVisitsByPool(IReadOnlyList<WorkflowVisitDocument> visits)
    {
        if (visits.Count <= 1)
        {
            return visits;
        }

        string previousPool = visits[0].Route.Pool;
        bool alreadySorted = true;
        for (int i = 1; i < visits.Count; i++)
        {
            string currentPool = visits[i].Route.Pool;
            if (string.CompareOrdinal(previousPool, currentPool) > 0)
            {
                alreadySorted = false;
                break;
            }

            previousPool = currentPool;
        }

        if (alreadySorted)
        {
            return visits;
        }

        var keys = new (string Pool, int Index)[visits.Count];
        for (int i = 0; i < visits.Count; i++)
        {
            keys[i] = (visits[i].Route.Pool, i);
        }

        Array.Sort(keys, static (left, right) =>
        {
            int cmp = string.CompareOrdinal(left.Pool, right.Pool);
            return cmp != 0 ? cmp : left.Index.CompareTo(right.Index);
        });

        var sorted = new WorkflowVisitDocument[visits.Count];
        for (int i = 0; i < keys.Length; i++)
        {
            sorted[i] = visits[keys[i].Index];
        }

        return sorted;
    }

    private enum PendingBatchReservation
    {
        Reserved,
        Full,
        Conflict,
        Expired,
    }
}
