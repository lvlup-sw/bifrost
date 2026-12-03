using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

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

        if (address.Tenant != run.Tenant || address.Scope != run.Scope || address.Generation != run.Generation ||
            address.InvocationId == Guid.Empty)
        {
            return Task.FromResult(DurablePendingRecovery.Unavailable);
        }

        return transactions.ExecuteScopedAsync<DurablePendingRecovery>(ExecutionTransaction.Request, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), async (context, ct) =>
            {
                var generation = await PostgresAllocator.LockGenerationAsync(context.Transaction, address.Tenant, address.Scope, ct)
                    .ConfigureAwait(false);
                var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct).ConfigureAwait(false);
                if (generation != run.Generation || visit is null || visit.Visit.Intent.Address != address || visit.Visit.Intent.Run != run)
                {
                    return DurablePendingRecovery.Unavailable;
                }

                var reconciliation = await context.Documents.LoadAsync<WorkflowReconciliationDocument>(
                    WorkflowReconciliationDocument.Key(address.InvocationId, 0), ct).ConfigureAwait(false);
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

                var current = await context.Documents.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct).ConfigureAwait(false);
                if (current is null || current.Run != run ||
                    (visit.ForkArm is { } arm
                        ? current.CursorId != arm.Fork
                        : current.CurrentInvocation != address.InvocationId || current.CursorId != visit.Visit.Intent.CursorId))
                {
                    return DurablePendingRecovery.Unavailable;
                }

                if (visit.ForkArm is { } forkArm &&
                    await context.Documents.LoadAsync<WorkflowForkDocument>(forkArm.Fork, ct).ConfigureAwait(false) is
                        { AdmissionParked: true } frame)
                {
                    return await this.RecoverForkAdmissionAsync(context, frame, current, actor, ct).ConfigureAwait(false);
                }

                return await this.RecoverParkedVisitsAsync(context, [(visit, reconciliation)], actor, ct).ConfigureAwait(false);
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

            var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, cancellationToken).ConfigureAwait(false);
            var reconciliation = await context.Documents.LoadAsync<WorkflowReconciliationDocument>(
                WorkflowReconciliationDocument.Key(invocation, 0), cancellationToken).ConfigureAwait(false);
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

        var result = await this.RecoverParkedVisitsAsync(context, entries, actor, cancellationToken).ConfigureAwait(false);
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
        var now = await DatabaseNowAsync(context, cancellationToken).ConfigureAwait(false);
        if (entries.Any(entry => entry.Visit.Visit.Intent.AdmissionDeadline <= now))
        {
            return DurablePendingRecovery.Expired;
        }

        var reservation = await this.ReservePendingBatchAsync(context, entries.Select(entry => entry.Visit).ToArray(),
            recovering: true, cancellationToken).ConfigureAwait(false);
        if (reservation != PendingBatchReservation.Reserved)
        {
            return reservation switch
            {
                PendingBatchReservation.Full => DurablePendingRecovery.Full,
                PendingBatchReservation.Expired => DurablePendingRecovery.Expired,
                _ => DurablePendingRecovery.Unavailable,
            };
        }

        now = await DatabaseNowAsync(context, cancellationToken).ConfigureAwait(false);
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
            context.Documents.Store(reconciliation with { RecoveredBy = actor, RecoveredAt = now });
            await context.Outbox.SendAsync(new DurableAdmissionMessage(visit.Visit.Intent.Address, WakeToken: token)).ConfigureAwait(false);
        }

        await context.ObserveWriteAsync("pending-admission-recovered", cancellationToken).ConfigureAwait(false);
        return DurablePendingRecovery.Queued;
    }

    private async Task<PendingBatchReservation> ReservePendingBatchAsync(
        WorkflowTransactionContext context, IReadOnlyList<WorkflowVisitDocument> visits, bool recovering,
        CancellationToken cancellationToken)
    {
        // Reserve SQL capacity for every sibling before staging any visit documents or admission wakes.
        const string reservation = "strategos_workflow_pending_batch";
        await context.Transaction.SaveAsync(reservation, cancellationToken).ConfigureAwait(false);
        var result = PendingBatchReservation.Reserved;
        foreach (var visit in visits.OrderBy(visit => visit.Route.Pool, StringComparer.Ordinal))
        {
            var status = await allocator.RecordWorkflowIntentAsync(context.Transaction,
                DurableDispatchRoutes.Request(visit), visit.Route.Pending, visit.Route.Priority, visit.Route.Limits.FairnessKey,
                cancellationToken)
                .ConfigureAwait(false);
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

        if (recovering)
        {
            var now = await DatabaseNowAsync(context, cancellationToken).ConfigureAwait(false);
            if (visits.Any(visit => visit.Visit.Intent.AdmissionDeadline <= now))
            {
                result = PendingBatchReservation.Expired;
            }
        }

        if (result != PendingBatchReservation.Reserved)
        {
            await context.Transaction.RollbackAsync(reservation, cancellationToken).ConfigureAwait(false);
        }

        await context.Transaction.ReleaseAsync(reservation, cancellationToken).ConfigureAwait(false);
        return result;
    }

    private enum PendingBatchReservation
    {
        Reserved,
        Full,
        Conflict,
        Expired,
    }
}
