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
                if (reconciliation is null || reconciliation.Reason != "pending-admission-overloaded")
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

                var now = await DatabaseNowAsync(context, ct).ConfigureAwait(false);
                if (now >= visit.Visit.Intent.AdmissionDeadline)
                {
                    return DurablePendingRecovery.Expired;
                }

                var status = await allocator.RecordWorkflowIntentAsync(context.Transaction,
                    DurableDispatchRoutes.Request(visit.Visit.Intent, visit.Route), visit.Route.Pending, visit.Route.Priority, ct)
                    .ConfigureAwait(false);
                if (status == IntentStatus.PendingOverloaded)
                {
                    return DurablePendingRecovery.Full;
                }

                if (status != IntentStatus.Recorded)
                {
                    return DurablePendingRecovery.Unavailable;
                }

                var token = Guid.NewGuid();
                context.Documents.Store(visit with
                {
                    Visit = visit.Visit with { Phase = DispatchPhase.AwaitingAdmission },
                    WakeToken = token,
                    PendingReserved = true,
                    PendingOverloaded = false,
                });
                context.Documents.Store(reconciliation with { RecoveredBy = actor, RecoveredAt = now });
                await context.Outbox.SendAsync(new DurableAdmissionMessage(address, WakeToken: token)).ConfigureAwait(false);
                await context.ObserveWriteAsync("pending-admission-recovered", ct).ConfigureAwait(false);
                return DurablePendingRecovery.Queued;
            }, cancellationToken);
    }
}
