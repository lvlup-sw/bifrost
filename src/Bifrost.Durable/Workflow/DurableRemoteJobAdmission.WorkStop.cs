using System.Text;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Checks an operator's current authority to stop an exact persisted work visit.</summary>
public interface IRemoteWorkflowWorkStopAccess
{
    /// <summary>Authorizes the exact request to stop the retained work.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, string reason, CancellationToken cancellationToken);
}

/// <summary>Opt-in registration for the scoped work stop command.</summary>
public static class DurableWorkStopRegistration
{
    /// <summary>Binds the work stop command to its explicit operator policy.</summary>
    public static IServiceCollection AddBifrostDurableWorkStop<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowWorkStopAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowWorkStopAccess, TAccess>();
        services.TryAddScoped<IRemoteRevisionCheckedJobWorkStop, DurableWorkStop>();
        services.TryAddScoped<IRemoteJobWorkStop>(p => p.GetRequiredService<IRemoteRevisionCheckedJobWorkStop>());
        return services;
    }
}

internal sealed class DurableWorkStop(
    DurableRemoteJobAdmission admissions, WorkflowTransactions transactions, IRemoteWorkflowWorkStopAccess access) : IRemoteRevisionCheckedJobWorkStop
{
    public ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        Guid decisionId, string reason, CancellationToken cancellationToken = default) =>
        this.RequestStopAsync(principal, job, workId, decisionId, 0, reason, cancellationToken);

    public ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        Guid decisionId, long expectedRevision, string reason, CancellationToken cancellationToken = default) =>
        admissions.RequestWorkStopAsync(transactions, access, principal, job, workId, decisionId, expectedRevision, reason, cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<RemoteJobWorkStop> RequestWorkStopAsync(
        WorkflowTransactions transactions, IRemoteWorkflowWorkStopAccess stopAccess, RemoteJobPrincipal principal,
        JobKeyV1 job, Guid workId, Guid decisionId, long expectedRevision, string reason, CancellationToken cancellationToken, ImportedWorkHandoff? handoff = null)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (decisionId == Guid.Empty || reason.Contains('\0') || Encoding.UTF8.GetByteCount(reason) > 1024 ||
            principal.ActorId.Contains('\0') || Encoding.UTF8.GetByteCount(principal.ActorId) > 512)
        {
            throw new ArgumentException("The work stop requires a bounded actor, reason and decision ID.", nameof(decisionId));
        }

        var target = await this.ResolveWorkAsync(principal, job, workId, cancellationToken);
        if (target is null)
        {
            return handoff is null
                ? await this.TryRequestKernelWorkStopAsync(transactions, stopAccess, principal, job, workId, decisionId, expectedRevision, reason, cancellationToken)
                : new(RemoteJobWorkStopStatus.NotFound);
        }

        var address = target.Visit.Intent.Address;
        var ownedLease = target.IsKernelProjection ? transactions.EmbeddedKernel?.EffectFreeCarrierLease(address, workId) : null;
        return await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope),
            (context, token) => this.StageWorkStopAsync(context, stopAccess, principal, job, address, workId, decisionId, expectedRevision, reason, token, handoff, ownedLease), cancellationToken);
    }

    private async Task<RemoteJobWorkStop> StageWorkStopAsync(
        WorkflowTransactionContext context, IRemoteWorkflowWorkStopAccess stopAccess, RemoteJobPrincipal principal,
        JobKeyV1 job, DispatchAddress address, Guid workId, Guid decisionId, long expectedRevision, string reason, CancellationToken cancellationToken, ImportedWorkHandoff? handoff = null, Guid? ownedLease = null)
    {
        var tx = context.Transaction;
        var observed = await allocator.ObserveVisitAsync(tx, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        var visit = await this.LoadVisitAsync(address.Tenant, address.InvocationId, cancellationToken, tx);
        if (observed?.VisitGeneration != address.Generation || observed.WorkId != workId ||
            visit?.Visit.Intent.Address != address || visit.Visit.WorkId != workId ||
            !await this.AllowsVisitAsync(principal, visit.Visit.Intent, submit: false, cancellationToken) ||
            !await stopAccess.AllowsAsync(principal, visit.Visit.Intent, decisionId, reason, cancellationToken))
        {
            return new(RemoteJobWorkStopStatus.NotFound);
        }

        if (handoff is not null && !await MatchesHandoffAsync(context, visit, handoff, cancellationToken))
            return new(RemoteJobWorkStopStatus.Conflict);

        var intent = visit.Visit.Intent;
        var receipt = await allocator.FindReceiptAsync(tx, address.Tenant, address.Scope, visit.Route.Pool, visit.AllocatorIntent.OperationKey, cancellationToken);
        if (receipt?.WorkId != workId || receipt.InvocationId != address.InvocationId)
        {
            return new(RemoteJobWorkStopStatus.NotFound);
        }

        if (visit.StopDecisionId is { } original)
        {
            var prior = original == decisionId
                ? await PostgresAllocator.FindActionAuditAsync(tx, visit.AllocatorIntent, visit.Route.Pool, workId, decisionId, cancellationToken)
                : null;
            return prior?.Actor == principal.ActorId && prior.DecisionReason == reason && prior.ExpectedRevision == expectedRevision
                ? new(RemoteJobWorkStopStatus.Recorded, new(1, Receipt(job, intent, prior.Receipt), decisionId.ToString("N"),
                    prior.Actor, prior.ExpectedRevision, prior.CommittedRevision, ToWireOutcome(prior.Outcome), prior.RecordedAt, prior.DecisionReason))
                : new(RemoteJobWorkStopStatus.Conflict);
        }

        if (expectedRevision != 0 || observed.ActiveGeneration != address.Generation || observed.CurrentOutcome is not null ||
            visit.Visit.Phase != DispatchPhase.AwaitingOutcome || visit.Visit.CancellationRequested)
        {
            return new(RemoteJobWorkStopStatus.Conflict);
        }

        if (visit.IsKernelProjection &&
            await EmbeddedWorkflowKernelStore.LockCarriedDispatchAsync(context, address, cancellationToken) is null)
        {
            return new(RemoteJobWorkStopStatus.Conflict);
        }

        bool launched = await Supervisor.SqlSupervisorAndBatchStore.HasAnyLaunchForWorkAsync(
            context, workId, cancellationToken);
        var stopped = await allocator.RequestStopAsync(tx, address.Tenant, workId, decisionId, principal.ActorId, reason, cancellationToken,
            neverLaunched: !launched, effectFreeCarrierLease: ownedLease);
        if (stopped is not { Status: OutcomeStatus.Applied, Receipt: { } stopReceipt })
        {
            return new(RemoteJobWorkStopStatus.Conflict);
        }

        if (visit.IsKernelProjection)
        {
            await EmbeddedWorkflowKernelStore.RecordCarrierStopAsync(context, intent, decisionId, cancellationToken);
            await context.SendTracedAsync(new DurableOutcomeMessage(new(address, workId, stopReceipt.Revision)));
        }
        else
        {
            WorkflowStoppedCursor? cursor = null;
            if (stopReceipt.Outcome.Kind == AllocationOutcomeKind.Cancelled && visit.ForkArm is null)
            {
                var run = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(intent.Run), cancellationToken);
                if (run?.Run == intent.Run && run.CurrentInvocation == intent.InvocationId && run.NextNode == intent.Node && run.CursorId == intent.CursorId)
                {
                    cursor = new(run.State.Clone(), run.LoopIterations);
                }
            }

            var stoppedVisit = visit.Visit with { CancellationRequested = true };
            if (visit.Origin is not null)
            {
                stoppedVisit = stoppedVisit with { Phase = stopReceipt.Outcome.Kind == AllocationOutcomeKind.Cancelled
                    ? DispatchPhase.Completed : DispatchPhase.AwaitingReview, LastOutcomeRevision = stopReceipt.Revision };
            }
            else
            {
                await context.SendTracedAsync(new DurableOutcomeMessage(new(address, workId, stopReceipt.Revision)));
            }

            context.Documents.Store(visit with { StopDecisionId = decisionId, StoppedCursor = cursor, Visit = stoppedVisit });
        }

        await context.ObserveWriteAsync("work-stop", cancellationToken);
        return new(RemoteJobWorkStopStatus.Recorded, new(1, Receipt(job, intent, receipt), decisionId.ToString("N"),
            principal.ActorId, 0, stopReceipt.Revision, ToWireOutcome(stopReceipt.Outcome.Kind), stopReceipt.RecordedAt, reason));
    }
}
