using System.Text;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Checks an operator's current authority to record a final outcome for an exact work visit that waits in review.</summary>
public interface IRemoteWorkflowWorkReviewAccess
{
    /// <summary>Authorizes the exact request to fail or cancel the reviewed work.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, RemoteJobReviewOutcome outcome,
        string reason, CancellationToken cancellationToken);
}

/// <summary>Opt-in registration for the scoped review resolution command.</summary>
public static class DurableWorkReviewResolutionRegistration
{
    /// <summary>Binds the review resolution command to its explicit operator policy.</summary>
    /// <remarks>
    /// The command ends reviewed work that has no effect case and no open launch. It records <c>Failed</c> or <c>Cancelled</c>, and
    /// the run takes the dispatch's failure or cancel edge. Work with an effect case is resolved through effect review instead.
    /// </remarks>
    public static IServiceCollection AddBifrostDurableWorkReviewResolution<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowWorkReviewAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowWorkReviewAccess, TAccess>();
        services.TryAddScoped<IRemoteJobWorkReviewResolution, DurableWorkReviewResolution>();
        return services;
    }
}

internal sealed class DurableWorkReviewResolution(
    DurableRemoteJobAdmission admissions, WorkflowTransactions transactions, DurableOutcomeWriter writer,
    IRemoteWorkflowWorkReviewAccess access) : IRemoteJobWorkReviewResolution
{
    public ValueTask<RemoteJobWorkReviewResolution> ResolveReviewAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        Guid decisionId, long expectedRevision, RemoteJobReviewOutcome outcome, string reason, CancellationToken cancellationToken = default) =>
        admissions.ResolveReviewAsync(transactions, writer, access, principal, job, workId, decisionId, expectedRevision, outcome, reason,
            cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<RemoteJobWorkReviewResolution> ResolveReviewAsync(
        WorkflowTransactions transactions, DurableOutcomeWriter writer, IRemoteWorkflowWorkReviewAccess reviewAccess,
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId, long expectedRevision, RemoteJobReviewOutcome outcome,
        string reason, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (decisionId == Guid.Empty || expectedRevision is < 1 or >= 9_007_199_254_740_991 || !Enum.IsDefined(outcome) ||
            reason.Contains('\0') || Encoding.UTF8.GetByteCount(reason) > 1024 ||
            principal.ActorId.Contains('\0') || Encoding.UTF8.GetByteCount(principal.ActorId) > 512)
        {
            throw new ArgumentException("A review resolution requires a bounded actor, reason, decision ID and review revision.", nameof(decisionId));
        }

        var target = await this.ResolveWorkAsync(principal, job, workId, cancellationToken);
        if (target is null)
        {
            return new(RemoteJobWorkReviewResolutionStatus.NotFound);
        }

        var address = target.Visit.Intent.Address;
        return await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope),
            (owner: this, writer, reviewAccess, principal, job, workId, decisionId, expectedRevision, outcome, reason, address),
            static (state, context, token) => state.owner.StageReviewResolutionAsync(context, state.writer, state.reviewAccess, state.principal, state.job, state.address, state.workId, state.decisionId,
                state.expectedRevision, state.outcome, state.reason, token), cancellationToken);
    }

    private async Task<RemoteJobWorkReviewResolution> StageReviewResolutionAsync(
        WorkflowTransactionContext context, DurableOutcomeWriter writer, IRemoteWorkflowWorkReviewAccess reviewAccess,
        RemoteJobPrincipal principal, JobKeyV1 job, DispatchAddress address, Guid workId, Guid decisionId, long expectedRevision,
        RemoteJobReviewOutcome outcome, string reason, CancellationToken cancellationToken)
    {
        var tx = context.Transaction;
        var observed = await allocator.ObserveVisitAsync(tx, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (observed?.VisitGeneration != address.Generation || observed.WorkId != workId ||
            visit?.Visit.Intent.Address != address || visit.Visit.WorkId != workId ||
            !await this.AllowsVisitAsync(principal, visit.Visit.Intent, submit: false, cancellationToken) ||
            !await reviewAccess.AllowsAsync(principal, visit.Visit.Intent, decisionId, outcome, reason, cancellationToken))
        {
            return new(RemoteJobWorkReviewResolutionStatus.NotFound);
        }

        var intent = visit.Visit.Intent;
        var receipt = await allocator.FindReceiptAsync(tx, address.Tenant, address.Scope, visit.Route.Pool, intent.OperationKey, cancellationToken);
        if (receipt?.WorkId != workId || receipt.InvocationId != address.InvocationId)
        {
            return new(RemoteJobWorkReviewResolutionStatus.NotFound);
        }

        var recorded = outcome == RemoteJobReviewOutcome.Failed ? AllocationOutcomeKind.Failed : AllocationOutcomeKind.Cancelled;
        if (await PostgresAllocator.FindActionAuditAsync(tx, intent, visit.Route.Pool, workId, decisionId, cancellationToken) is { } prior)
        {
            return prior.Actor == principal.ActorId && prior.DecisionReason == reason && prior.ExpectedRevision == expectedRevision &&
                prior.Outcome == recorded
                ? new(RemoteJobWorkReviewResolutionStatus.Recorded, Audit(job, intent, prior.Receipt, decisionId, prior.Actor,
                    prior.ExpectedRevision, prior.CommittedRevision, prior.Outcome, prior.RecordedAt, reason))
                : new(RemoteJobWorkReviewResolutionStatus.Conflict);
        }

        if (observed.ActiveGeneration != address.Generation || observed.CurrentOutcome is not { } current ||
            current.Outcome.Kind != AllocationOutcomeKind.ReviewRequired || visit.Visit.Phase != DispatchPhase.AwaitingReview ||
            visit.IssuedRerun is not null || visit.EffectTransfer is not null ||
            await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken, unclaimed: true))
        {
            return new(RemoteJobWorkReviewResolutionStatus.Ineligible);
        }

        if (current.Revision != expectedRevision)
        {
            return new(RemoteJobWorkReviewResolutionStatus.Conflict);
        }

        var latestLaunch = await Supervisor.SqlSupervisorAndBatchStore.FindLatestLaunchByWorkAsync(
            context, workId, cancellationToken);
        if ((latestLaunch is not null && latestLaunch.Phase != SupervisorLaunchPhase.Closed) ||
            (latestLaunch?.Metered == true &&
             await Supervisor.SqlSupervisorAndBatchStore.HasHoldingOperationForWorkAsync(context, workId, cancellationToken)))
        {
            return new(RemoteJobWorkReviewResolutionStatus.Conflict);
        }

        var decision = new AllocationDecision(decisionId, expectedRevision, principal.ActorId, reason, new(recorded,
            Reason: outcome == RemoteJobReviewOutcome.Failed
                ? "An authorized operator failed the reviewed work."
                : "An authorized operator cancelled the reviewed work."));
        var written = await writer.DecideInTransactionAsync(context, address, workId, decision, null, cancellationToken);
        if (written is not { Status: OutcomeStatus.Applied, Receipt: { } committed })
        {
            return new(RemoteJobWorkReviewResolutionStatus.Conflict);
        }

        await context.ObserveWriteAsync("work-review-resolution", cancellationToken);
        return new(RemoteJobWorkReviewResolutionStatus.Recorded, Audit(job, intent, receipt, decisionId, principal.ActorId,
            expectedRevision, committed.Revision, committed.Outcome.Kind, committed.RecordedAt, reason));
    }

    private static JobActionAuditV1 Audit(JobKeyV1 job, DispatchIntent intent, AllocationReceipt receipt, Guid decisionId, string actor,
        long expectedRevision, long committedRevision, AllocationOutcomeKind outcome, DateTimeOffset recordedAt, string reason) =>
        new(1, Receipt(job, intent, receipt), decisionId.ToString("N"), actor, expectedRevision, committedRevision,
            ToWireOutcome(outcome), recordedAt, reason);
}
