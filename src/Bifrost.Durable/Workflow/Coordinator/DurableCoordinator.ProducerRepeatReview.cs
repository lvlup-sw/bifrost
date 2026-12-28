using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>An operator's evidence that the original producer attempt is safe to repeat.</summary>
public sealed record ProducerRepeatDecision(DispatchAddress Parent, Guid WorkId, Guid DecisionId, long ExpectedRevision, string Reason, string Evidence);

/// <summary>The immutable decision and resulting parent revision.</summary>
public sealed record ProducerRepeatApproval(ProducerRepeatDecision Decision, string Actor, long Revision);

/// <summary>A dedicated application policy for resolving an uncertain producer outcome as safe to repeat.</summary>
public interface IProducerRepeatReviewAccess
{
    /// <summary>Authorizes the exact current operator, pinned producer visit and proposed evidence.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, ProducerRepeatDecision decision, CancellationToken cancellationToken);
}

/// <summary>Records the review before a separate replacement request can create new work.</summary>
public sealed class DurableProducerRepeatReviews(DurableCoordinator coordinator, IProducerRepeatReviewAccess access)
{
    /// <summary>Returns the committed approval, including an authorized replay. Stale or unauthorized requests return null.</summary>
    public Task<ProducerRepeatApproval?> ApproveSafeToRepeatAsync(RemoteJobPrincipal principal, ProducerRepeatDecision decision,
        CancellationToken cancellationToken = default) => coordinator.ApproveProducerRepeatAsync(principal, decision, access, cancellationToken);
}

/// <summary>Registers the separately granted producer review decision.</summary>
public static class DurableProducerRepeatRegistration
{
    /// <summary>Enables producer review adjudication for the host's explicit operator policy.</summary>
    public static IServiceCollection AddDurableProducerRepeatReviews<TAccess>(this IServiceCollection services)
        where TAccess : class, IProducerRepeatReviewAccess
    {
        services.TryAddScoped<IProducerRepeatReviewAccess, TAccess>();
        services.TryAddScoped<DurableProducerRepeatReviews>();
        return services;
    }
}

public sealed partial class DurableCoordinator
{
    internal Task<ProducerRepeatApproval?> ApproveProducerRepeatAsync(RemoteJobPrincipal principal, ProducerRepeatDecision review,
        IProducerRepeatReviewAccess access, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(review);
        ArgumentNullException.ThrowIfNull(review.Parent);
        var address = review.Parent;
        if (review.DecisionId == Guid.Empty || review.WorkId == Guid.Empty || address.InvocationId == Guid.Empty ||
            review.ExpectedRevision is < 1 or long.MaxValue || !Bounded(review.Reason, 1024) || !Bounded(review.Evidence, 1024) || !Bounded(principal.ActorId, 512))
            throw new ArgumentException("A repeat review requires bounded evidence and the exact work revision.", nameof(review));
        if (principal.TenantId != address.Tenant) return Task.FromResult<ProducerRepeatApproval?>(null);

        return transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope), (allocator, principal, review, access, address),
            static async Task<ProducerRepeatApproval?> (state, context, token) =>
            {
                var (allocator, principal, review, access, address) = state;
                var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId, token);
                var parent = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, token);
                if (parent?.Origin is null || parent.Visit.Intent.Address != address || parent.Visit.WorkId != review.WorkId ||
                    observed?.VisitGeneration != address.Generation || observed.WorkId != review.WorkId ||
                    !await access.AllowsAsync(principal, parent.Visit.Intent, review, token)) return null;
                if (parent.RepeatApproval is { } prior) return prior.Actor == principal.ActorId && prior.Decision == review ? prior : null;
                if (observed.ActiveGeneration != address.Generation || parent.Visit.Phase != DispatchPhase.AwaitingReview || parent.Visit.CancellationRequested ||
                    observed.CurrentOutcome?.Revision != review.ExpectedRevision || observed.CurrentOutcome.Outcome.Kind != AllocationOutcomeKind.ReviewRequired) return null;
                var launch = await Supervisor.SqlSupervisorAndBatchStore.FindLatestLaunchByWorkAsync(context, review.WorkId, token);
                if (launch is not { Phase: SupervisorLaunchPhase.Closed, EffectFreePlan: true, RequiresInferenceEvidence: false, CompensableEffect: null } ||
                    launch.Request.Address != address || parent.EffectTransfer is not null ||
                    await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, token)) return null;
                var result = await allocator.DecideAsync(context.Transaction, address.Tenant, review.WorkId,
                    new(review.DecisionId, review.ExpectedRevision, principal.ActorId, review.Reason,
                        new(AllocationOutcomeKind.Failed, Reason: "The operator approved a separate replacement.")), token);
                if (result is not { Status: OutcomeStatus.Applied, Receipt: { } receipt }) return null;
                var approval = new ProducerRepeatApproval(review, principal.ActorId, receipt.Revision);
                context.Documents.Store(parent with { RepeatApproval = approval,
                    Visit = parent.Visit with { Phase = DispatchPhase.Completed, LastOutcomeRevision = receipt.Revision } });
                return approval;
            }, cancellationToken);
    }

    private static bool Bounded(string value, int limit) =>
        !string.IsNullOrWhiteSpace(value) && !value.Contains('\0') && Encoding.UTF8.GetByteCount(value) <= limit;
}
