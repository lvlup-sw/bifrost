using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Collections;
using Bifrost.Durable.Workflow.Effects;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Projects the complete effect manifest from a pinned executable and its immutable input.</summary>
public interface IWorkerEffectPlan
{
    /// <summary>Returns the exact expected effect intents, or null when the plan cannot be established.</summary>
    /// <remarks>Only a definitively effect-free job returns an empty manifest. The projection must be deterministic and local.</remarks>
    IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request);

    /// <summary>Names the single occurrence explicitly selected by the pinned job for compensation.</summary>
    /// <remarks>Null leaves the visit without a compensation binding. The projection must use the immutable activation and input.</remarks>
    WorkflowEffectKey? SelectCompensableEffect(IsolatedWorkerRequest request) => null;
}

/// <summary>Permits a new attempt only after the effect journal proves the full deployed effect plan safe to retry.</summary>
public sealed class JournalWorkerEffectReconciler(WorkflowEffectJournal journal, IWorkerEffectPlan plan) : IWorkerEffectReconciler
{
    private const int MaxEffects = 500;

    /// <inheritdoc/>
    public async ValueTask<WorkerEffectDecision> ReconcileAsync(
        WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(claim);
        ArgumentNullException.ThrowIfNull(request);
        var expected = plan.Describe(request);
        if (request.Address != claim.Address || expected is null || expected.Count > MaxEffects)
        {
            return WorkerEffectDecision.Unknown;
        }

        var intents = new Dictionary<WorkflowEffectKey, WorkflowEffectIntent>();
        foreach (var effect in expected)
        {
            if (effect.Key.OccurrenceId != request.EffectId || !intents.TryAdd(effect.Key, effect))
            {
                return WorkerEffectDecision.Unknown;
            }
        }

        var actual = await journal.ReadForSupervisionAsync(context, new WorkflowEffectClaim(claim.Address, claim.WorkId, claim.LeaseId),
            intents.Count, cancellationToken);
        if (actual is null || actual.Count != intents.Count || actual.Any((claim, intents), static (state, effect) => effect.WorkId != state.claim.WorkId || effect.Intent is not { } intent || !state.intents.Remove(intent.Key, out var expectedIntent) ||
                intent != expectedIntent))
        {
            return WorkerEffectDecision.Unknown;
        }

        if (actual.Any(effect => effect.Observation is WorkflowEffectObservation.Applied))
        {
            return WorkerEffectDecision.Occurred;
        }

        return actual.All(effect => effect.Observation is WorkflowEffectObservation.ProvenNotApplied proof &&
                proof.SendRevision == effect.LastSendRevision && effect.ReplayUntil > effect.CreatedAt + effect.Age)
            ? WorkerEffectDecision.SafeToRetry : WorkerEffectDecision.Unknown;
    }
}

/// <summary>Registers the supervisor's adapter to the durable effect journal.</summary>
public static class JournalWorkerEffectRegistration
{
    /// <summary>Uses the durable journal and an explicitly registered pinned application effect plan.</summary>
    public static IServiceCollection AddBifrostJournalWorkerEffectReconciliation(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IWorkerEffectReconciler, JournalWorkerEffectReconciler>();
        return services;
    }
}
