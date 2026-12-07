// =============================================================================
// <copyright file="ContextualAgentSelector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;

using Strategos.Abstractions;
using Strategos.Primitives;
using Strategos.Selection;

namespace Strategos.Infrastructure.Selection;

/// <summary>
/// Contextual Thompson Sampling implementation of <see cref="IAgentSelector"/> with
/// feature extraction and configurable priors.
/// </summary>
/// <remarks>
/// <para>
/// Extends the basic Thompson Sampling approach with:
/// <list type="bullet">
///   <item><description>Feature extraction via <see cref="ITaskFeatureExtractor"/></description></item>
///   <item><description>Configurable priors via <see cref="IBeliefPriorFactory"/></description></item>
///   <item><description>Partial credit updates via <see cref="AgentBelief.WithOutcome"/></description></item>
///   <item><description>Rich selection diagnostics via <see cref="AgentSelection.Features"/></description></item>
/// </list>
/// </para>
/// </remarks>
public sealed class ContextualAgentSelector : IAgentSelector
{
    private static readonly Task<Result<AgentSelection>> NoCandidatesTask =
        Task.FromResult(Result<AgentSelection>.Failure(Error.Create(
            ErrorType.Validation,
            "SELECTOR_NO_CANDIDATES",
            "No available agents after applying exclusions")));

    private readonly IBeliefStore _beliefStore;
    private readonly ITaskFeatureExtractor _featureExtractor;
    private readonly IBeliefPriorFactory _priorFactory;
    private readonly Random _random;

    /// <summary>
    /// Initializes a new instance of the <see cref="ContextualAgentSelector"/> class.
    /// </summary>
    /// <param name="beliefStore">The belief store for persisting agent beliefs.</param>
    /// <param name="featureExtractor">The feature extractor for task classification.</param>
    /// <param name="priorFactory">The factory for creating prior beliefs.</param>
    /// <param name="randomSeed">Optional seed for reproducible sampling.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when any required parameter is null.
    /// </exception>
    public ContextualAgentSelector(
        IBeliefStore beliefStore,
        ITaskFeatureExtractor featureExtractor,
        IBeliefPriorFactory priorFactory,
        int? randomSeed = null)
    {
        ArgumentNullException.ThrowIfNull(beliefStore, nameof(beliefStore));
        ArgumentNullException.ThrowIfNull(featureExtractor, nameof(featureExtractor));
        ArgumentNullException.ThrowIfNull(priorFactory, nameof(priorFactory));

        _beliefStore = beliefStore;
        _featureExtractor = featureExtractor;
        _priorFactory = priorFactory;
        _random = randomSeed.HasValue ? new Random(randomSeed.Value) : new Random();
    }

    /// <inheritdoc/>
    public Task<Result<AgentSelection>> SelectAgentAsync(
        AgentSelectionContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context, nameof(context));

        var features = _featureExtractor.ExtractFeatures(context);
        var available = context.AvailableAgents;
        if (available.Count == 0)
        {
            return NoCandidatesTask;
        }

        var categoryName = TaskCategoryNames.ToName(features.Category);
        BetaSampler.PrepareExclusions(context.ExcludedAgents, out var smallExcluded, out var excludedSet);

        if (_beliefStore is InMemoryBeliefStore inMemoryStore)
        {
            return SelectFromInMemoryStore(
                inMemoryStore,
                available,
                smallExcluded,
                excludedSet,
                features,
                categoryName);
        }

        return SelectFromGenericStoreAsync(
            available,
            smallExcluded,
            excludedSet,
            features,
            categoryName,
            cancellationToken);
    }

    /// <inheritdoc/>
    public async Task<Result<Unit>> RecordOutcomeAsync(
        string agentId,
        string taskCategory,
        AgentOutcome outcome,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId, nameof(agentId));
        ArgumentNullException.ThrowIfNull(taskCategory, nameof(taskCategory));
        ArgumentNullException.ThrowIfNull(outcome, nameof(outcome));

        var beliefResult = await _beliefStore
            .GetBeliefAsync(agentId, taskCategory, cancellationToken)
            .ConfigureAwait(false);

        var belief = beliefResult.IsSuccess
            ? beliefResult.Value
            : AgentBelief.CreatePrior(agentId, taskCategory);

        var updatedBelief = belief.WithOutcome(outcome);

        return await _beliefStore
            .SaveBeliefAsync(updatedBelief, cancellationToken)
            .ConfigureAwait(false);
    }

    private Task<Result<AgentSelection>> SelectFromInMemoryStore(
        InMemoryBeliefStore inMemoryStore,
        IReadOnlyList<string> available,
        IReadOnlyList<string>? smallExcluded,
        IReadOnlySet<string>? excludedSet,
        TaskFeatures features,
        string categoryName)
    {
        string? bestAgentId = null;
        var bestTheta = double.MinValue;
        var bestObservationCount = 0;
        var defaultFactory = _priorFactory as DefaultBeliefPriorFactory;

        if (smallExcluded is null && excludedSet is null)
        {
            if (available is List<string> list)
            {
                var span = CollectionsMarshal.AsSpan(list);
                for (var i = 0; i < span.Length; i++)
                {
                    SampleInMemoryCandidate(
                        inMemoryStore,
                        defaultFactory,
                        span[i],
                        categoryName,
                        features,
                        ref bestAgentId,
                        ref bestTheta,
                        ref bestObservationCount);
                }
            }
            else if (available is string[] array)
            {
                for (var i = 0; i < array.Length; i++)
                {
                    SampleInMemoryCandidate(
                        inMemoryStore,
                        defaultFactory,
                        array[i],
                        categoryName,
                        features,
                        ref bestAgentId,
                        ref bestTheta,
                        ref bestObservationCount);
                }
            }
            else
            {
                var total = available.Count;
                for (var i = 0; i < total; i++)
                {
                    SampleInMemoryCandidate(
                        inMemoryStore,
                        defaultFactory,
                        available[i],
                        categoryName,
                        features,
                        ref bestAgentId,
                        ref bestTheta,
                        ref bestObservationCount);
                }
            }
        }
        else
        {
            var total = available.Count;
            for (var i = 0; i < total; i++)
            {
                var agentId = available[i];
                if (BetaSampler.IsExcluded(agentId, smallExcluded, excludedSet))
                {
                    continue;
                }

                SampleInMemoryCandidate(
                    inMemoryStore,
                    defaultFactory,
                    agentId,
                    categoryName,
                    features,
                    ref bestAgentId,
                    ref bestTheta,
                    ref bestObservationCount);
            }
        }

        if (bestAgentId is null)
        {
            return NoCandidatesTask;
        }

        return Task.FromResult(BuildSelectionResult(bestAgentId, features, bestTheta, bestObservationCount));
    }

    private void SampleInMemoryCandidate(
        InMemoryBeliefStore inMemoryStore,
        DefaultBeliefPriorFactory? defaultFactory,
        string agentId,
        string categoryName,
        TaskFeatures features,
        ref string? bestAgentId,
        ref double bestTheta,
        ref int bestObservationCount)
    {
        double alpha;
        double beta;
        int obsCount;

        if (inMemoryStore.TryGetBelief(agentId, categoryName, out var belief) && belief.ObservationCount > 0)
        {
            alpha = belief.Alpha;
            beta = belief.Beta;
            obsCount = belief.ObservationCount;
        }
        else if (defaultFactory is not null)
        {
            alpha = defaultFactory.Alpha;
            beta = defaultFactory.Beta;
            obsCount = 0;
        }
        else
        {
            var prior = _priorFactory.CreatePrior(agentId, features);
            alpha = prior.Alpha;
            beta = prior.Beta;
            obsCount = prior.ObservationCount;
        }

        var theta = BetaSampler.SampleBeta(_random, alpha, beta);
        if (theta > bestTheta || bestAgentId is null)
        {
            bestTheta = theta;
            bestAgentId = agentId;
            bestObservationCount = obsCount;
        }
    }

    private async Task<Result<AgentSelection>> SelectFromGenericStoreAsync(
        IReadOnlyList<string> available,
        IReadOnlyList<string>? smallExcluded,
        IReadOnlySet<string>? excludedSet,
        TaskFeatures features,
        string categoryName,
        CancellationToken cancellationToken)
    {
        string? bestAgentId = null;
        var bestTheta = double.MinValue;
        var bestObservationCount = 0;
        var total = available.Count;

        for (var i = 0; i < total; i++)
        {
            var agentId = available[i];
            if (BetaSampler.IsExcluded(agentId, smallExcluded, excludedSet))
            {
                continue;
            }

            var beliefResult = await _beliefStore
                .GetBeliefAsync(agentId, categoryName, cancellationToken)
                .ConfigureAwait(false);

            SampleGenericCandidate(
                agentId,
                beliefResult,
                features,
                ref bestAgentId,
                ref bestTheta,
                ref bestObservationCount);
        }

        if (bestAgentId is null)
        {
            return Result<AgentSelection>.Failure(Error.Create(
                ErrorType.Validation,
                "SELECTOR_NO_CANDIDATES",
                "No available agents after applying exclusions"));
        }

        return BuildSelectionResult(bestAgentId, features, bestTheta, bestObservationCount);
    }

    private void SampleGenericCandidate(
        string agentId,
        Result<AgentBelief> beliefResult,
        TaskFeatures features,
        ref string? bestAgentId,
        ref double bestTheta,
        ref int bestObservationCount)
    {
        AgentBelief belief;
        if (beliefResult.IsSuccess && beliefResult.Value.ObservationCount > 0)
        {
            belief = beliefResult.Value;
        }
        else
        {
            belief = _priorFactory.CreatePrior(agentId, features);
        }

        var theta = BetaSampler.SampleBeta(_random, belief.Alpha, belief.Beta);
        if (theta > bestTheta || bestAgentId is null)
        {
            bestTheta = theta;
            bestAgentId = agentId;
            bestObservationCount = belief.ObservationCount;
        }
    }

    private static Result<AgentSelection> BuildSelectionResult(
        string bestAgentId,
        TaskFeatures features,
        double bestTheta,
        int bestObservationCount)
    {
        var confidence = Math.Min(1.0, bestObservationCount / 20.0);

        return Result<AgentSelection>.Success(new AgentSelection
        {
            SelectedAgentId = bestAgentId,
            TaskCategory = features.Category,
            SampledTheta = bestTheta,
            SelectionConfidence = confidence,
            Features = features,
        });
    }
}
