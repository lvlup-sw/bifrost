// =============================================================================
// <copyright file="ContextualAgentSelector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;

using Bifrost.Abstractions;
using Bifrost.Primitives;
using Bifrost.Selection;

namespace Bifrost.Infrastructure.Selection;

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
    private readonly Lock? _randomLock;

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
        if (randomSeed.HasValue)
        {
            _random = new Random(randomSeed.Value);
            _randomLock = new Lock();
        }
        else
        {
            _random = Random.Shared;
            _randomLock = null;
        }
    }

    /// <inheritdoc/>
    public Task<Result<AgentSelection>> SelectAgentAsync(
        AgentSelectionContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context, nameof(context));

        var features = _featureExtractor.ExtractFeatures(context);
        if (context.AvailableAgents.Count == 0)
        {
            return NoCandidatesTask;
        }

        var categoryName = TaskCategoryNames.ToName(features.Category);
        BetaSampler.PrepareExclusions(context.ExcludedAgents, out var smallExcluded, out var excludedSet);

        if (_beliefStore is InMemoryBeliefStore inMemoryStore)
        {
            return SelectFromInMemoryStore(
                inMemoryStore,
                context.AvailableAgents,
                smallExcluded,
                excludedSet,
                features,
                categoryName);
        }

        return SelectFromGenericStoreAsync(
            context.AvailableAgents,
            smallExcluded,
            excludedSet,
            features,
            categoryName,
            cancellationToken);
    }

    /// <inheritdoc/>
    /// <remarks>The belief store decides how to apply the credit; <c>PostgresBeliefStore</c> does it as one atomic increment.</remarks>
    public async Task<Result<Unit>> RecordOutcomeAsync(
        string agentId,
        string taskCategory,
        AgentOutcome outcome,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId, nameof(agentId));
        ArgumentNullException.ThrowIfNull(taskCategory, nameof(taskCategory));
        ArgumentNullException.ThrowIfNull(outcome, nameof(outcome));

        return await _beliefStore.ApplyOutcomeAsync(agentId, taskCategory, outcome, cancellationToken);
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

        var theta = SampleBeta(alpha, beta);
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

            var beliefTask = _beliefStore.GetBeliefAsync(agentId, categoryName, cancellationToken);
            if (!beliefTask.IsCompleted)
            {
                return await SelectFromGenericStorePendingAsync(
                    available,
                    i,
                    agentId,
                    beliefTask,
                    smallExcluded,
                    excludedSet,
                    features,
                    categoryName,
                    bestAgentId,
                    bestTheta,
                    bestObservationCount,
                    cancellationToken);
            }

            var beliefResult = await beliefTask;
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

    private async Task<Result<AgentSelection>> SelectFromGenericStorePendingAsync(
        IReadOnlyList<string> available,
        int firstPendingIndex,
        string firstPendingAgentId,
        ValueTask<Result<AgentBelief>> firstPendingTask,
        IReadOnlyList<string>? smallExcluded,
        IReadOnlySet<string>? excludedSet,
        TaskFeatures features,
        string categoryName,
        string? bestAgentId,
        double bestTheta,
        int bestObservationCount,
        CancellationToken cancellationToken)
    {
        var maxRemaining = available.Count - firstPendingIndex;
        var rentedTasks = ArrayPool<ValueTask<Result<AgentBelief>>>.Shared.Rent(maxRemaining);
        var rentedAgents = ArrayPool<string>.Shared.Rent(maxRemaining);
        var pendingCount = 0;

        try
        {
            rentedAgents[0] = firstPendingAgentId;
            rentedTasks[0] = firstPendingTask;
            pendingCount = 1;

            ExceptionDispatchInfo? firstFailure = null;
            try
            {
                for (var i = firstPendingIndex + 1; i < available.Count; i++)
                {
                    var agentId = available[i];
                    if (BetaSampler.IsExcluded(agentId, smallExcluded, excludedSet))
                    {
                        continue;
                    }

                    var pendingTask = _beliefStore.GetBeliefAsync(agentId, categoryName, cancellationToken);
                    rentedAgents[pendingCount] = agentId;
                    rentedTasks[pendingCount] = pendingTask;
                    pendingCount++;
                }
            }
            catch (Exception ex)
            {
                firstFailure = ExceptionDispatchInfo.Capture(ex);
            }

            for (var p = 0; p < pendingCount; p++)
            {
                try
                {
                    var beliefResult = await rentedTasks[p];
                    if (firstFailure is null)
                    {
                        SampleGenericCandidate(
                            rentedAgents[p],
                            beliefResult,
                            features,
                            ref bestAgentId,
                            ref bestTheta,
                            ref bestObservationCount);
                    }
                }
                catch (Exception ex)
                {
                    firstFailure ??= ExceptionDispatchInfo.Capture(ex);
                }
            }

            firstFailure?.Throw();
        }
        finally
        {
            Array.Clear(rentedTasks, 0, pendingCount);
            Array.Clear(rentedAgents, 0, pendingCount);
            ArrayPool<ValueTask<Result<AgentBelief>>>.Shared.Return(rentedTasks);
            ArrayPool<string>.Shared.Return(rentedAgents);
        }

        return BuildSelectionResult(bestAgentId!, features, bestTheta, bestObservationCount);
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

        var theta = SampleBeta(belief.Alpha, belief.Beta);
        if (theta > bestTheta || bestAgentId is null)
        {
            bestTheta = theta;
            bestAgentId = agentId;
            bestObservationCount = belief.ObservationCount;
        }
    }

    private double SampleBeta(double alpha, double beta)
    {
        if (_randomLock is null)
        {
            return BetaSampler.SampleBeta(_random, alpha, beta);
        }

        using (_randomLock.EnterScope())
        {
            return BetaSampler.SampleBeta(_random, alpha, beta);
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
