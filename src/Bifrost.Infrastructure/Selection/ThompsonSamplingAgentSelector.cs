// =============================================================================
// <copyright file="ThompsonSamplingAgentSelector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;

using Microsoft.Extensions.Logging;

using Bifrost.Abstractions;
using Bifrost.Primitives;
using Bifrost.Selection;

namespace Bifrost.Infrastructure.Selection;

/// <summary>
/// Thompson Sampling implementation of <see cref="IAgentSelector"/> for
/// contextual bandit-based agent selection.
/// </summary>
/// <remarks>
/// <para>
/// Uses Beta-Bernoulli Thompson Sampling to balance exploration and exploitation
/// when selecting agents for task execution. Each (agent, task category) pair
/// maintains a Beta distribution belief that is updated based on observed outcomes.
/// </para>
/// </remarks>
public sealed class ThompsonSamplingAgentSelector : IAgentSelector
{
    private static readonly Task<Result<AgentSelection>> NoCandidatesTask =
        Task.FromResult(Result<AgentSelection>.Failure(Error.Create(
            ErrorType.Validation,
            "SELECTOR_NO_CANDIDATES",
            "No available agents after applying exclusions")));

    private readonly IBeliefStore _beliefStore;
    private readonly ITaskCategoryClassifier _classifier;
    private readonly ILogger<ThompsonSamplingAgentSelector> _logger;
    private readonly Random _random;
    private readonly Lock? _randomLock;

    /// <summary>
    /// Initializes a new instance of the <see cref="ThompsonSamplingAgentSelector"/> class.
    /// </summary>
    /// <param name="beliefStore">The belief store for persisting agent beliefs.</param>
    /// <param name="classifier">The task category classifier.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="randomSeed">Optional seed for reproducible sampling.</param>
    public ThompsonSamplingAgentSelector(
        IBeliefStore beliefStore,
        ITaskCategoryClassifier classifier,
        ILogger<ThompsonSamplingAgentSelector> logger,
        int? randomSeed = null)
    {
        ArgumentNullException.ThrowIfNull(beliefStore);
        ArgumentNullException.ThrowIfNull(classifier);
        ArgumentNullException.ThrowIfNull(logger);
        _beliefStore = beliefStore;
        _classifier = classifier;
        _logger = logger;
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
        ArgumentNullException.ThrowIfNull(context);

        var available = context.AvailableAgents;
        var availableCount = available.Count;
        if (availableCount == 0)
        {
            return NoCandidatesTask;
        }

        var taskCategory = _classifier.Classify(context.TaskDescription);
        var categoryName = TaskCategoryNames.ToName(taskCategory);

        BetaSampler.PrepareExclusions(context.ExcludedAgents, out var smallExcluded, out var excludedSet);

        if (_beliefStore is InMemoryBeliefStore inMemoryStore)
        {
            return SelectFromInMemoryStore(
                inMemoryStore,
                available,
                smallExcluded,
                excludedSet,
                taskCategory,
                categoryName);
        }

        return SelectFromGenericStoreAsync(
            available,
            smallExcluded,
            excludedSet,
            taskCategory,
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
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);
        ArgumentNullException.ThrowIfNull(outcome);

        return await _beliefStore
            .UpdateBeliefAsync(agentId, taskCategory, outcome.Success, cancellationToken);
    }

    private Task<Result<AgentSelection>> SelectFromInMemoryStore(
        InMemoryBeliefStore inMemoryStore,
        IReadOnlyList<string> available,
        IReadOnlyList<string>? smallExcluded,
        IReadOnlySet<string>? excludedSet,
        TaskCategory taskCategory,
        string categoryName)
    {
        string? bestAgentId = null;
        var bestTheta = double.MinValue;
        var bestObservationCount = 0;
        var candidateCount = 0;

        if (smallExcluded is null && excludedSet is null)
        {
            if (available is List<string> list)
            {
                var span = CollectionsMarshal.AsSpan(list);
                candidateCount = span.Length;
                for (var i = 0; i < span.Length; i++)
                {
                    var agentId = span[i];
                    SampleInMemoryCandidate(
                        inMemoryStore,
                        agentId,
                        categoryName,
                        ref bestAgentId,
                        ref bestTheta,
                        ref bestObservationCount);
                }
            }
            else if (available is string[] array)
            {
                candidateCount = array.Length;
                for (var i = 0; i < array.Length; i++)
                {
                    var agentId = array[i];
                    SampleInMemoryCandidate(
                        inMemoryStore,
                        agentId,
                        categoryName,
                        ref bestAgentId,
                        ref bestTheta,
                        ref bestObservationCount);
                }
            }
            else
            {
                var total = available.Count;
                candidateCount = total;
                for (var i = 0; i < total; i++)
                {
                    var agentId = available[i];
                    SampleInMemoryCandidate(
                        inMemoryStore,
                        agentId,
                        categoryName,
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

                candidateCount++;
                SampleInMemoryCandidate(
                    inMemoryStore,
                    agentId,
                    categoryName,
                    ref bestAgentId,
                    ref bestTheta,
                    ref bestObservationCount);
            }
        }

        if (bestAgentId is null)
        {
            return NoCandidatesTask;
        }

        return Task.FromResult(BuildSelectionResult(
            bestAgentId,
            taskCategory,
            categoryName,
            bestTheta,
            bestObservationCount,
            candidateCount));
    }

    private void SampleInMemoryCandidate(
        InMemoryBeliefStore inMemoryStore,
        string agentId,
        string categoryName,
        ref string? bestAgentId,
        ref double bestTheta,
        ref int bestObservationCount)
    {
        double alpha;
        double beta;
        int obsCount;

        if (inMemoryStore.TryGetBelief(agentId, categoryName, out var belief))
        {
            alpha = belief.Alpha;
            beta = belief.Beta;
            obsCount = belief.ObservationCount;
        }
        else
        {
            alpha = AgentBelief.DefaultPriorAlpha;
            beta = AgentBelief.DefaultPriorBeta;
            obsCount = 0;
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
        TaskCategory taskCategory,
        string categoryName,
        CancellationToken cancellationToken)
    {
        string? bestAgentId = null;
        var bestTheta = double.MinValue;
        var bestObservationCount = 0;
        var candidateCount = 0;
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
                    taskCategory,
                    categoryName,
                    bestAgentId,
                    bestTheta,
                    bestObservationCount,
                    candidateCount,
                    cancellationToken);
            }

            candidateCount++;
            var beliefResult = await beliefTask;
            SampleBeliefResult(
                agentId,
                beliefResult,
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

        return BuildSelectionResult(
            bestAgentId,
            taskCategory,
            categoryName,
            bestTheta,
            bestObservationCount,
            candidateCount);
    }

    private async Task<Result<AgentSelection>> SelectFromGenericStorePendingAsync(
        IReadOnlyList<string> available,
        int firstPendingIndex,
        string firstPendingAgentId,
        ValueTask<Result<AgentBelief>> firstPendingTask,
        IReadOnlyList<string>? smallExcluded,
        IReadOnlySet<string>? excludedSet,
        TaskCategory taskCategory,
        string categoryName,
        string? bestAgentId,
        double bestTheta,
        int bestObservationCount,
        int sampledCount,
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
                        SampleBeliefResult(
                            rentedAgents[p],
                            beliefResult,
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

        var totalCandidates = sampledCount + pendingCount;
        return BuildSelectionResult(
            bestAgentId!,
            taskCategory,
            categoryName,
            bestTheta,
            bestObservationCount,
            totalCandidates);
    }

    private void SampleBeliefResult(
        string agentId,
        Result<AgentBelief> beliefResult,
        ref string? bestAgentId,
        ref double bestTheta,
        ref int bestObservationCount)
    {
        double alpha;
        double beta;
        int obsCount;

        if (beliefResult.IsSuccess)
        {
            var belief = beliefResult.Value;
            alpha = belief.Alpha;
            beta = belief.Beta;
            obsCount = belief.ObservationCount;
        }
        else
        {
            alpha = AgentBelief.DefaultPriorAlpha;
            beta = AgentBelief.DefaultPriorBeta;
            obsCount = 0;
        }

        var theta = SampleBeta(alpha, beta);
        if (theta > bestTheta || bestAgentId is null)
        {
            bestTheta = theta;
            bestAgentId = agentId;
            bestObservationCount = obsCount;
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

    private Result<AgentSelection> BuildSelectionResult(
        string bestAgentId,
        TaskCategory taskCategory,
        string categoryName,
        double bestTheta,
        int bestObservationCount,
        int candidateCount)
    {
        var confidence = Math.Min(1.0, bestObservationCount / 20.0);

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug(
                "Selected agent {AgentId} for category {TaskCategory} with theta {Theta:F4} and confidence {Confidence:F2} from {CandidateCount} candidates",
                bestAgentId,
                categoryName,
                bestTheta,
                confidence,
                candidateCount);
        }

        return Result<AgentSelection>.Success(new AgentSelection
        {
            SelectedAgentId = bestAgentId,
            TaskCategory = taskCategory,
            SampledTheta = bestTheta,
            SelectionConfidence = confidence,
        });
    }
}
