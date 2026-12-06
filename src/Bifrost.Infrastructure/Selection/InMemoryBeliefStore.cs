// =============================================================================
// <copyright file="InMemoryBeliefStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

using Microsoft.Extensions.Logging;

using Strategos.Abstractions;
using Strategos.Primitives;
using Strategos.Selection;

namespace Strategos.Infrastructure.Selection;

/// <summary>
/// In-memory implementation of <see cref="IBeliefStore"/> for testing
/// and lightweight deployments without persistence requirements.
/// </summary>
/// <remarks>
/// <para>
/// Uses a <see cref="ConcurrentDictionary{TKey, TValue}"/> keyed by a value-tuple
/// <c>(string AgentId, string TaskCategory)</c> with ordinal comparison to avoid
/// composite string allocations on lookup and update hot paths.
/// </para>
/// <para>
/// Secondary indices provide O(1) lookup by agent or category, avoiding
/// O(n) scans of all beliefs for common query patterns.
/// </para>
/// </remarks>
public sealed class InMemoryBeliefStore : IBeliefStore
{
    private readonly ILogger<InMemoryBeliefStore> _logger;

    private readonly ConcurrentDictionary<(string AgentId, string TaskCategory), AgentBelief> _beliefs =
        new(AgentCategoryKeyComparer.Instance);

    /// <summary>
    /// Secondary index mapping agent ID to the set of task categories stored for that agent.
    /// </summary>
    private readonly ConcurrentDictionary<string, HashSet<string>> _byAgent =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Secondary index mapping task category to the set of agent IDs stored for that category.
    /// </summary>
    private readonly ConcurrentDictionary<string, HashSet<string>> _byCategory =
        new(StringComparer.Ordinal);

    private readonly object _agentLock = new();
    private readonly object _categoryLock = new();

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryBeliefStore"/> class.
    /// </summary>
    /// <param name="logger">The logger instance.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="logger"/> is null.
    /// </exception>
    public InMemoryBeliefStore(ILogger<InMemoryBeliefStore> logger)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        _logger = logger;
    }

    /// <inheritdoc/>
    public ValueTask<Result<AgentBelief>> GetBeliefAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);

        var key = (agentId, taskCategory);
        if (!_beliefs.TryGetValue(key, out var belief))
        {
            belief = GetOrCreateCold(key);
        }

        return new ValueTask<Result<AgentBelief>>(Result<AgentBelief>.Success(belief));
    }

    /// <inheritdoc/>
    public ValueTask<Result<Unit>> UpdateBeliefAsync(
        string agentId,
        string taskCategory,
        bool success,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);

        var key = (agentId, taskCategory);
        while (_beliefs.TryGetValue(key, out var existing))
        {
            var updated = success ? existing.WithSuccess() : existing.WithFailure();
            if (_beliefs.TryUpdate(key, updated, existing))
            {
                return new ValueTask<Result<Unit>>(Result<Unit>.Success(Unit.Value));
            }
        }

        return UpdateBeliefCold(key, success);
    }

    /// <inheritdoc/>
    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
        string agentId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);

        if (!_byAgent.TryGetValue(agentId, out var categorySet))
        {
            return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
        }

        string[] rentedCategories;
        int count;
        lock (_agentLock)
        {
            count = categorySet.Count;
            if (count == 0)
            {
                return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                    Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
            }

            rentedCategories = ArrayPool<string>.Shared.Rent(count);
            categorySet.CopyTo(rentedCategories, 0);
        }

        try
        {
            var beliefs = new List<AgentBelief>(count);
            for (var i = 0; i < count; i++)
            {
                if (_beliefs.TryGetValue((agentId, rentedCategories[i]), out var belief))
                {
                    beliefs.Add(belief);
                }
            }

            return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                Result<IReadOnlyList<AgentBelief>>.Success(beliefs));
        }
        finally
        {
            Array.Clear(rentedCategories, 0, count);
            ArrayPool<string>.Shared.Return(rentedCategories);
        }
    }

    /// <inheritdoc/>
    public ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(taskCategory);

        if (!_byCategory.TryGetValue(taskCategory, out var agentSet))
        {
            return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
        }

        string[] rentedAgents;
        int count;
        lock (_categoryLock)
        {
            count = agentSet.Count;
            if (count == 0)
            {
                return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                    Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
            }

            rentedAgents = ArrayPool<string>.Shared.Rent(count);
            agentSet.CopyTo(rentedAgents, 0);
        }

        try
        {
            var beliefs = new List<AgentBelief>(count);
            for (var i = 0; i < count; i++)
            {
                if (_beliefs.TryGetValue((rentedAgents[i], taskCategory), out var belief))
                {
                    beliefs.Add(belief);
                }
            }

            return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                Result<IReadOnlyList<AgentBelief>>.Success(beliefs));
        }
        finally
        {
            Array.Clear(rentedAgents, 0, count);
            ArrayPool<string>.Shared.Return(rentedAgents);
        }
    }

    /// <inheritdoc/>
    public ValueTask<Result<Unit>> SaveBeliefAsync(
        AgentBelief belief,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(belief);
        ThrowIfInvalidShape(belief.Alpha, "belief.Alpha");
        ThrowIfInvalidShape(belief.Beta, "belief.Beta");

        var key = (belief.AgentId, belief.TaskCategory);
        if (!_beliefs.ContainsKey(key))
        {
            AddToIndices(belief.AgentId, belief.TaskCategory);
        }

        _beliefs[key] = belief;

        return new ValueTask<Result<Unit>>(Result<Unit>.Success(Unit.Value));
    }

    /// <summary>
    /// Attempts a lock-free zero-allocation lookup of an existing belief without materializing priors.
    /// </summary>
    /// <param name="agentId">The agent identifier.</param>
    /// <param name="taskCategory">The task category.</param>
    /// <param name="belief">Receives the stored belief if present.</param>
    /// <returns><c>true</c> if a belief entry exists; otherwise, <c>false</c>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryGetBelief(string agentId, string taskCategory, out AgentBelief belief)
    {
        return _beliefs.TryGetValue((agentId, taskCategory), out belief!);
    }

    private static void ThrowIfInvalidShape(double value, string paramName)
    {
        if (!double.IsFinite(value) || value <= 0.0)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                value,
                "Belief parameters must be finite and positive.");
        }
    }

    private static AgentBelief CreateUpdatedPrior(string agentId, string taskCategory, bool success)
    {
        var prior = AgentBelief.CreatePrior(agentId, taskCategory);
        return success ? prior.WithSuccess() : prior.WithFailure();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private AgentBelief GetOrCreateCold((string AgentId, string TaskCategory) key)
    {
        return _beliefs.GetOrAdd(
            key,
            static (k, store) =>
            {
                store.AddToIndices(k.AgentId, k.TaskCategory);
                return AgentBelief.CreatePrior(k.AgentId, k.TaskCategory);
            },
            this);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private ValueTask<Result<Unit>> UpdateBeliefCold((string AgentId, string TaskCategory) key, bool success)
    {
        _beliefs.AddOrUpdate(
            key,
            static (k, state) =>
            {
                state.Store.AddToIndices(k.AgentId, k.TaskCategory);
                return CreateUpdatedPrior(k.AgentId, k.TaskCategory, state.Success);
            },
            static (_, existing, state) => state.Success ? existing.WithSuccess() : existing.WithFailure(),
            (Store: this, Success: success));

        return new ValueTask<Result<Unit>>(Result<Unit>.Success(Unit.Value));
    }

    private void AddToIndices(string agentId, string taskCategory)
    {
        var agentCategories = _byAgent.GetOrAdd(
            agentId,
            static _ => new HashSet<string>(StringComparer.Ordinal));
        lock (_agentLock)
        {
            agentCategories.Add(taskCategory);
        }

        var categoryAgents = _byCategory.GetOrAdd(
            taskCategory,
            static _ => new HashSet<string>(StringComparer.Ordinal));
        lock (_categoryLock)
        {
            categoryAgents.Add(agentId);
        }
    }

    private sealed class AgentCategoryKeyComparer : IEqualityComparer<(string AgentId, string TaskCategory)>
    {
        internal static readonly AgentCategoryKeyComparer Instance = new();

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals((string AgentId, string TaskCategory) x, (string AgentId, string TaskCategory) y)
        {
            return string.Equals(x.AgentId, y.AgentId, StringComparison.Ordinal)
                && string.Equals(x.TaskCategory, y.TaskCategory, StringComparison.Ordinal);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetHashCode((string AgentId, string TaskCategory) obj)
        {
            return HashCode.Combine(
                StringComparer.Ordinal.GetHashCode(obj.AgentId),
                StringComparer.Ordinal.GetHashCode(obj.TaskCategory));
        }
    }
}
