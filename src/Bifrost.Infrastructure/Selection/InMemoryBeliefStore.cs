// =============================================================================
// <copyright file="InMemoryBeliefStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;

using Bifrost.Abstractions;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Primitives;
using Bifrost.Selection;

using BitFaster.Caching;
using BitFaster.Caching.Lru;

using Microsoft.Extensions.Caching.Hybrid;

namespace Bifrost.Infrastructure.Selection;

/// <summary>
/// In-memory implementation of <see cref="IBeliefStore"/> for testing
/// and lightweight deployments without persistence requirements, with an optional
/// <see cref="HybridCache"/> L2 backing seam.
/// </summary>
/// <remarks>
/// <para>
/// Uses BitFaster's bounded <see cref="ConcurrentLru{K, V}"/> by default (or an unbounded
/// <see cref="ConcurrentDictionary{TKey, TValue}"/> when explicitly opted out) keyed by a value-tuple
/// <c>(string AgentId, string TaskCategory)</c> with ordinal comparison to avoid
/// composite string allocations on lookup and update hot paths.
/// </para>
/// <para>
/// Secondary indices provide O(1) lookup by agent or category, avoiding
/// O(n) scans of all beliefs for common query patterns, and are pruned
/// automatically when entries are evicted.
/// </para>
/// <para>
/// With the optional <see cref="HybridCache"/> seam, point reads and updates are based on the shared
/// entry, and updates for one key are serialized within this instance (the shared write commits
/// before the local copy changes). <see cref="HybridCache"/> exposes no compare-and-swap, so
/// concurrent updates of one key from different instances are last-writer-wins. The list queries
/// (<see cref="GetBeliefsForAgentAsync"/>, <see cref="GetBeliefsForCategoryAsync"/>) report this
/// instance's locally cached beliefs; use <see cref="HybridBeliefStore"/> for shared listings.
/// </para>
/// </remarks>
public sealed class InMemoryBeliefStore : IBeliefStore
{
    private const int StripeCount = 64;

    private static readonly HybridCacheEntryOptions ReadOnlyProbeOptions = new()
    {
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableLocalCacheWrite
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    private readonly ILogger<InMemoryBeliefStore> _logger;
    private readonly IBeliefCache _beliefs;
    private readonly Lock[] _updateLocks = CreateStripeLocks();
    private readonly AsyncMutex[]? _sharedUpdateLocks;
    private readonly HybridCache? _hybridCache;

    /// <summary>
    /// Secondary index mapping agent ID to the set of task categories stored for that agent.
    /// </summary>
    private readonly ConcurrentDictionary<string, HashSet<string>> _byAgent =
        new(Environment.ProcessorCount, 64, StringComparer.Ordinal);

    /// <summary>
    /// Secondary index mapping task category to the set of agent IDs stored for that category.
    /// </summary>
    private readonly ConcurrentDictionary<string, HashSet<string>> _byCategory =
        new(Environment.ProcessorCount, 16, StringComparer.Ordinal);

    private readonly Lock[] _agentLocks = CreateStripeLocks();
    private readonly Lock[] _categoryLocks = CreateStripeLocks();

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryBeliefStore"/> class
    /// using default bounded cache settings.
    /// </summary>
    /// <param name="logger">The logger instance.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="logger"/> is null.
    /// </exception>
    public InMemoryBeliefStore(ILogger<InMemoryBeliefStore> logger)
        : this(logger, null, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryBeliefStore"/> class
    /// with configurable cache options.
    /// </summary>
    /// <param name="logger">The logger instance.</param>
    /// <param name="options">Optional configuration options for bounded cache behavior.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="logger"/> is null.
    /// </exception>
    public InMemoryBeliefStore(
        ILogger<InMemoryBeliefStore> logger,
        IOptions<InMemoryBeliefStoreOptions>? options)
        : this(logger, options, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryBeliefStore"/> class
    /// with configurable cache options and an optional <see cref="HybridCache"/> L2 backing seam.
    /// </summary>
    /// <param name="logger">The logger instance.</param>
    /// <param name="options">Optional configuration options for bounded cache behavior.</param>
    /// <param name="hybridCache">Optional <see cref="HybridCache"/> L2 backing seam.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="logger"/> is null.
    /// </exception>
    public InMemoryBeliefStore(
        ILogger<InMemoryBeliefStore> logger,
        IOptions<InMemoryBeliefStoreOptions>? options,
        HybridCache? hybridCache)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        _logger = logger;
        _hybridCache = hybridCache;
        if (hybridCache is not null)
        {
            _sharedUpdateLocks = CreateSharedStripeLocks();
        }

        var storeOptions = options?.Value ?? new InMemoryBeliefStoreOptions();
        _beliefs = storeOptions.UseBoundedCache
            ? new BitFasterBeliefCache(storeOptions.MaxCapacity, OnBeliefRemoved)
            : new DictionaryBeliefCache();
    }

    internal int CachedBeliefCount => _beliefs.Count;

    /// <inheritdoc/>
    public ValueTask<Result<AgentBelief>> GetBeliefAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);

        var key = (agentId, taskCategory);
        if (_beliefs.TryGet(key, out var belief))
        {
            return new ValueTask<Result<AgentBelief>>(Result<AgentBelief>.Success(belief));
        }

        if (_hybridCache is not null)
        {
            return GetBeliefFromHybridOrCreatePriorAsync(key, cancellationToken);
        }

        belief = GetOrCreateCold(key);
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
        if (_hybridCache is not null)
        {
            return UpdateBeliefWithHybridAsync(key, success, cancellationToken);
        }

        var updated = UpdateInMemory(key, seedBelief: null, success);
        _ = updated;
        return new ValueTask<Result<Unit>>(Result<Unit>.Success(Unit.Value));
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

        using var categoriesLease = RentSetSnapshot(categorySet, GetAgentIndexLock(agentId));
        if (categoriesLease.IsEmpty)
        {
            return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
        }

        var categories = categoriesLease.Span;
        var beliefs = new List<AgentBelief>(categories.Length);
        for (var i = 0; i < categories.Length; i++)
        {
            if (_beliefs.TryGet((agentId, categories[i]), out var belief))
            {
                beliefs.Add(belief);
            }
        }

        return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
            Result<IReadOnlyList<AgentBelief>>.Success(beliefs));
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

        using var agentsLease = RentSetSnapshot(agentSet, GetCategoryIndexLock(taskCategory));
        if (agentsLease.IsEmpty)
        {
            return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
                Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>()));
        }

        var agents = agentsLease.Span;
        var beliefs = new List<AgentBelief>(agents.Length);
        for (var i = 0; i < agents.Length; i++)
        {
            if (_beliefs.TryGet((agents[i], taskCategory), out var belief))
            {
                beliefs.Add(belief);
            }
        }

        return new ValueTask<Result<IReadOnlyList<AgentBelief>>>(
            Result<IReadOnlyList<AgentBelief>>.Success(beliefs));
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
        if (_hybridCache is not null)
        {
            return SaveToHybridAsync(key, belief, cancellationToken);
        }

        SaveInMemory(key, belief);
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
        return _beliefs.TryGet((agentId, taskCategory), out belief);
    }

    private static PooledArrayLease<string> RentSetSnapshot(HashSet<string> set, Lock indexLock)
    {
        lock (indexLock)
        {
            int count = set.Count;
            if (count == 0)
            {
                return default;
            }

            var lease = PooledArrayLease<string>.Rent(count);
            set.CopyTo(lease.RawArray, 0);
            return lease;
        }
    }

    private static string FormatHybridKey(string agentId, string taskCategory) =>
        $"belief:{agentId.Length}:{agentId}:{taskCategory}";

    private static Lock[] CreateStripeLocks()
    {
        var locks = new Lock[StripeCount];
        for (var i = 0; i < locks.Length; i++)
        {
            locks[i] = new Lock();
        }

        return locks;
    }

    private static AsyncMutex[] CreateSharedStripeLocks()
    {
        var locks = new AsyncMutex[StripeCount];
        for (var i = 0; i < locks.Length; i++)
        {
            locks[i] = new AsyncMutex();
        }

        return locks;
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
        return new AgentBelief
        {
            AgentId = agentId,
            TaskCategory = taskCategory,
            Alpha = success ? AgentBelief.DefaultPriorAlpha + 1.0 : AgentBelief.DefaultPriorAlpha,
            Beta = success ? AgentBelief.DefaultPriorBeta : AgentBelief.DefaultPriorBeta + 1.0,
            ObservationCount = 1,
        };
    }

    private static AgentBelief ComputeUpdatedBelief(
        (string AgentId, string TaskCategory) key,
        AgentBelief? current,
        bool success)
    {
        if (current is null)
        {
            return CreateUpdatedPrior(key.AgentId, key.TaskCategory, success);
        }

        return success ? current.WithSuccess() : current.WithFailure();
    }

    private async ValueTask<Result<AgentBelief>> GetBeliefFromHybridOrCreatePriorAsync(
        (string AgentId, string TaskCategory) key,
        CancellationToken cancellationToken)
    {
        var cache = _hybridCache ?? throw new InvalidOperationException("HybridCache is not configured.");
        var l2Belief = await cache.GetOrCreateAsync<AgentBelief?>(
            FormatHybridKey(key.AgentId, key.TaskCategory),
            static _ => ValueTask.FromResult<AgentBelief?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (l2Belief is not null)
        {
            SaveInMemoryIfMissing(key, l2Belief, out var activeBelief);
            return Result<AgentBelief>.Success(activeBelief);
        }

        return Result<AgentBelief>.Success(AgentBelief.CreatePrior(key.AgentId, key.TaskCategory));
    }

    private async ValueTask<Result<Unit>> UpdateBeliefWithHybridAsync(
        (string AgentId, string TaskCategory) key,
        bool success,
        CancellationToken cancellationToken)
    {
        var cache = _hybridCache ?? throw new InvalidOperationException("HybridCache is not configured.");
        using var lease = await GetSharedStripeLock(key).AcquireAsync(cancellationToken);
        var hybridKey = FormatHybridKey(key.AgentId, key.TaskCategory);

        var current = await cache.GetOrCreateAsync<AgentBelief?>(
            hybridKey,
            static _ => ValueTask.FromResult<AgentBelief?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (current is null)
        {
            _beliefs.TryGet(key, out current);
        }

        var updated = ComputeUpdatedBelief(key, current, success);
        await cache.SetAsync(hybridKey, updated, cancellationToken: cancellationToken);
        SaveInMemory(key, updated);

        return Result<Unit>.Success(Unit.Value);
    }

    private async ValueTask<Result<Unit>> SaveToHybridAsync(
        (string AgentId, string TaskCategory) key,
        AgentBelief belief,
        CancellationToken cancellationToken)
    {
        var cache = _hybridCache ?? throw new InvalidOperationException("HybridCache is not configured.");
        using var lease = await GetSharedStripeLock(key).AcquireAsync(cancellationToken);
        await cache.SetAsync(
            FormatHybridKey(belief.AgentId, belief.TaskCategory),
            belief,
            cancellationToken: cancellationToken);
        SaveInMemory(key, belief);

        return Result<Unit>.Success(Unit.Value);
    }

    private AgentBelief UpdateInMemory(
        (string AgentId, string TaskCategory) key,
        AgentBelief? seedBelief,
        bool success)
    {
        bool added;
        AgentBelief updated;

        lock (GetStripeLock(key))
        {
            updated = UpsertBeliefLocked(key, seedBelief, success, out added);
        }

        if (added)
        {
            AddToIndicesTracked(key);
        }

        return updated;
    }

    private AgentBelief UpsertBeliefLocked(
        (string AgentId, string TaskCategory) key,
        AgentBelief? seedBelief,
        bool success,
        out bool added)
    {
        if (_beliefs.TryGet(key, out var existing))
        {
            var next = success ? existing.WithSuccess() : existing.WithFailure();
            if (_beliefs.TryUpdate(key, next))
            {
                added = false;
                return next;
            }

            _beliefs.AddOrUpdate(key, next);
            added = true;
            return next;
        }

        var created = ComputeUpdatedBelief(key, seedBelief, success);
        _beliefs.AddOrUpdate(key, created);
        added = true;
        return created;
    }

    private void SaveInMemory((string AgentId, string TaskCategory) key, AgentBelief belief)
    {
        var added = false;

        lock (GetStripeLock(key))
        {
            if (!_beliefs.TryUpdate(key, belief))
            {
                _beliefs.AddOrUpdate(key, belief);
                added = true;
            }
        }

        if (added)
        {
            AddToIndicesTracked(key);
        }
    }

    private void SaveInMemoryIfMissing(
        (string AgentId, string TaskCategory) key,
        AgentBelief candidate,
        out AgentBelief activeBelief)
    {
        var added = false;

        lock (GetStripeLock(key))
        {
            if (_beliefs.TryGet(key, out var existing))
            {
                activeBelief = existing;
            }
            else
            {
                activeBelief = candidate;
                _beliefs.AddOrUpdate(key, candidate);
                added = true;
            }
        }

        if (added)
        {
            AddToIndicesTracked(key);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Lock GetStripeLock((string AgentId, string TaskCategory) key)
    {
        var index = (uint)AgentCategoryKeyComparer.Instance.GetHashCode(key) % StripeCount;
        return _updateLocks[index];
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private AgentBelief GetOrCreateCold((string AgentId, string TaskCategory) key)
    {
        AgentBelief belief;
        var added = false;

        lock (GetStripeLock(key))
        {
            if (!_beliefs.TryGet(key, out belief))
            {
                belief = AgentBelief.CreatePrior(key.AgentId, key.TaskCategory);
                _beliefs.AddOrUpdate(key, belief);
                added = true;
            }
        }

        if (added)
        {
            AddToIndicesTracked(key);
        }

        return belief;
    }

    private AsyncMutex GetSharedStripeLock((string AgentId, string TaskCategory) key)
    {
        var locks = _sharedUpdateLocks ?? throw new InvalidOperationException("Shared update locks are not configured.");
        var index = (uint)AgentCategoryKeyComparer.Instance.GetHashCode(key) % StripeCount;
        return locks[index];
    }

    /// <summary>
    /// Adds index entries for a newly cached belief, then prunes them again if the bounded cache
    /// evicted the key before the entries were added (the eviction callback found nothing to remove),
    /// so index membership keeps following cache membership.
    /// </summary>
    private void AddToIndicesTracked((string AgentId, string TaskCategory) key)
    {
        AddToIndices(key.AgentId, key.TaskCategory);
        if (!_beliefs.TryGet(key, out _))
        {
            OnBeliefRemoved(key);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Lock GetAgentIndexLock(string agentId) =>
        _agentLocks[(uint)agentId.GetHashCode(StringComparison.Ordinal) % StripeCount];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Lock GetCategoryIndexLock(string taskCategory) =>
        _categoryLocks[(uint)taskCategory.GetHashCode(StringComparison.Ordinal) % StripeCount];

    private void AddToIndices(string agentId, string taskCategory)
    {
        lock (GetAgentIndexLock(agentId))
        {
            var agentCategories = _byAgent.GetOrAdd(
                agentId,
                static _ => new HashSet<string>(1, StringComparer.Ordinal));
            agentCategories.Add(taskCategory);
        }

        lock (GetCategoryIndexLock(taskCategory))
        {
            var categoryAgents = _byCategory.GetOrAdd(
                taskCategory,
                static _ => new HashSet<string>(4, StringComparer.Ordinal));
            categoryAgents.Add(agentId);
        }
    }

    private void OnBeliefRemoved((string AgentId, string TaskCategory) key)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug(
                "Evicted belief for agent {AgentId} and category {TaskCategory}",
                key.AgentId,
                key.TaskCategory);
        }

        PruneIndexUnderLock(GetAgentIndexLock(key.AgentId), key, _byAgent, key.AgentId, key.TaskCategory);
        PruneIndexUnderLock(GetCategoryIndexLock(key.TaskCategory), key, _byCategory, key.TaskCategory, key.AgentId);
    }

    private void PruneIndexUnderLock(
        Lock indexLock,
        (string AgentId, string TaskCategory) beliefKey,
        ConcurrentDictionary<string, HashSet<string>> index,
        string outerKey,
        string memberToRemove)
    {
        lock (indexLock)
        {
            if (_beliefs.TryGet(beliefKey, out _) || !index.TryGetValue(outerKey, out var members))
            {
                return;
            }

            members.Remove(memberToRemove);
            if (members.Count == 0)
            {
                index.TryRemove(outerKey, out _);
            }
        }
    }

    private interface IBeliefCache
    {
        int Count { get; }

        bool TryGet((string AgentId, string TaskCategory) key, out AgentBelief belief);

        bool TryUpdate((string AgentId, string TaskCategory) key, AgentBelief belief);

        void AddOrUpdate((string AgentId, string TaskCategory) key, AgentBelief belief);
    }

    private sealed class DictionaryBeliefCache : IBeliefCache
    {
        private readonly ConcurrentDictionary<(string AgentId, string TaskCategory), AgentBelief> _cache =
            new(Environment.ProcessorCount, 64, AgentCategoryKeyComparer.Instance);

        public int Count => _cache.Count;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGet((string AgentId, string TaskCategory) key, out AgentBelief belief)
        {
            return _cache.TryGetValue(key, out belief!);
        }

        public bool TryUpdate((string AgentId, string TaskCategory) key, AgentBelief belief)
        {
            if (_cache.ContainsKey(key))
            {
                _cache[key] = belief;
                return true;
            }

            return false;
        }

        public void AddOrUpdate((string AgentId, string TaskCategory) key, AgentBelief belief)
        {
            _cache[key] = belief;
        }
    }

    private sealed class BitFasterBeliefCache : IBeliefCache
    {
        private readonly ICache<(string AgentId, string TaskCategory), AgentBelief> _cache;
        private readonly Action<(string AgentId, string TaskCategory)> _onRemoved;

        public BitFasterBeliefCache(int capacity, Action<(string AgentId, string TaskCategory)> onRemoved)
        {
            _onRemoved = onRemoved;
            _cache = new ConcurrentLruBuilder<(string AgentId, string TaskCategory), AgentBelief>()
                .WithConcurrencyLevel(Environment.ProcessorCount)
                .WithCapacity(capacity)
                .WithKeyComparer(AgentCategoryKeyComparer.Instance)
                .WithMetrics()
                .Build();

            if (_cache.Events is { HasValue: true, Value: { } events })
            {
                events.ItemRemoved += HandleItemRemoved;
            }
        }

        public int Count => _cache.Count;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGet((string AgentId, string TaskCategory) key, out AgentBelief belief)
        {
            return _cache.TryGet(key, out belief!);
        }

        public bool TryUpdate((string AgentId, string TaskCategory) key, AgentBelief belief)
        {
            return _cache.TryUpdate(key, belief);
        }

        public void AddOrUpdate((string AgentId, string TaskCategory) key, AgentBelief belief)
        {
            _cache.AddOrUpdate(key, belief);
        }

        private void HandleItemRemoved(object? sender, ItemRemovedEventArgs<(string AgentId, string TaskCategory), AgentBelief> args)
        {
            if (args.Reason is ItemRemovedReason.Evicted
                or ItemRemovedReason.Removed
                or ItemRemovedReason.Cleared
                or ItemRemovedReason.Trimmed)
            {
                _onRemoved(args.Key);
            }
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
            return unchecked((obj.AgentId.GetHashCode(StringComparison.Ordinal) * 397)
                ^ obj.TaskCategory.GetHashCode(StringComparison.Ordinal));
        }
    }
}
