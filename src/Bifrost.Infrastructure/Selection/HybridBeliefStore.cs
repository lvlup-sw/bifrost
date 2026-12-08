// =============================================================================
// <copyright file="HybridBeliefStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Caching.Hybrid;

using Bifrost.Abstractions;
using Bifrost.Primitives;
using Bifrost.Selection;

namespace Bifrost.Infrastructure.Selection;

/// <summary>
/// <see cref="HybridCache"/>-backed implementation of <see cref="IBeliefStore"/> for a single node:
/// approximate, non-durable Thompson Sampling belief state kept in L1/L2 cache (for example, FusionCache and Redis).
/// </summary>
/// <remarks>
/// <para>
/// <strong>Single-node writes.</strong> Updates for one key are serialized only within this instance.
/// <see cref="HybridCache"/> exposes no transaction, compare-and-swap or atomic increment, and a
/// distributed cache lock cannot fix that (it guards factory execution, not a read-modify-write), so
/// concurrent updates of the same key (or of the same index) from different instances are
/// last-writer-wins: observations and index memberships are lost under cross-instance contention.
/// When more than one node updates beliefs, use <c>PostgresBeliefStore</c> from
/// <c>LevelUp.Bifrost.Durable</c> (<c>AddPostgresBeliefStore</c>), which applies each update as one
/// atomic increment.
/// </para>
/// <para>
/// <strong>Not durable.</strong> Entries are written with an explicit one-year expiration, so beliefs
/// do not reset when the cache's default duration elapses, but the cache may still evict them under
/// memory pressure (for example Redis <c>maxmemory</c> or Dragonfly <c>cache_mode</c>) and loses them
/// with an L1-only cache on restart. Learned priors then fall back to the uninformative prior.
/// </para>
/// <para>
/// Index memberships are written before the belief and rewritten on every write, so a failed or
/// cancelled write never leaves a listed-but-unindexed belief, a retry restores any missing
/// membership, and an index stays live as long as the beliefs it lists.
/// </para>
/// </remarks>
public sealed class HybridBeliefStore : IBeliefStore, IDisposable
{
    private const int StripeCount = 64;

    private static readonly HybridCacheEntryOptions ReadOnlyProbeOptions = new()
    {
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableLocalCacheWrite
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    /// <summary>
    /// The explicit lifetime of a belief or index entry. Beliefs are state, not cache, so they must not
    /// inherit the cache's default duration (15 minutes for <c>AddBifrostFusionCache</c>).
    /// </summary>
    internal static readonly TimeSpan EntryExpiration = TimeSpan.FromDays(365);

    internal static readonly HybridCacheEntryOptions WriteOptions = new()
    {
        Expiration = EntryExpiration,
        LocalCacheExpiration = EntryExpiration,
    };

    private readonly HybridCache _hybridCache;
    private readonly ILogger<HybridBeliefStore> _logger;
    private readonly SemaphoreSlim[] _updateLocks = CreateStripeLocks();
    private readonly SemaphoreSlim _indexLock = new(1, 1);

    /// <summary>
    /// Initializes a new instance of the <see cref="HybridBeliefStore"/> class.
    /// </summary>
    /// <param name="hybridCache">The hybrid cache instance.</param>
    /// <param name="logger">The logger instance.</param>
    [ActivatorUtilitiesConstructor]
    public HybridBeliefStore(
        HybridCache hybridCache,
        ILogger<HybridBeliefStore> logger)
    {
        ArgumentNullException.ThrowIfNull(hybridCache);
        ArgumentNullException.ThrowIfNull(logger);

        _hybridCache = hybridCache;
        _logger = logger;
    }

    /// <inheritdoc/>
    public async ValueTask<Result<AgentBelief>> GetBeliefAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);
        cancellationToken.ThrowIfCancellationRequested();

        var existing = await _hybridCache.GetOrCreateAsync<AgentBelief?>(
            FormatBeliefKey(agentId, taskCategory),
            static _ => ValueTask.FromResult<AgentBelief?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (existing is not null)
        {
            return Result<AgentBelief>.Success(existing);
        }

        return Result<AgentBelief>.Success(AgentBelief.CreatePrior(agentId, taskCategory));
    }

    /// <inheritdoc/>
    public async ValueTask<Result<Unit>> UpdateBeliefAsync(
        string agentId,
        string taskCategory,
        bool success,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        ArgumentNullException.ThrowIfNull(taskCategory);
        cancellationToken.ThrowIfCancellationRequested();

        var gate = GetStripeLock(agentId, taskCategory);
        await gate.WaitAsync(cancellationToken);

        try
        {
            var key = FormatBeliefKey(agentId, taskCategory);
            var existing = await _hybridCache.GetOrCreateAsync<AgentBelief?>(
                key,
                static _ => ValueTask.FromResult<AgentBelief?>(null),
                ReadOnlyProbeOptions,
                cancellationToken: cancellationToken);

            AgentBelief updated;
            if (existing is not null)
            {
                updated = success ? existing.WithSuccess() : existing.WithFailure();
            }
            else
            {
                updated = new AgentBelief
                {
                    AgentId = agentId,
                    TaskCategory = taskCategory,
                    Alpha = success ? AgentBelief.DefaultPriorAlpha + 1.0 : AgentBelief.DefaultPriorAlpha,
                    Beta = success ? AgentBelief.DefaultPriorBeta : AgentBelief.DefaultPriorBeta + 1.0,
                    ObservationCount = 1,
                };
            }

            await EnsureIndexedAsync(agentId, taskCategory, cancellationToken);
            await _hybridCache.SetAsync(key, updated, WriteOptions, cancellationToken: cancellationToken);
        }
        finally
        {
            gate.Release();
        }

        return Result<Unit>.Success(Unit.Value);
    }

    /// <inheritdoc/>
    public async ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
        string agentId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        cancellationToken.ThrowIfCancellationRequested();

        var categories = await _hybridCache.GetOrCreateAsync<string[]?>(
            FormatAgentIndexKey(agentId),
            static _ => ValueTask.FromResult<string[]?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (categories is null || categories.Length == 0)
        {
            return Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>());
        }

        var beliefs = new List<AgentBelief>(categories.Length);
        for (var i = 0; i < categories.Length; i++)
        {
            var belief = await _hybridCache.GetOrCreateAsync<AgentBelief?>(
                FormatBeliefKey(agentId, categories[i]),
                static _ => ValueTask.FromResult<AgentBelief?>(null),
                ReadOnlyProbeOptions,
                cancellationToken: cancellationToken);

            if (belief is not null)
            {
                beliefs.Add(belief);
            }
        }

        return Result<IReadOnlyList<AgentBelief>>.Success(beliefs);
    }

    /// <inheritdoc/>
    public async ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(taskCategory);
        cancellationToken.ThrowIfCancellationRequested();

        var agents = await _hybridCache.GetOrCreateAsync<string[]?>(
            FormatCategoryIndexKey(taskCategory),
            static _ => ValueTask.FromResult<string[]?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (agents is null || agents.Length == 0)
        {
            return Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>());
        }

        var beliefs = new List<AgentBelief>(agents.Length);
        for (var i = 0; i < agents.Length; i++)
        {
            var belief = await _hybridCache.GetOrCreateAsync<AgentBelief?>(
                FormatBeliefKey(agents[i], taskCategory),
                static _ => ValueTask.FromResult<AgentBelief?>(null),
                ReadOnlyProbeOptions,
                cancellationToken: cancellationToken);

            if (belief is not null)
            {
                beliefs.Add(belief);
            }
        }

        return Result<IReadOnlyList<AgentBelief>>.Success(beliefs);
    }

    /// <inheritdoc/>
    public async ValueTask<Result<Unit>> SaveBeliefAsync(
        AgentBelief belief,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(belief);
        ThrowIfInvalidShape(belief.Alpha, "belief.Alpha");
        ThrowIfInvalidShape(belief.Beta, "belief.Beta");
        cancellationToken.ThrowIfCancellationRequested();

        var gate = GetStripeLock(belief.AgentId, belief.TaskCategory);
        await gate.WaitAsync(cancellationToken);

        try
        {
            await EnsureIndexedAsync(belief.AgentId, belief.TaskCategory, cancellationToken);
            await _hybridCache.SetAsync(
                FormatBeliefKey(belief.AgentId, belief.TaskCategory),
                belief,
                WriteOptions,
                cancellationToken: cancellationToken);
        }
        finally
        {
            gate.Release();
        }

        return Result<Unit>.Success(Unit.Value);
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        for (var i = 0; i < _updateLocks.Length; i++)
        {
            _updateLocks[i].Dispose();
        }

        _indexLock.Dispose();
    }

    private static string FormatBeliefKey(string agentId, string taskCategory) =>
        $"belief:{agentId.Length}:{agentId}:{taskCategory}";

    private static string FormatAgentIndexKey(string agentId) =>
        $"belief:idx:agent:{agentId.Length}:{agentId}";

    private static string FormatCategoryIndexKey(string taskCategory) =>
        $"belief:idx:cat:{taskCategory.Length}:{taskCategory}";

    private static SemaphoreSlim[] CreateStripeLocks()
    {
        var locks = new SemaphoreSlim[StripeCount];
        for (var i = 0; i < locks.Length; i++)
        {
            locks[i] = new SemaphoreSlim(1, 1);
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

    private SemaphoreSlim GetStripeLock(string agentId, string taskCategory)
    {
        var hash = unchecked((agentId.GetHashCode(StringComparison.Ordinal) * 397)
            ^ taskCategory.GetHashCode(StringComparison.Ordinal));
        var index = (uint)hash % StripeCount;
        return _updateLocks[index];
    }

    private async ValueTask EnsureIndexedAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken)
    {
        await _indexLock.WaitAsync(cancellationToken);
        try
        {
            await AddToIndexSetAsync(FormatAgentIndexKey(agentId), taskCategory, cancellationToken);
            await AddToIndexSetAsync(FormatCategoryIndexKey(taskCategory), agentId, cancellationToken);
        }
        finally
        {
            _indexLock.Release();
        }

        if (_logger.IsEnabled(LogLevel.Debug))
        {
            _logger.LogDebug(
                "Indexed belief for agent {AgentId} and category {TaskCategory}",
                agentId,
                taskCategory);
        }
    }

    private async ValueTask AddToIndexSetAsync(
        string indexKey,
        string item,
        CancellationToken cancellationToken)
    {
        var existing = await _hybridCache.GetOrCreateAsync<string[]?>(
            indexKey,
            static _ => ValueTask.FromResult<string[]?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (existing is not null)
        {
            for (var i = 0; i < existing.Length; i++)
            {
                if (string.Equals(existing[i], item, StringComparison.Ordinal))
                {
                    await _hybridCache.SetAsync(indexKey, existing, WriteOptions, cancellationToken: cancellationToken);
                    return;
                }
            }

            var updated = new string[existing.Length + 1];
            Array.Copy(existing, updated, existing.Length);
            updated[existing.Length] = item;
            await _hybridCache.SetAsync(indexKey, updated, WriteOptions, cancellationToken: cancellationToken);
            return;
        }

        await _hybridCache.SetAsync(indexKey, new[] { item }, WriteOptions, cancellationToken: cancellationToken);
    }
}
