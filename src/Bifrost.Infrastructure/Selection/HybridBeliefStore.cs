// =============================================================================
// <copyright file="HybridBeliefStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.ComponentModel;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Abstractions;
using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Concurrency;
using Bifrost.Primitives;
using Bifrost.Selection;

using BitFaster.Caching;

using Microsoft.Extensions.Caching.Hybrid;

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
/// atomic increment. When sharing an L2 cache across read replicas, keep the FusionCache backplane
/// enabled (the <c>AddBifrostFusionCache</c> default) so peer L1 caches receive invalidations on updates.
/// </para>
/// <para>
/// <strong>Not durable.</strong> Entries are written with an explicit one-year expiration, so beliefs
/// do not reset when the cache's default duration elapses, but the cache may still evict them under
/// memory pressure (for example Redis <c>maxmemory</c> or Dragonfly <c>cache_mode</c>) and loses them
/// with an L1-only cache on restart. Learned priors then fall back to the uninformative prior.
/// </para>
/// <para>
/// Index memberships are written before the belief and periodically refreshed, so a failed or
/// cancelled write never leaves a listed-but-unindexed belief, a retry restores any missing
/// membership, and an index stays live as long as the beliefs it lists.
/// </para>
/// </remarks>
public sealed class HybridBeliefStore : IBeliefStore, IDisposable
{
    private const int StripeCount = 64;
    private const int MembershipCacheCapacity = 4_096;
    private const long MembershipRefreshWindowMs = 3_600_000L;

    /// <summary>
    /// The explicit lifetime of a belief or index entry. Beliefs are state, not cache, so they must not
    /// inherit the cache's default duration (15 minutes for <c>AddBifrostFusionCache</c>).
    /// </summary>
    internal static readonly TimeSpan EntryExpiration = TimeSpan.FromDays(365);

    private static readonly HybridCacheEntryOptions ReadOnlyProbeOptions = new()
    {
        Expiration = EntryExpiration,
        LocalCacheExpiration = EntryExpiration,
        Flags = HybridCacheEntryFlags.DisableUnderlyingData
            | HybridCacheEntryFlags.DisableDistributedCacheWrite,
    };

    internal static readonly HybridCacheEntryOptions WriteOptions = new()
    {
        Expiration = EntryExpiration,
        LocalCacheExpiration = EntryExpiration,
    };

    private readonly HybridCache _hybridCache;
    private readonly ILogger<HybridBeliefStore> _logger;
    private readonly AsyncMutex[] _updateLocks = new AsyncMutex[StripeCount];
    private readonly AsyncMutex[] _agentIndexLocks = new AsyncMutex[StripeCount];
    private readonly AsyncMutex[] _categoryIndexLocks = new AsyncMutex[StripeCount];
    private readonly ICache<(string AgentId, string TaskCategory), long> _indexedMemberships =
        BoundedCache.Lru<(string AgentId, string TaskCategory), long>(MembershipCacheCapacity);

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
        for (var i = 0; i < StripeCount; i++)
        {
            _updateLocks[i] = new AsyncMutex();
            _agentIndexLocks[i] = new AsyncMutex();
            _categoryIndexLocks[i] = new AsyncMutex();
        }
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

        return existing is not null
            ? Result<AgentBelief>.Success(existing)
            : Result<AgentBelief>.Success(AgentBelief.CreatePrior(agentId, taskCategory));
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

        using var lease = await _updateLocks[StripeIndex(agentId, taskCategory)].AcquireAsync(cancellationToken);
        var key = FormatBeliefKey(agentId, taskCategory);
        var existing = await _hybridCache.GetOrCreateAsync<AgentBelief?>(
            key,
            static _ => ValueTask.FromResult<AgentBelief?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        var updated = existing is not null
            ? (success ? existing.WithSuccess() : existing.WithFailure())
            : CreateFirstObservedBelief(agentId, taskCategory, success);

        await EnsureIndexedAsync(agentId, taskCategory, cancellationToken);
        await _hybridCache.SetAsync(key, updated, WriteOptions, cancellationToken: cancellationToken);

        return Result<Unit>.Success(Unit.Value);
    }

    /// <inheritdoc/>
    public async ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForAgentAsync(
        string agentId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(agentId);
        cancellationToken.ThrowIfCancellationRequested();

        var indexSet = await _hybridCache.GetOrCreateAsync<BeliefIndexSet?>(
            FormatAgentIndexKey(agentId),
            static _ => ValueTask.FromResult<BeliefIndexSet?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (indexSet is null || indexSet.Items.Length == 0)
        {
            return Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>());
        }

        var beliefs = await LoadIndexedBeliefsAsync(agentId, indexSet.Items, byAgent: true, cancellationToken);
        return Result<IReadOnlyList<AgentBelief>>.Success(beliefs);
    }

    /// <inheritdoc/>
    public async ValueTask<Result<IReadOnlyList<AgentBelief>>> GetBeliefsForCategoryAsync(
        string taskCategory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(taskCategory);
        cancellationToken.ThrowIfCancellationRequested();

        var indexSet = await _hybridCache.GetOrCreateAsync<BeliefIndexSet?>(
            FormatCategoryIndexKey(taskCategory),
            static _ => ValueTask.FromResult<BeliefIndexSet?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (indexSet is null || indexSet.Items.Length == 0)
        {
            return Result<IReadOnlyList<AgentBelief>>.Success(Array.Empty<AgentBelief>());
        }

        var beliefs = await LoadIndexedBeliefsAsync(taskCategory, indexSet.Items, byAgent: false, cancellationToken);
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

        using var lease = await _updateLocks[StripeIndex(belief.AgentId, belief.TaskCategory)].AcquireAsync(cancellationToken);
        await EnsureIndexedAsync(belief.AgentId, belief.TaskCategory, cancellationToken);
        await _hybridCache.SetAsync(
            FormatBeliefKey(belief.AgentId, belief.TaskCategory),
            belief,
            WriteOptions,
            cancellationToken: cancellationToken);

        return Result<Unit>.Success(Unit.Value);
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        for (var i = 0; i < StripeCount; i++)
        {
            _updateLocks[i].Dispose();
            _agentIndexLocks[i].Dispose();
            _categoryIndexLocks[i].Dispose();
        }
    }

    private static AgentBelief CreateFirstObservedBelief(string agentId, string taskCategory, bool success) =>
        new()
        {
            AgentId = agentId,
            TaskCategory = taskCategory,
            Alpha = success ? AgentBelief.DefaultPriorAlpha + 1.0 : AgentBelief.DefaultPriorAlpha,
            Beta = success ? AgentBelief.DefaultPriorBeta : AgentBelief.DefaultPriorBeta + 1.0,
            ObservationCount = 1,
        };

    private static string FormatBeliefKey(string agentId, string taskCategory) =>
        $"belief:{agentId.Length}:{agentId}:{taskCategory}";

    private static string FormatAgentIndexKey(string agentId) =>
        $"belief:idx:agent:{agentId.Length}:{agentId}";

    private static string FormatCategoryIndexKey(string taskCategory) =>
        $"belief:idx:cat:{taskCategory.Length}:{taskCategory}";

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

    private static uint StripeIndex(string agentId, string taskCategory)
    {
        var hash = unchecked((agentId.GetHashCode(StringComparison.Ordinal) * 397)
            ^ taskCategory.GetHashCode(StringComparison.Ordinal));
        return (uint)hash % StripeCount;
    }

    private static uint SingleKeyStripe(string key) =>
        (uint)key.GetHashCode(StringComparison.Ordinal) % StripeCount;

    private static bool ContainsOrdinal(string[] items, string candidate)
    {
        for (var i = 0; i < items.Length; i++)
        {
            if (string.Equals(items[i], candidate, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private async ValueTask<List<AgentBelief>> LoadIndexedBeliefsAsync(
        string fixedKey,
        string[] peers,
        bool byAgent,
        CancellationToken cancellationToken)
    {
        int count = peers.Length;
        using var slots = PooledArrayLease<AgentBelief?>.Rent(count);
        using var pendingIndices = PooledArrayLease<int>.Rent(count);
        List<Task<AgentBelief?>>? pendingTasks = null;
        int pendingCount = 0;

        for (var i = 0; i < count; i++)
        {
            string beliefKey = byAgent
                ? FormatBeliefKey(fixedKey, peers[i])
                : FormatBeliefKey(peers[i], fixedKey);
            var probe = _hybridCache.GetOrCreateAsync<AgentBelief?>(
                beliefKey,
                static _ => ValueTask.FromResult<AgentBelief?>(null),
                ReadOnlyProbeOptions,
                cancellationToken: cancellationToken);
            if (probe.IsCompletedSuccessfully)
            {
                AgentBelief? hit = await probe;
                slots[i] = hit;
                continue;
            }

            slots[i] = null;
            pendingTasks ??= new List<Task<AgentBelief?>>(count - i);
            pendingTasks.Add(probe.AsTask());
            pendingIndices[pendingCount] = i;
            pendingCount++;
        }

        if (pendingTasks is not null)
        {
            AgentBelief?[] resolved = await Task.WhenAll(pendingTasks);
            for (var p = 0; p < pendingCount; p++)
            {
                slots[pendingIndices[p]] = resolved[p];
            }
        }

        var beliefs = new List<AgentBelief>(count);
        for (var i = 0; i < count; i++)
        {
            if (slots[i] is { } belief)
            {
                beliefs.Add(belief);
            }
        }

        return beliefs;
    }

    private async ValueTask EnsureIndexedAsync(
        string agentId,
        string taskCategory,
        CancellationToken cancellationToken)
    {
        long now = Environment.TickCount64;
        var pair = (agentId, taskCategory);
        bool hadStamp = _indexedMemberships.TryGet(pair, out long verifiedAt);
        if (hadStamp && now - verifiedAt < MembershipRefreshWindowMs)
        {
            return;
        }

        using (await _agentIndexLocks[SingleKeyStripe(agentId)].AcquireAsync(cancellationToken))
        {
            await AddToIndexSetAsync(FormatAgentIndexKey(agentId), taskCategory, cancellationToken);
        }

        using (await _categoryIndexLocks[SingleKeyStripe(taskCategory)].AcquireAsync(cancellationToken))
        {
            await AddToIndexSetAsync(FormatCategoryIndexKey(taskCategory), agentId, cancellationToken);
        }

        _indexedMemberships.AddOrUpdate(pair, now);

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
        var existing = await _hybridCache.GetOrCreateAsync<BeliefIndexSet?>(
            indexKey,
            static _ => ValueTask.FromResult<BeliefIndexSet?>(null),
            ReadOnlyProbeOptions,
            cancellationToken: cancellationToken);

        if (existing is null)
        {
            await _hybridCache.SetAsync(indexKey, new BeliefIndexSet([item]), WriteOptions, cancellationToken: cancellationToken);
            return;
        }

        if (ContainsOrdinal(existing.Items, item))
        {
            await _hybridCache.SetAsync(indexKey, existing, WriteOptions, cancellationToken: cancellationToken);
            return;
        }

        var updated = new string[existing.Items.Length + 1];
        Array.Copy(existing.Items, updated, existing.Items.Length);
        updated[existing.Items.Length] = item;
        await _hybridCache.SetAsync(indexKey, new BeliefIndexSet(updated), WriteOptions, cancellationToken: cancellationToken);
    }

    [ImmutableObject(true)]
    [JsonConverter(typeof(BeliefIndexSetJsonConverter))]
    internal sealed record BeliefIndexSet(string[] Items);

    private sealed class BeliefIndexSetJsonConverter : JsonConverter<BeliefIndexSet>
    {
        public override BeliefIndexSet? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        {
            if (reader.TokenType == JsonTokenType.Null)
            {
                return null;
            }

            if (reader.TokenType != JsonTokenType.StartArray)
            {
                throw new JsonException("Expected JSON array for belief index set.");
            }

            var items = new List<string>();
            while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
            {
                if (reader.TokenType != JsonTokenType.String || reader.GetString() is not { } element)
                {
                    throw new JsonException("Expected string element in belief index set.");
                }

                items.Add(element);
            }

            if (reader.TokenType != JsonTokenType.EndArray)
            {
                throw new JsonException("Unterminated JSON array for belief index set.");
            }

            return new BeliefIndexSet(items.ToArray());
        }

        public override void Write(Utf8JsonWriter writer, BeliefIndexSet value, JsonSerializerOptions options)
        {
            writer.WriteStartArray();
            for (var i = 0; i < value.Items.Length; i++)
            {
                writer.WriteStringValue(value.Items[i]);
            }

            writer.WriteEndArray();
        }
    }
}
