// =============================================================================
// <copyright file="ProgressLedger.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

using Bifrost.Abstractions;
using Bifrost.Orchestration.Ledgers;

namespace Bifrost.Infrastructure.Ledgers;

/// <summary>
/// Represents the append-only progress ledger containing execution history.
/// </summary>
/// <remarks>
/// <para>
/// The progress ledger tracks WHAT HAS BEEN DONE. It provides a chronological record
/// of all executor actions, enabling:
/// <list type="bullet">
///   <item><description>Loop detection by analyzing recent entries</description></item>
///   <item><description>Workflow recovery by replaying from checkpoints</description></item>
///   <item><description>Observability by providing execution audit trails</description></item>
/// </list>
/// </para>
/// <para>
/// This is an immutable record backed by persistent tail-chunked storage.
/// All modification methods return new instances in O(1) amortized space.
/// </para>
/// </remarks>
public sealed record ProgressLedger : IProgressLedger
{
    private static readonly ImmutableHashSet<string> s_emptyArtifacts =
        ImmutableHashSet<string>.Empty.WithComparer(StringComparer.Ordinal);

    private readonly IReadOnlyList<ProgressEntry>? _trackedEntries;
    private readonly long _totalTokens;
    private readonly long _totalDurationTicks;
    private readonly int _successCount;
    private readonly int _failureCount;
    private readonly ImmutableHashSet<string>? _uniqueArtifacts;
    private ProgressLedgerMetrics? _cachedMetrics;
    private CachedUntrackedMetrics? _cachedUntracked;

    /// <summary>
    /// Initializes a new instance of the <see cref="ProgressLedger"/> class.
    /// </summary>
    public ProgressLedger()
    {
    }

    [SetsRequiredMembers]
    private ProgressLedger(ProgressLedger original)
    {
        ArgumentNullException.ThrowIfNull(original);
        LedgerId = original.LedgerId;
        TaskLedgerId = original.TaskLedgerId;
        Entries = original.Entries;
        CreatedAt = original.CreatedAt;
        UpdatedAt = original.UpdatedAt;
        _trackedEntries = original._trackedEntries;
        _totalTokens = original._totalTokens;
        _totalDurationTicks = original._totalDurationTicks;
        _successCount = original._successCount;
        _failureCount = original._failureCount;
        _uniqueArtifacts = original._uniqueArtifacts;
        _cachedMetrics = original._cachedMetrics;
        _cachedUntracked = null;
    }

    [SetsRequiredMembers]
    private ProgressLedger(
        string ledgerId,
        string taskLedgerId,
        IReadOnlyList<ProgressEntry> entries,
        DateTimeOffset createdAt,
        DateTimeOffset updatedAt,
        long totalTokens,
        long totalDurationTicks,
        int successCount,
        int failureCount,
        ImmutableHashSet<string>? uniqueArtifacts,
        ProgressLedgerMetrics? cachedMetrics)
    {
        LedgerId = ledgerId;
        TaskLedgerId = taskLedgerId;
        Entries = entries;
        CreatedAt = createdAt;
        UpdatedAt = updatedAt;
        _trackedEntries = entries;
        _totalTokens = totalTokens;
        _totalDurationTicks = totalDurationTicks;
        _successCount = successCount;
        _failureCount = failureCount;
        _uniqueArtifacts = uniqueArtifacts;
        _cachedMetrics = cachedMetrics;
    }

    /// <inheritdoc />
    public required string LedgerId { get; init; }

    /// <inheritdoc />
    public required string TaskLedgerId { get; init; }

    /// <inheritdoc />
    public required IReadOnlyList<ProgressEntry> Entries { get; init; }

    /// <summary>
    /// Gets the timestamp when this ledger was created.
    /// </summary>
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>
    /// Gets the timestamp when this ledger was last updated.
    /// </summary>
    public DateTimeOffset UpdatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>
    /// Creates an empty progress ledger for a task ledger.
    /// </summary>
    /// <param name="taskLedgerId">The ID of the associated task ledger.</param>
    /// <returns>A new empty progress ledger.</returns>
    /// <exception cref="ArgumentNullException">Thrown when taskLedgerId is null.</exception>
    public static ProgressLedger Create(string taskLedgerId)
    {
        ArgumentNullException.ThrowIfNull(taskLedgerId, nameof(taskLedgerId));

        var now = DateTimeOffset.UtcNow;
        return new ProgressLedger(
            $"progress-ledger-{Guid.NewGuid():N}",
            taskLedgerId,
            ChunkedAppendList<ProgressEntry>.Empty,
            now,
            now,
            totalTokens: 0L,
            totalDurationTicks: 0L,
            successCount: 0,
            failureCount: 0,
            uniqueArtifacts: null,
            cachedMetrics: ProgressLedgerMetrics.Empty);
    }

    /// <inheritdoc />
    public IProgressLedger WithEntry(ProgressEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry, nameof(entry));

        var currentEntries = Entries;
        var baseEntries = currentEntries as ChunkedAppendList<ProgressEntry>
            ?? ChunkedAppendList<ProgressEntry>.FromReadOnlyList(currentEntries);
        var newEntries = baseEntries.AppendOne(entry);

        long totalTokens;
        long totalDurationTicks;
        int successCount;
        int failureCount;
        ImmutableHashSet<string>? uniqueArtifacts;

        if (ReferenceEquals(_trackedEntries, currentEntries))
        {
            totalTokens = _totalTokens;
            totalDurationTicks = _totalDurationTicks;
            successCount = _successCount;
            failureCount = _failureCount;
            uniqueArtifacts = _uniqueArtifacts;
        }
        else
        {
            ComputeImmutableAccumulators(
                baseEntries,
                out totalTokens,
                out totalDurationTicks,
                out successCount,
                out failureCount,
                out uniqueArtifacts);
        }

        AccumulateImmutableEntry(
            entry,
            ref totalTokens,
            ref totalDurationTicks,
            ref successCount,
            ref failureCount,
            ref uniqueArtifacts);

        return new ProgressLedger(
            LedgerId,
            TaskLedgerId,
            newEntries,
            CreatedAt,
            DateTimeOffset.UtcNow,
            totalTokens,
            totalDurationTicks,
            successCount,
            failureCount,
            uniqueArtifacts,
            cachedMetrics: null);
    }

    /// <inheritdoc />
    public IProgressLedger WithEntries(IEnumerable<ProgressEntry> entries)
    {
        ArgumentNullException.ThrowIfNull(entries, nameof(entries));

        var currentEntries = Entries;
        var baseEntries = currentEntries as ChunkedAppendList<ProgressEntry>
            ?? ChunkedAppendList<ProgressEntry>.FromReadOnlyList(currentEntries);
        var baseCount = baseEntries.Count;
        var newEntries = baseEntries.AppendRange(entries);
        var newCount = newEntries.Count;

        long totalTokens;
        long totalDurationTicks;
        int successCount;
        int failureCount;
        ImmutableHashSet<string>? uniqueArtifacts;

        if (ReferenceEquals(_trackedEntries, currentEntries))
        {
            totalTokens = _totalTokens;
            totalDurationTicks = _totalDurationTicks;
            successCount = _successCount;
            failureCount = _failureCount;
            uniqueArtifacts = _uniqueArtifacts;
        }
        else
        {
            ComputeImmutableAccumulators(
                baseEntries,
                out totalTokens,
                out totalDurationTicks,
                out successCount,
                out failureCount,
                out uniqueArtifacts);
        }

        ImmutableHashSet<string>.Builder? artifactBuilder = null;
        for (var i = baseCount; i < newCount; i++)
        {
            var entry = newEntries[i];
            totalTokens = checked(totalTokens + entry.TokensConsumed);
            var duration = entry.Duration;
            if (duration.HasValue)
            {
                totalDurationTicks += duration.GetValueOrDefault().Ticks;
            }

            var signal = entry.Signal;
            if (signal is not null)
            {
                var type = signal.Type;
                if (type == SignalType.Success)
                {
                    successCount++;
                }
                else if (type == SignalType.Failure)
                {
                    failureCount++;
                }
            }

            var artifacts = entry.Artifacts;
            var artifactCount = artifacts.Count;
            if (artifactCount > 0)
            {
                artifactBuilder ??= (uniqueArtifacts ?? s_emptyArtifacts).ToBuilder();
                for (var a = 0; a < artifactCount; a++)
                {
                    artifactBuilder.Add(artifacts[a]);
                }
            }
        }

        if (artifactBuilder is not null)
        {
            uniqueArtifacts = artifactBuilder.ToImmutable();
        }

        return new ProgressLedger(
            LedgerId,
            TaskLedgerId,
            newEntries,
            CreatedAt,
            DateTimeOffset.UtcNow,
            totalTokens,
            totalDurationTicks,
            successCount,
            failureCount,
            uniqueArtifacts,
            cachedMetrics: newCount == 0 ? ProgressLedgerMetrics.Empty : null);
    }

    /// <inheritdoc />
    public IReadOnlyList<ProgressEntry> GetRecentEntries(int windowSize = 5)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(windowSize, nameof(windowSize));

        var total = Entries.Count;
        if (total <= windowSize)
        {
            return Entries;
        }

        if (Entries is ChunkedAppendList<ProgressEntry>)
        {
            return new ReadOnlyListSlice<ProgressEntry>(Entries, total - windowSize, windowSize);
        }

        var slice = new ProgressEntry[windowSize];
        int start = total - windowSize;
        for (int i = 0; i < windowSize; i++)
        {
            slice[i] = Entries[start + i];
        }

        return slice;
    }

    /// <summary>
    /// Gets all entries for a specific task.
    /// </summary>
    /// <param name="taskId">The task ID to filter by.</param>
    /// <returns>Entries related to the specified task.</returns>
    /// <exception cref="ArgumentNullException">Thrown when taskId is null.</exception>
    public IEnumerable<ProgressEntry> GetEntriesForTask(string taskId)
    {
        ArgumentNullException.ThrowIfNull(taskId, nameof(taskId));

        return FilterEntriesForTask(Entries, taskId);
    }

    /// <summary>
    /// Gets all entries since a specific timestamp.
    /// </summary>
    /// <param name="since">The timestamp to filter from.</param>
    /// <returns>Entries after the specified timestamp.</returns>
    public IEnumerable<ProgressEntry> GetEntriesSince(DateTimeOffset since)
    {
        return FilterEntriesSince(Entries, since);
    }

    /// <inheritdoc />
    public ProgressLedgerMetrics GetMetrics()
    {
        var entries = Entries;
        var count = entries.Count;
        if (count == 0)
        {
            return ProgressLedgerMetrics.Empty;
        }

        if (ReferenceEquals(_trackedEntries, entries))
        {
            return _cachedMetrics ??= new ProgressLedgerMetrics
            {
                TotalEntries = count,
                TotalTokensConsumed = checked((int)_totalTokens),
                TotalDuration = TimeSpan.FromTicks(_totalDurationTicks),
                UniqueArtifactCount = _uniqueArtifacts?.Count ?? 0,
                SuccessfulSignalCount = _successCount,
                FailedSignalCount = _failureCount,
            };
        }

        if (entries is not ChunkedAppendList<ProgressEntry>)
        {
            return ComputeFullMetrics(entries, count);
        }

        var untracked = Volatile.Read(ref _cachedUntracked);
        if (untracked is not null && ReferenceEquals(untracked.Entries, entries) && untracked.Metrics.TotalEntries == count)
        {
            return untracked.Metrics;
        }

        var computed = ComputeFullMetrics(entries, count);
        Volatile.Write(ref _cachedUntracked, new CachedUntrackedMetrics(entries, computed));
        return computed;
    }

    /// <inheritdoc />
    public bool Equals(ProgressLedger? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null)
        {
            return false;
        }

        return string.Equals(LedgerId, other.LedgerId, StringComparison.Ordinal)
            && string.Equals(TaskLedgerId, other.TaskLedgerId, StringComparison.Ordinal)
            && EqualityComparer<IReadOnlyList<ProgressEntry>>.Default.Equals(Entries, other.Entries)
            && CreatedAt.Equals(other.CreatedAt)
            && UpdatedAt.Equals(other.UpdatedAt);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return HashCode.Combine(LedgerId, TaskLedgerId, Entries, CreatedAt, UpdatedAt);
    }

    private static ProgressLedgerMetrics ComputeFullMetrics(IReadOnlyList<ProgressEntry> entries, int count)
    {
        var totalTokens = 0L;
        var totalDurationTicks = 0L;
        var successCount = 0;
        var failureCount = 0;
        HashSet<string>? uniqueArtifacts = null;

        if (entries is ChunkedAppendList<ProgressEntry> chunked)
        {
            var chunks = chunked.FullChunks;
            for (var c = 0; c < chunks.Length; c++)
            {
                AccumulateSpanMetrics(
                    chunks[c],
                    ref totalTokens,
                    ref totalDurationTicks,
                    ref successCount,
                    ref failureCount,
                    ref uniqueArtifacts);
            }

            var tailSpan = chunked.TailSpan;
            if (!tailSpan.IsEmpty)
            {
                AccumulateSpanMetrics(
                    tailSpan,
                    ref totalTokens,
                    ref totalDurationTicks,
                    ref successCount,
                    ref failureCount,
                    ref uniqueArtifacts);
            }

            if (chunked.OverflowItem is { } overflow)
            {
                AccumulateEntryMetrics(
                    overflow,
                    ref totalTokens,
                    ref totalDurationTicks,
                    ref successCount,
                    ref failureCount,
                    ref uniqueArtifacts);
            }
        }
        else
        {
            for (var i = 0; i < count; i++)
            {
                AccumulateEntryMetrics(
                    entries[i],
                    ref totalTokens,
                    ref totalDurationTicks,
                    ref successCount,
                    ref failureCount,
                    ref uniqueArtifacts);
            }
        }

        return new ProgressLedgerMetrics
        {
            TotalEntries = count,
            TotalTokensConsumed = checked((int)totalTokens),
            TotalDuration = TimeSpan.FromTicks(totalDurationTicks),
            UniqueArtifactCount = uniqueArtifacts?.Count ?? 0,
            SuccessfulSignalCount = successCount,
            FailedSignalCount = failureCount,
        };
    }

    private static void ComputeImmutableAccumulators(
        ChunkedAppendList<ProgressEntry> chunked,
        out long totalTokens,
        out long totalDurationTicks,
        out int successCount,
        out int failureCount,
        out ImmutableHashSet<string>? uniqueArtifacts)
    {
        totalTokens = 0;
        totalDurationTicks = 0L;
        successCount = 0;
        failureCount = 0;
        HashSet<string>? mutableArtifacts = null;

        var chunks = chunked.FullChunks;
        for (var c = 0; c < chunks.Length; c++)
        {
            AccumulateSpanMetrics(
                chunks[c],
                ref totalTokens,
                ref totalDurationTicks,
                ref successCount,
                ref failureCount,
                ref mutableArtifacts);
        }

        var tailSpan = chunked.TailSpan;
        if (!tailSpan.IsEmpty)
        {
            AccumulateSpanMetrics(
                tailSpan,
                ref totalTokens,
                ref totalDurationTicks,
                ref successCount,
                ref failureCount,
                ref mutableArtifacts);
        }

        if (chunked.OverflowItem is { } overflow)
        {
            AccumulateEntryMetrics(
                overflow,
                ref totalTokens,
                ref totalDurationTicks,
                ref successCount,
                ref failureCount,
                ref mutableArtifacts);
        }

        if (mutableArtifacts is { Count: > 0 })
        {
            var builder = s_emptyArtifacts.ToBuilder();
            foreach (var artifact in mutableArtifacts)
            {
                builder.Add(artifact);
            }

            uniqueArtifacts = builder.ToImmutable();
        }
        else
        {
            uniqueArtifacts = null;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AccumulateImmutableEntry(
        ProgressEntry entry,
        ref long totalTokens,
        ref long totalDurationTicks,
        ref int successCount,
        ref int failureCount,
        ref ImmutableHashSet<string>? uniqueArtifacts)
    {
        totalTokens += entry.TokensConsumed;

        var duration = entry.Duration;
        if (duration.HasValue)
        {
            totalDurationTicks += duration.GetValueOrDefault().Ticks;
        }

        var signal = entry.Signal;
        if (signal is not null)
        {
            var type = signal.Type;
            if (type == SignalType.Success)
            {
                successCount++;
            }
            else if (type == SignalType.Failure)
            {
                failureCount++;
            }
        }

        var artifacts = entry.Artifacts;
        var artifactCount = artifacts.Count;
        if (artifactCount > 0)
        {
            var currentSet = uniqueArtifacts ?? s_emptyArtifacts;
            for (var a = 0; a < artifactCount; a++)
            {
                currentSet = currentSet.Add(artifacts[a]);
            }

            uniqueArtifacts = currentSet;
        }
    }

    private sealed record CachedUntrackedMetrics(
        IReadOnlyList<ProgressEntry> Entries,
        ProgressLedgerMetrics Metrics);

    private static IEnumerable<ProgressEntry> FilterEntriesForTask(
        IReadOnlyList<ProgressEntry> entries,
        string taskId)
    {
        var count = entries.Count;
        for (var i = 0; i < count; i++)
        {
            var entry = entries[i];
            if (string.Equals(entry.TaskId, taskId, StringComparison.Ordinal))
            {
                yield return entry;
            }
        }
    }

    private static IEnumerable<ProgressEntry> FilterEntriesSince(
        IReadOnlyList<ProgressEntry> entries,
        DateTimeOffset since)
    {
        var count = entries.Count;
        for (var i = 0; i < count; i++)
        {
            var entry = entries[i];
            if (entry.Timestamp > since)
            {
                yield return entry;
            }
        }
    }

    private static void AccumulateSpanMetrics(
        ReadOnlySpan<ProgressEntry> span,
        ref long totalTokens,
        ref long totalDurationTicks,
        ref int successCount,
        ref int failureCount,
        ref HashSet<string>? uniqueArtifacts)
    {
        for (var i = 0; i < span.Length; i++)
        {
            AccumulateEntryMetrics(
                span[i],
                ref totalTokens,
                ref totalDurationTicks,
                ref successCount,
                ref failureCount,
                ref uniqueArtifacts);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AccumulateEntryMetrics(
        ProgressEntry entry,
        ref long totalTokens,
        ref long totalDurationTicks,
        ref int successCount,
        ref int failureCount,
        ref HashSet<string>? uniqueArtifacts)
    {
        totalTokens += entry.TokensConsumed;

        var duration = entry.Duration;
        if (duration.HasValue)
        {
            totalDurationTicks += duration.GetValueOrDefault().Ticks;
        }

        var signal = entry.Signal;
        if (signal is not null)
        {
            var type = signal.Type;
            if (type == SignalType.Success)
            {
                successCount++;
            }
            else if (type == SignalType.Failure)
            {
                failureCount++;
            }
        }

        var artifacts = entry.Artifacts;
        var artifactCount = artifacts.Count;
        if (artifactCount > 0)
        {
            uniqueArtifacts ??= new HashSet<string>(StringComparer.Ordinal);
            for (var a = 0; a < artifactCount; a++)
            {
                uniqueArtifacts.Add(artifacts[a]);
            }
        }
    }
}
