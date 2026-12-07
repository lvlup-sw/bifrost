// =============================================================================
// <copyright file="ProgressLedger.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;

using Strategos.Abstractions;
using Strategos.Orchestration.Ledgers;

namespace Strategos.Infrastructure.Ledgers;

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

        return new ProgressLedger
        {
            LedgerId = $"progress-ledger-{Guid.NewGuid():N}",
            TaskLedgerId = taskLedgerId,
            Entries = ChunkedAppendList<ProgressEntry>.Empty,
        };
    }

    /// <inheritdoc />
    public IProgressLedger WithEntry(ProgressEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry, nameof(entry));

        var baseEntries = Entries as ChunkedAppendList<ProgressEntry>
            ?? ChunkedAppendList<ProgressEntry>.FromReadOnlyList(Entries);

        return this with
        {
            Entries = baseEntries.AppendOne(entry),
            UpdatedAt = DateTimeOffset.UtcNow,
        };
    }

    /// <inheritdoc />
    public IProgressLedger WithEntries(IEnumerable<ProgressEntry> entries)
    {
        ArgumentNullException.ThrowIfNull(entries, nameof(entries));

        var baseEntries = Entries as ChunkedAppendList<ProgressEntry>
            ?? ChunkedAppendList<ProgressEntry>.FromReadOnlyList(Entries);

        return this with
        {
            Entries = baseEntries.AppendRange(entries),
            UpdatedAt = DateTimeOffset.UtcNow,
        };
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

        var totalTokens = 0;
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
            TotalTokensConsumed = totalTokens,
            TotalDuration = TimeSpan.FromTicks(totalDurationTicks),
            UniqueArtifactCount = uniqueArtifacts?.Count ?? 0,
            SuccessfulSignalCount = successCount,
            FailedSignalCount = failureCount,
        };
    }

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
        ref int totalTokens,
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
        ref int totalTokens,
        ref long totalDurationTicks,
        ref int successCount,
        ref int failureCount,
        ref HashSet<string>? uniqueArtifacts)
    {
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
            uniqueArtifacts ??= new HashSet<string>(StringComparer.Ordinal);
            for (var a = 0; a < artifactCount; a++)
            {
                uniqueArtifacts.Add(artifacts[a]);
            }
        }
    }
}
