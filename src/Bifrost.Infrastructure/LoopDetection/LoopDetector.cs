// =============================================================================
// <copyright file="LoopDetector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections;
using System.Runtime.CompilerServices;

using CommunityToolkit.HighPerformance.Buffers;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

using Strategos.Abstractions;
using Strategos.Configuration;
using Strategos.Infrastructure.Ledgers;
using Strategos.Orchestration.Ledgers;
using Strategos.Orchestration.LoopDetection;

namespace Strategos.Infrastructure.LoopDetection;

/// <summary>
/// Detects execution loops in the progress ledger by analyzing recent entries
/// for repetitive behavior patterns.
/// </summary>
/// <remarks>
/// <para>
/// Indexes directly into the trailing window <c>[count - windowSize .. count)</c> of
/// the progress ledger and computes repetition, no-progress, oscillation, and frustration
/// scores in a zero-allocation pass before invoking semantic similarity when needed.
/// </para>
/// </remarks>
public sealed class LoopDetector : ILoopDetector
{
    private readonly ILogger<LoopDetector> _logger;
    private readonly LoopDetectionOptions _options;
    private readonly ISemanticSimilarityCalculator _similarityCalculator;

    /// <summary>
    /// Initializes a new instance of the <see cref="LoopDetector"/> class.
    /// </summary>
    /// <param name="logger">Logger for diagnostic output.</param>
    /// <param name="options">Configuration options for loop detection.</param>
    /// <param name="similarityCalculator">Calculator for semantic similarity.</param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when any parameter is null.
    /// </exception>
    public LoopDetector(
        ILogger<LoopDetector> logger,
        IOptions<LoopDetectionOptions> options,
        ISemanticSimilarityCalculator similarityCalculator)
    {
        ArgumentNullException.ThrowIfNull(logger, nameof(logger));
        ArgumentNullException.ThrowIfNull(options, nameof(options));
        ArgumentNullException.ThrowIfNull(similarityCalculator, nameof(similarityCalculator));

        _logger = logger;
        _options = options.Value;
        _similarityCalculator = similarityCalculator;
    }

    /// <inheritdoc/>
    public Task<LoopDetectionResult> DetectAsync(
        IProgressLedger ledger,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ledger, nameof(ledger));

        var windowSize = _options.WindowSize;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(windowSize);

        if (!TryResolveWindow(
            ledger,
            windowSize,
            out var entries,
            out var startOffset,
            out var effectiveWindow,
            out var availableCount))
        {
            return Task.FromResult(LoopDetectionResult.NoLoop(
                confidence: 0.0,
                diagnosticMessage: $"Insufficient entries: {availableCount} < {windowSize}"));
        }

        if (IsExactActionRepetition(entries, startOffset, effectiveWindow))
        {
            var earlyConfidence = _options.RepetitionScoreWeight;
            return Task.FromResult(LoopDetectionResult.Detected(
                loopType: LoopType.ExactRepetition,
                confidence: Math.Max(earlyConfidence, _options.RecoveryThreshold),
                strategy: LoopRecoveryStrategy.InjectVariation,
                diagnosticMessage: $"All {effectiveWindow} entries have identical action"));
        }

        ComputeWindowScores(
            entries,
            startOffset,
            effectiveWindow,
            out var repetitionScore,
            out var noProgressScore,
            out var oscillationScore,
            out var frustrationScore,
            out var allNoProgress);

        if (allNoProgress)
        {
            var earlyConfidence = _options.TimeScoreWeight;
            return Task.FromResult(LoopDetectionResult.Detected(
                loopType: LoopType.NoProgress,
                confidence: Math.Max(earlyConfidence, _options.RecoveryThreshold),
                strategy: LoopRecoveryStrategy.Decompose,
                diagnosticMessage: $"All {effectiveWindow} entries show no progress"));
        }

        return DetectWithSimilarityAsync(
            entries,
            startOffset,
            effectiveWindow,
            repetitionScore,
            noProgressScore,
            oscillationScore,
            frustrationScore,
            cancellationToken);
    }

    private static bool TryResolveWindow(
        IProgressLedger ledger,
        int windowSize,
        out IReadOnlyList<ProgressEntry> entries,
        out int startOffset,
        out int effectiveWindow,
        out int availableCount)
    {
        if (ledger is ProgressLedger progressLedger)
        {
            entries = progressLedger.Entries;
            availableCount = entries.Count;
            if (availableCount < windowSize)
            {
                startOffset = 0;
                effectiveWindow = 0;
                return false;
            }

            startOffset = availableCount - windowSize;
            effectiveWindow = windowSize;
            return true;
        }

        var recentEntries = ledger.GetRecentEntries(windowSize);
        ArgumentNullException.ThrowIfNull(recentEntries);

        entries = recentEntries;
        availableCount = recentEntries.Count;
        startOffset = 0;
        if (availableCount < windowSize)
        {
            effectiveWindow = 0;
            return false;
        }

        effectiveWindow = availableCount;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsExactActionRepetition(
        IReadOnlyList<ProgressEntry> entries,
        int startOffset,
        int windowSize)
    {
        var firstAction = entries[startOffset].Action;
        for (var i = 1; i < windowSize; i++)
        {
            if (!string.Equals(entries[startOffset + i].Action, firstAction, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private static void ComputeWindowScores(
        IReadOnlyList<ProgressEntry> entries,
        int startOffset,
        int windowSize,
        out double repetitionScore,
        out double noProgressScore,
        out double oscillationScore,
        out double frustrationScore,
        out bool allNoProgress)
    {
        var rentedActions = ArrayPool<string>.Shared.Rent(windowSize);
        try
        {
            var actions = rentedActions.AsSpan(0, windowSize);
            var noProgressCount = 0;
            var frustrationCount = 0;

            for (var i = 0; i < windowSize; i++)
            {
                var entry = entries[startOffset + i];
                actions[i] = entry.Action;

                if (!entry.ProgressMade)
                {
                    noProgressCount++;
                }

                var signal = entry.Signal;
                if (signal is not null
                    && (signal.Type == SignalType.HelpNeeded || signal.Type == SignalType.Failure))
                {
                    frustrationCount++;
                }
            }

            if (noProgressCount == windowSize)
            {
                repetitionScore = 0.0;
                noProgressScore = 1.0;
                oscillationScore = 0.0;
                frustrationScore = 0.0;
                allNoProgress = true;
                return;
            }

            allNoProgress = false;
            var invWindow = 1.0 / windowSize;
            noProgressScore = noProgressCount * invWindow;
            frustrationScore = frustrationCount * invWindow;

            if (windowSize <= 64)
            {
                Span<int> hashes = stackalloc int[windowSize];
                for (var i = 0; i < windowSize; i++)
                {
                    hashes[i] = actions[i].GetHashCode(StringComparison.Ordinal);
                }

                repetitionScore = CalculateMaxActionFrequencySmall(actions, hashes) * invWindow;
                oscillationScore = CalculateOscillationScore(actions, hashes);
                return;
            }

            using var hashesOwner = SpanOwner<int>.Allocate(windowSize);
            var largeHashes = hashesOwner.Span;
            for (var i = 0; i < windowSize; i++)
            {
                largeHashes[i] = actions[i].GetHashCode(StringComparison.Ordinal);
            }

            repetitionScore = CalculateMaxActionFrequencyLarge(actions, largeHashes) * invWindow;
            oscillationScore = CalculateOscillationScore(actions, largeHashes);
        }
        finally
        {
            ArrayPool<string>.Shared.Return(rentedActions, clearArray: true);
        }
    }

    private static int CalculateMaxActionFrequencySmall(ReadOnlySpan<string> actions, ReadOnlySpan<int> hashes)
    {
        var length = actions.Length;
        if (length <= 1)
        {
            return length;
        }

        var maxCount = 1;
        var visitedMask = 0UL;

        for (var i = 0; i < length; i++)
        {
            if ((visitedMask & (1UL << i)) != 0)
            {
                continue;
            }

            if (length - i <= maxCount)
            {
                break;
            }

            var candidate = actions[i];
            var candidateHash = hashes[i];
            var count = 1;
            for (var j = i + 1; j < length; j++)
            {
                if (hashes[j] == candidateHash
                    && (visitedMask & (1UL << j)) == 0
                    && string.Equals(candidate, actions[j], StringComparison.Ordinal))
                {
                    visitedMask |= 1UL << j;
                    count++;
                }
            }

            if (count > maxCount)
            {
                maxCount = count;
            }
        }

        return maxCount;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int CalculateMaxActionFrequencyLarge(ReadOnlySpan<string> actions, ReadOnlySpan<int> hashes)
    {
        var length = actions.Length;
        using var visitedOwner = SpanOwner<byte>.Allocate(length, AllocationMode.Clear);
        var visited = visitedOwner.Span;
        var maxCount = 1;

        for (var i = 0; i < length; i++)
        {
            if (visited[i] != 0)
            {
                continue;
            }

            if (length - i <= maxCount)
            {
                break;
            }

            var candidate = actions[i];
            var candidateHash = hashes[i];
            var count = 1;
            for (var j = i + 1; j < length; j++)
            {
                if (hashes[j] == candidateHash
                    && visited[j] == 0
                    && string.Equals(candidate, actions[j], StringComparison.Ordinal))
                {
                    visited[j] = 1;
                    count++;
                }
            }

            if (count > maxCount)
            {
                maxCount = count;
            }
        }

        return maxCount;
    }

    private static double CalculateOscillationScore(ReadOnlySpan<string> actions, ReadOnlySpan<int> hashes)
    {
        if (actions.Length < 3)
        {
            return 0.0;
        }

        var maxScore = 0.0;
        var maxPeriod = actions.Length >> 1;

        for (var period = 2; period <= maxPeriod; period++)
        {
            var score = CalculatePeriodScore(actions, hashes, period);
            if (score > maxScore)
            {
                maxScore = score;
                if (maxScore >= 1.0 - double.Epsilon)
                {
                    return 1.0;
                }
            }
        }

        return maxScore;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double CalculatePeriodScore(ReadOnlySpan<string> actions, ReadOnlySpan<int> hashes, int period)
    {
        if (actions.Length < period * 2)
        {
            return 0.0;
        }

        var matches = 0;
        var comparisons = actions.Length - period;
        var patternIndex = 0;

        for (var i = period; i < actions.Length; i++)
        {
            if (hashes[i] == hashes[patternIndex]
                && string.Equals(actions[i], actions[patternIndex], StringComparison.Ordinal))
            {
                matches++;
            }

            patternIndex++;
            if (patternIndex == period)
            {
                patternIndex = 0;
            }
        }

        return (double)matches / comparisons;
    }

    private static LoopType DetermineLoopType(
        double repetitionScore,
        double noProgressScore,
        double semanticScore)
    {
        var max = Math.Max(Math.Max(repetitionScore, noProgressScore), semanticScore);

        if (Math.Abs(max - semanticScore) < double.Epsilon)
        {
            return LoopType.SemanticRepetition;
        }

        if (Math.Abs(max - noProgressScore) < double.Epsilon)
        {
            return LoopType.NoProgress;
        }

        return LoopType.ExactRepetition;
    }

    private async Task<LoopDetectionResult> DetectWithSimilarityAsync(
        IReadOnlyList<ProgressEntry> entries,
        int startOffset,
        int windowSize,
        double repetitionScore,
        double noProgressScore,
        double oscillationScore,
        double frustrationScore,
        CancellationToken cancellationToken)
    {
        var outputsView = new WindowOutputsView(entries, startOffset, windowSize);
        var semanticScore = await _similarityCalculator
            .CalculateMaxSimilarityAsync(outputsView, cancellationToken)
            .ConfigureAwait(false);

        var confidence = (_options.RepetitionScoreWeight * repetitionScore)
            + (_options.SemanticScoreWeight * semanticScore)
            + (_options.TimeScoreWeight * noProgressScore)
            + (_options.FrustrationScoreWeight * frustrationScore);

        if (oscillationScore >= 0.8)
        {
            var oscillationConfidence = Math.Max(confidence + (oscillationScore * 0.5), _options.RecoveryThreshold);
            return LoopDetectionResult.Detected(
                loopType: LoopType.Oscillation,
                confidence: oscillationConfidence,
                strategy: LoopRecoveryStrategy.Synthesize,
                diagnosticMessage: $"Oscillation pattern detected with score {oscillationScore:P0}");
        }

        if (semanticScore >= _options.SimilarityThreshold)
        {
            var semanticConfidence = Math.Max(confidence, _options.RecoveryThreshold);
            return LoopDetectionResult.Detected(
                loopType: LoopType.SemanticRepetition,
                confidence: semanticConfidence,
                strategy: LoopRecoveryStrategy.ForceRotation,
                diagnosticMessage: $"Semantic similarity {semanticScore:P0} exceeds threshold {_options.SimilarityThreshold:P0}");
        }

        if (confidence >= _options.RecoveryThreshold)
        {
            var loopType = DetermineLoopType(repetitionScore, noProgressScore, semanticScore);
            var strategy = LoopDetectionResult.GetDefaultStrategy(loopType);

            return LoopDetectionResult.Detected(
                loopType: loopType,
                confidence: confidence,
                strategy: strategy,
                diagnosticMessage: $"Loop detected - repetition: {repetitionScore:P0}, semantic: {semanticScore:P0}, no-progress: {noProgressScore:P0}");
        }

        return LoopDetectionResult.NoLoop(
            confidence: confidence,
            diagnosticMessage: $"Repetition: {repetitionScore:P0}, semantic: {semanticScore:P0}, no-progress: {noProgressScore:P0}, oscillation: {oscillationScore:P0}");
    }

    private sealed class WindowOutputsView : IReadOnlyList<string?>
    {
        private readonly IReadOnlyList<ProgressEntry> _entries;
        private readonly int _startOffset;
        private readonly int _count;

        internal WindowOutputsView(
            IReadOnlyList<ProgressEntry> entries,
            int startOffset,
            int count)
        {
            ArgumentNullException.ThrowIfNull(entries);
            ArgumentOutOfRangeException.ThrowIfNegative(startOffset);
            ArgumentOutOfRangeException.ThrowIfNegative(count);
            if (startOffset > entries.Count || entries.Count - startOffset < count)
            {
                throw new ArgumentException("Window offset and count exceed entries bounds.", nameof(count));
            }

            _entries = entries;
            _startOffset = startOffset;
            _count = count;
        }

        public int Count => _count;

        public string? this[int index]
        {
            get
            {
                if (index < 0 || index >= _count)
                {
                    throw new ArgumentOutOfRangeException(nameof(index));
                }

                return _entries[_startOffset + index].Output;
            }
        }

        public Enumerator GetEnumerator() => new(_entries, _startOffset, _count);

        IEnumerator<string?> IEnumerable<string?>.GetEnumerator() => new Enumerator(_entries, _startOffset, _count);

        IEnumerator IEnumerable.GetEnumerator() => new Enumerator(_entries, _startOffset, _count);

        public struct Enumerator : IEnumerator<string?>
        {
            private readonly IReadOnlyList<ProgressEntry> _entries;
            private readonly int _startOffset;
            private readonly int _count;
            private int _index;
            private string? _current;

            internal Enumerator(IReadOnlyList<ProgressEntry> entries, int startOffset, int count)
            {
                _entries = entries;
                _startOffset = startOffset;
                _count = count;
                _index = -1;
                _current = null;
            }

            public string? Current => _current;

            object? IEnumerator.Current => _current;

            public bool MoveNext()
            {
                var next = _index + 1;
                if (next >= _count)
                {
                    return false;
                }

                _index = next;
                _current = _entries[_startOffset + next].Output;
                return true;
            }

            public void Reset()
            {
                _index = -1;
                _current = null;
            }

            public void Dispose()
            {
            }
        }
    }
}
