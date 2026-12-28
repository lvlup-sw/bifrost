// =============================================================================
// <copyright file="SimdLoopDetectorParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using NSubstitute;

using Bifrost.Configuration;
using Bifrost.Infrastructure.Ledgers;
using Bifrost.Infrastructure.LoopDetection;
using Bifrost.Orchestration.Ledgers;
using Bifrost.Orchestration.LoopDetection;

namespace Bifrost.Infrastructure.Tests.LoopDetection;

/// <summary>
/// SIMD numerical parity, zero-allocation, and large-window trailing-slice tests
/// for <see cref="SimdCosineSimilarity"/> and <see cref="LoopDetector"/>.
/// </summary>
[Property("Category", "Unit")]
public sealed class SimdLoopDetectorParityTests
{
    /// <summary>The products of the vectors are too small for a float, so the dot product is zero there while the norms are not.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ComputeSimilarity_ProductsBelowTheFloatRange_KeepsTheAngle()
    {
        float[] left = [1f, 1e-30f, 0f, 0f, 0f, 0f, 0f, 0f];
        float[] right = [0f, 1e-20f, 0f, 0f, 0f, 0f, 0f, 0f];

        await Assert.That(SimdCosineSimilarity.CosineSimilarity(left, right)).IsEqualTo(1e-30).Within(1e-34);
    }

    /// <summary>
    /// The squares of a component near 3e-23 round to the smallest subnormal float, so a float sum of squares is wrong by half.
    /// The norms must not carry that error, against the vector itself and against a vector of normal size.
    /// </summary>
    /// <param name="component">The value of each component of the small vector.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(3e-23f)]
    [Arguments(1e-22f)]
    [Arguments(1e-19f)]
    public async Task Similarity_SquaresThatRoundInFloat_KeepsTheAngle(float component)
    {
        float[] small = [.. Enumerable.Repeat(component, 8)];
        float[] ones = [.. Enumerable.Repeat(1f, 8)];

        foreach (float[] other in new[] { small, ones })
        {
            await Assert.That(SimdCosineSimilarity.CosineSimilarity(small, other)).IsEqualTo(1.0).Within(1e-6);
            await Assert.That(SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new float[][] { small, other })).IsEqualTo(1.0).Within(1e-6);
        }
    }

    /// <summary>
    /// Verifies that SimdCosineSimilarity matches double-precision scalar cosine similarity
    /// across tail, Vector128, Vector256, and 2x-unrolled FMA vector lengths with 0 B allocated.
    /// </summary>
    /// <param name="dimension">The embedding vector dimension.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(3)]
    [Arguments(7)]
    [Arguments(8)]
    [Arguments(15)]
    [Arguments(16)]
    [Arguments(17)]
    [Arguments(31)]
    [Arguments(32)]
    [Arguments(64)]
    [Arguments(384)]
    [Arguments(768)]
    [Arguments(1536)]
    public async Task SimdCosineSimilarity_AcrossDimensions_MatchesScalarReferenceWithZeroAllocations(int dimension)
    {
        var rng = new Random(1337 + dimension);
        var left = new float[dimension];
        var right = new float[dimension];

        for (var i = 0; i < dimension; i++)
        {
            left[i] = (float)((rng.NextDouble() * 2.0) - 1.0);
            right[i] = (float)((rng.NextDouble() * 2.0) - 1.0);
        }

        _ = SimdCosineSimilarity.CosineSimilarity(left, right);
        var before = GC.GetAllocatedBytesForCurrentThread();
        var actual = SimdCosineSimilarity.CosineSimilarity(left, right);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        var expected = ScalarCosineSimilarity(left, right);
        await Assert.That(allocated).IsEqualTo(0);
        await Assert.That(Math.Abs(actual - expected)).IsLessThan(1e-5);
    }

    /// <summary>
    /// Verifies edge cases for SimdCosineSimilarity including identical, opposite, orthogonal,
    /// zero-norm, mismatched lengths, and pairwise max calculation.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SimdCosineSimilarity_EdgeCasesAndPairwise_BehavesCorrectly()
    {
        float[] v1 = [1f, 0f, 0f, 0f, 1f, 0f, 0f, 0f, 1f];
        float[] v2 = [-1f, 0f, 0f, 0f, -1f, 0f, 0f, 0f, -1f];
        float[] vOrtho = [0f, 1f, 0f, 0f, 0f, 1f, 0f, 0f, 0f];
        float[] vZero = new float[9];

        await Assert.That(Math.Abs(SimdCosineSimilarity.CosineSimilarity(v1, v1) - 1.0)).IsLessThan(1e-6);
        await Assert.That(Math.Abs(SimdCosineSimilarity.CosineSimilarity(v1, v2) + 1.0)).IsLessThan(1e-6);
        await Assert.That(Math.Abs(SimdCosineSimilarity.CosineSimilarity(v1, vOrtho))).IsLessThan(1e-6);
        await Assert.That(SimdCosineSimilarity.CosineSimilarity(v1, vZero)).IsEqualTo(0.0);

        await Assert.That(() => SimdCosineSimilarity.CosineSimilarity(v1, [1f, 2f]))
            .Throws<ArgumentException>();

        float[]?[] set = [vOrtho, null, v1, v2];
        var maxPairwise = SimdCosineSimilarity.MaxPairwiseCosineSimilarity(set);
        await Assert.That(Math.Abs(maxPairwise)).IsLessThan(1e-6);

        ReadOnlyMemory<float>[] memSet = [vOrtho, v1, v1];
        await Assert.That(Math.Abs(SimdCosineSimilarity.MaxPairwiseCosineSimilarity(memSet) - 1.0)).IsLessThan(1e-6);
    }

    /// <summary>
    /// Verifies that large finite float32 vectors that overflow float32 SIMD accumulators
    /// fall back cleanly to double-precision scalar accumulation without returning NaN.
    /// </summary>
    /// <param name="dimension">The embedding vector dimension.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(8)]
    [Arguments(15)]
    [Arguments(16)]
    [Arguments(17)]
    [Arguments(32)]
    public async Task SimdCosineSimilarity_LargeAndTinyFiniteVectors_NeverReturnNaNAndMatchExactValues(int dimension)
    {
        var large = Enumerable.Repeat(1e20f, dimension).ToArray();
        var negLarge = Enumerable.Repeat(-1e20f, dimension).ToArray();
        var maxFinite = Enumerable.Repeat(float.MaxValue, dimension).ToArray();
        var tiny = Enumerable.Repeat(1e-25f, dimension).ToArray();
        var epsilon = Enumerable.Repeat(float.Epsilon, dimension).ToArray();
        var zeros = new float[dimension];
        var ones = Enumerable.Repeat(1f, dimension).ToArray();

        var largeSelf = SimdCosineSimilarity.CosineSimilarity(large, large);
        var pairwiseArray = SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new float[][] { large, large });
        var pairwiseMemory = SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new ReadOnlyMemory<float>[] { large, large });
        var largeOpposite = SimdCosineSimilarity.CosineSimilarity(large, negLarge);
        var maxFiniteSelf = SimdCosineSimilarity.CosineSimilarity(maxFinite, maxFinite);
        var largeVsZero = SimdCosineSimilarity.CosineSimilarity(large, zeros);
        var zeroVsZero = SimdCosineSimilarity.CosineSimilarity(zeros, zeros);
        var onesSelf = SimdCosineSimilarity.CosineSimilarity(ones, ones);
        var tinySelf = SimdCosineSimilarity.CosineSimilarity(tiny, tiny);
        var epsilonSelf = SimdCosineSimilarity.CosineSimilarity(epsilon, epsilon);

        await Assert.That(largeSelf).IsEqualTo(1.0).Within(1e-12);
        await Assert.That(pairwiseArray).IsEqualTo(1.0).Within(1e-12);
        await Assert.That(pairwiseMemory).IsEqualTo(1.0).Within(1e-12);
        await Assert.That(largeOpposite).IsEqualTo(-1.0).Within(1e-12);
        await Assert.That(maxFiniteSelf).IsEqualTo(1.0).Within(1e-12);
        await Assert.That(largeVsZero).IsEqualTo(0.0);
        await Assert.That(zeroVsZero).IsEqualTo(0.0);
        await Assert.That(onesSelf).IsEqualTo(1.0).Within(1e-6);
        await Assert.That(tinySelf).IsEqualTo(1.0).Within(1e-12);
        await Assert.That(epsilonSelf).IsEqualTo(1.0).Within(1e-12);

        if (dimension % 2 == 0)
        {
            var alternating = new float[dimension];
            for (var i = 0; i < dimension; i++)
            {
                alternating[i] = (i % 2 == 0) ? 1e20f : -1e20f;
            }

            var orthoLarge = SimdCosineSimilarity.CosineSimilarity(large, alternating);
            await Assert.That(orthoLarge).IsEqualTo(0.0).Within(1e-12);
        }

        var nearUnderflow = Enumerable.Repeat(1e-23f, dimension).ToArray();
        var nearUnderflowArray = SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new float[][] { nearUnderflow, nearUnderflow });
        var nearUnderflowMemory = SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new ReadOnlyMemory<float>[] { nearUnderflow, nearUnderflow });
        await Assert.That(nearUnderflowArray).IsEqualTo(1.0).Within(1e-12);
        await Assert.That(nearUnderflowMemory).IsEqualTo(1.0).Within(1e-12);

        var nanVec = Enumerable.Repeat(float.NaN, dimension).ToArray();
        await Assert.That(double.IsNaN(SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new float[][] { ones, ones, nanVec }))).IsTrue();
        await Assert.That(double.IsNaN(SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new float[][] { nanVec, ones, ones }))).IsTrue();
        await Assert.That(double.IsNaN(SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new ReadOnlyMemory<float>[] { ones, ones, nanVec }))).IsTrue();
        await Assert.That(double.IsNaN(SimdCosineSimilarity.MaxPairwiseCosineSimilarity(new ReadOnlyMemory<float>[] { nanVec, ones, ones }))).IsTrue();
    }

    /// <summary>
    /// Verifies that LoopDetector trailing-window indexing ignores earlier history on a 1,000-entry
    /// ledger and handles window sizes exceeding 64 entries accurately.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task LoopDetector_LargeWindowOver64On1000EntryLedger_IndexesTrailingWindowAccurately()
    {
        var options = LoopDetectionOptions.CreateProductionDefaults();
        options.WindowSize = 80;

        var detector = new LoopDetector(
            NullLogger<LoopDetector>.Instance,
            Options.Create(options),
            new ZeroSimilarity());

        var ledger = ProgressLedger.Create("task-1000");
        for (var i = 0; i < 920; i++)
        {
            ledger = (ProgressLedger)ledger.WithEntry(
                ProgressEntry.Create("t", "e", "old_repeated_action", progressMade: false));
        }

        for (var i = 0; i < 80; i++)
        {
            ledger = (ProgressLedger)ledger.WithEntry(
                ProgressEntry.Create("t", "e", $"fresh_distinct_action_{i}", progressMade: true));
        }

        var result = await detector.DetectAsync(ledger);
        await Assert.That(result.LoopDetected).IsFalse();
    }

    /// <summary>
    /// Verifies that DetectAsync clears its rented ArrayPool&lt;string&gt;.Shared buffer on return,
    /// retaining zero ProgressEntry.Action string references after completion.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task LoopDetector_DetectAsync_ClearsRentedActionBufferInSharedArrayPool()
    {
        const int windowSize = 5;
        var options = LoopDetectionOptions.CreateProductionDefaults();
        options.WindowSize = windowSize;

        var detector = new LoopDetector(
            NullLogger<LoopDetector>.Instance,
            Options.Create(options),
            new ZeroSimilarity());

        var uniqueMarker = $"sentinel-action-payload-{Guid.NewGuid():N}";
        var weakRefs = await RunAndCreateWeakReferencesAsync(detector, uniqueMarker, windowSize);

        var immediatelyRented = ArrayPool<string>.Shared.Rent(windowSize);
        var retainedInPool = 0;
        try
        {
            for (var i = 0; i < immediatelyRented.Length; i++)
            {
                if (!(immediatelyRented[i] is not null
                    && immediatelyRented[i].Contains(uniqueMarker, StringComparison.Ordinal)))
                {
                    continue;
                }

                retainedInPool++;
            }
        }
        finally
        {
            ArrayPool<string>.Shared.Return(immediatelyRented, clearArray: true);
        }

        await Assert.That(retainedInPool).IsEqualTo(0);

        for (var gcRound = 0; gcRound < 3; gcRound++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        foreach (var weakRef in weakRefs)
        {
            await Assert.That(weakRef.IsAlive).IsFalse();
        }
    }

    /// <summary>
    /// Verifies that DetectAsync throws ArgumentOutOfRangeException when WindowSize is zero or negative.
    /// </summary>
    /// <param name="invalidWindowSize">The non-positive window size.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(0)]
    [Arguments(-1)]
    [Arguments(-5)]
    public async Task LoopDetector_NonPositiveWindowSize_ThrowsArgumentOutOfRangeException(int invalidWindowSize)
    {
        var options = new LoopDetectionOptions { WindowSize = invalidWindowSize };
        var detector = new LoopDetector(
            NullLogger<LoopDetector>.Instance,
            Options.Create(options),
            new ZeroSimilarity());

        var emptyLedger = ProgressLedger.Create("task-invalid-window");
        await Assert.That(async () => await detector.DetectAsync(emptyLedger))
            .Throws<ArgumentOutOfRangeException>();

        var mockLedger = Substitute.For<IProgressLedger>();
        await Assert.That(async () => await detector.DetectAsync(mockLedger))
            .Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>
    /// Verifies that DetectAsync delegates to IProgressLedger.GetRecentEntries(windowSize)
    /// for custom and NSubstitute-mocked IProgressLedger implementations without touching Entries directly.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task LoopDetector_CustomAndMockProgressLedgers_DelegateToGetRecentEntries()
    {
        var options = LoopDetectionOptions.CreateProductionDefaults();
        options.WindowSize = 4;

        var detector = new LoopDetector(
            NullLogger<LoopDetector>.Instance,
            Options.Create(options),
            new ZeroSimilarity());

        IReadOnlyList<ProgressEntry> oscillationWindow =
        [
            ProgressEntry.Create("t", "e", "act_a", progressMade: true),
            ProgressEntry.Create("t", "e", "act_b", progressMade: true),
            ProgressEntry.Create("t", "e", "act_a", progressMade: true),
            ProgressEntry.Create("t", "e", "act_b", progressMade: true),
        ];

        var mockLedger = Substitute.For<IProgressLedger>();
        mockLedger.Entries.Returns(Array.Empty<ProgressEntry>());
        mockLedger.GetRecentEntries(4).Returns(oscillationWindow);

        var mockResult = await detector.DetectAsync(mockLedger);
        await Assert.That(mockResult.LoopDetected).IsTrue();
        await Assert.That(mockResult.DetectedType).IsEqualTo(LoopType.Oscillation);
        mockLedger.Received(1).GetRecentEntries(4);

        var customLedger = new StrictGetRecentEntriesLedger(oscillationWindow);
        var customResult = await detector.DetectAsync(customLedger);
        await Assert.That(customResult.LoopDetected).IsTrue();
        await Assert.That(customResult.DetectedType).IsEqualTo(LoopType.Oscillation);
        await Assert.That(customLedger.LastRequestedWindow).IsEqualTo(4);
    }

    /// <summary>
    /// Verifies that WindowOutputsView enforces upper-bound checks on startOffset and count at construction.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WindowOutputsView_OutOfRangeOffsetOrCount_ThrowsExpectedExceptions()
    {
        var viewType = typeof(LoopDetector).GetNestedType(
            "WindowOutputsView",
            System.Reflection.BindingFlags.NonPublic);
        await Assert.That(viewType).IsNotNull();

        IReadOnlyList<ProgressEntry> entries =
        [
            ProgressEntry.Create("t", "e", "a1", output: "o1", progressMade: true),
            ProgressEntry.Create("t", "e", "a2", output: "o2", progressMade: true),
            ProgressEntry.Create("t", "e", "a3", output: "o3", progressMade: true),
        ];

        var ctor = viewType!.GetConstructors(
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)[0];

        var exOverflowCount = Assert.Throws<System.Reflection.TargetInvocationException>(
            () => ctor.Invoke([entries, 1, 3]));
        await Assert.That(exOverflowCount.InnerException).IsTypeOf<ArgumentException>();

        var exOverflowOffset = Assert.Throws<System.Reflection.TargetInvocationException>(
            () => ctor.Invoke([entries, 4, 0]));
        await Assert.That(exOverflowOffset.InnerException).IsTypeOf<ArgumentException>();

        var validView = (IReadOnlyList<string?>)ctor.Invoke([entries, 1, 2]);
        await Assert.That(validView.Count).IsEqualTo(2);
        await Assert.That(validView[0]).IsEqualTo("o2");
        await Assert.That(validView[1]).IsEqualTo("o3");
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static async Task<WeakReference[]> RunAndCreateWeakReferencesAsync(
        LoopDetector detector,
        string marker,
        int windowSize)
    {
        var weakRefs = new WeakReference[windowSize];
        var ledger = ProgressLedger.Create("task-pool-hygiene");

        for (var i = 0; i < windowSize; i++)
        {
            var dynamicAction = string.Create(
                marker.Length + 8,
                (marker, i),
                static (span, state) =>
                {
                    state.marker.AsSpan().CopyTo(span);
                    span[state.marker.Length] = '-';
                    state.i.TryFormat(span[(state.marker.Length + 1)..], out var written);
                    span[(state.marker.Length + 1 + written)..].Fill('x');
                });
            weakRefs[i] = new WeakReference(dynamicAction);
            ledger = (ProgressLedger)ledger.WithEntry(
                ProgressEntry.Create("t", "e", dynamicAction, progressMade: true));
        }

        var result = await detector.DetectAsync(ledger);
        if (result.LoopDetected)
        {
            throw new InvalidOperationException("Unexpected loop detection on distinct actions.");
        }

        return weakRefs;
    }

    private static double ScalarCosineSimilarity(float[] left, float[] right)
    {
        if (left.Length == 0)
        {
            return 0.0;
        }

        double dot = 0.0;
        double nl = 0.0;
        double nr = 0.0;
        for (var i = 0; i < left.Length; i++)
        {
            dot += (double)left[i] * right[i];
            nl += (double)left[i] * left[i];
            nr += (double)right[i] * right[i];
        }

        var denom = nl * nr;
        return denom <= 0.0 ? 0.0 : Math.Clamp(dot / Math.Sqrt(denom), -1.0, 1.0);
    }

    private sealed class ZeroSimilarity : ISemanticSimilarityCalculator
    {
        private static readonly Task<double> Zero = Task.FromResult(0.0);

        public Task<double> CalculateMaxSimilarityAsync(
            IEnumerable<string?> outputs,
            CancellationToken cancellationToken = default) => Zero;
    }

    private sealed class StrictGetRecentEntriesLedger(IReadOnlyList<ProgressEntry> recent) : IProgressLedger
    {
        public int LastRequestedWindow { get; private set; }

        public string LedgerId => "strict-custom-ledger";

        public string TaskLedgerId => "task-strict";

        public DateTimeOffset CreatedAt => DateTimeOffset.UnixEpoch;

        public DateTimeOffset UpdatedAt => DateTimeOffset.UnixEpoch;

        public IReadOnlyList<ProgressEntry> Entries =>
            throw new InvalidOperationException("LoopDetector must call GetRecentEntries on non-ProgressLedger implementations.");

        public IProgressLedger WithEntry(ProgressEntry entry) => throw new NotSupportedException();

        public IProgressLedger WithEntries(IEnumerable<ProgressEntry> entries) => throw new NotSupportedException();

        public IReadOnlyList<ProgressEntry> GetRecentEntries(int windowSize = 5)
        {
            LastRequestedWindow = windowSize;
            return recent;
        }

        public IEnumerable<ProgressEntry> GetEntriesForTask(string taskId) => throw new NotSupportedException();

        public IEnumerable<ProgressEntry> GetEntriesSince(DateTimeOffset since) => throw new NotSupportedException();

        public ProgressLedgerMetrics GetMetrics() => throw new NotSupportedException();
    }
}
