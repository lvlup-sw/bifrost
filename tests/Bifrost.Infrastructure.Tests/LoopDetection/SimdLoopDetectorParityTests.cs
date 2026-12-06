// =============================================================================
// <copyright file="SimdLoopDetectorParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using Strategos.Configuration;
using Strategos.Infrastructure.Ledgers;
using Strategos.Infrastructure.LoopDetection;
using Strategos.Orchestration.Ledgers;
using Strategos.Orchestration.LoopDetection;

namespace Strategos.Infrastructure.Tests.LoopDetection;

/// <summary>
/// SIMD numerical parity, zero-allocation, and large-window trailing-slice tests
/// for <see cref="SimdCosineSimilarity"/> and <see cref="LoopDetector"/>.
/// </summary>
[Property("Category", "Unit")]
public sealed class SimdLoopDetectorParityTests
{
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
}
