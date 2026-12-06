// =============================================================================
// <copyright file="RankFusion.DistributionBased.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;

namespace Strategos.Ontology.Retrieval;

/// <summary>
/// Distribution-Based Score Fusion (DBSF, Qdrant 2024).
/// </summary>
public static partial class RankFusion
{
    private const double ZeroVarianceEpsilon = 1e-9;
    private const double RescaleThreshold = 1e100;

    // Single-element list: normalize to 0.5 (Qdrant convention).
    //
    // Compute μ and population σ.
    //
    // Bessel-corrected sample stdev: matches qdrant_client.hybrid.fusion
    // (qdrant uses `variance = Σ(x-μ)² / (N-1)`). N ≥ 2 here — the
    // single-element branch returned earlier.
    //
    // Zero-variance list: every element normalizes to 0.5 (Qdrant convention).
    //
    // No clamping: qdrant_client.hybrid.fusion doesn't bound
    // outputs to [0, 1]. Scores beyond [μ-3σ, μ+3σ] normalize
    // outside that interval — preserved to match qdrant.

    /// <summary>
    /// Fuses multiple scored lists using Distribution-Based Score Fusion.
    /// Per-list compute μ and σ (sample stdev, Bessel-corrected); normalize via
    /// <c>(score − (μ−3σ)) / 6σ</c>; multiply by per-list weight; sum across lists.
    /// Matches <c>qdrant_client.hybrid.fusion.distribution_based_score_fusion</c>
    /// (qdrant-client 1.12.1) within <c>1e-9</c> on non-degenerate inputs.
    /// </summary>
    /// <param name="scoredLists">Input scored lists. Each inner list's documents
    /// must have unique <see cref="ScoredCandidate.DocumentId"/> (enforced via
    /// <see cref="System.Diagnostics.Debug.Assert(bool)"/>).</param>
    /// <param name="weights">Optional per-list weights (must equal
    /// <c>scoredLists.Count</c> when non-null; every element must be ≥ 0). Null =
    /// all <c>1.0</c>, matching qdrant's stock unweighted DBSF within <c>1e-9</c>
    /// on non-degenerate inputs.</param>
    /// <param name="topK">Maximum number of fused results to return (default <c>10</c>).
    /// Must be non-negative. <c>0</c> returns an empty list without computation.</param>
    /// <returns>The fused results sorted by <see cref="FusedResult.FusedScore"/>
    /// descending, with ties broken by <see cref="FusedResult.DocumentId"/> ordinal
    /// ascending. Each element's <see cref="FusedResult.Rank"/> is 1-indexed.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="scoredLists"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown when <paramref name="weights"/> is non-null
    /// and its length differs from <paramref name="scoredLists"/>, or when any weight is negative.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="topK"/> &lt; 0.</exception>
    /// <remarks>
    /// <list type="bullet">
    ///   <item><description><b>σ definition:</b> Bessel-corrected sample stdev
    ///     (<c>Σ(x-μ)²/(N-1)</c>) — matches qdrant-client 1.12.1.</description></item>
    ///   <item><description><b>Output range:</b> normalized scores are NOT bounded
    ///     to <c>[0, 1]</c>. Scores outside <c>[μ-3σ, μ+3σ]</c> normalize outside
    ///     that interval — preserved to match qdrant (no clamping).</description></item>
    ///   <item><description><b>Tie-break:</b> documents with equal fused scores are
    ///     ordered by <see cref="FusedResult.DocumentId"/> ordinal ascending —
    ///     deterministic across runs (Strategos choice; qdrant uses insertion order).</description></item>
    ///   <item><description><b>Single-element list:</b> that element normalizes to <c>0.5</c>.
    ///     <b>Strategos robustness extension</b> — qdrant raises <c>ZeroDivisionError</c>
    ///     here (variance divides by <c>N-1 = 0</c>).</description></item>
    ///   <item><description><b>Zero-variance list</b> (σ &lt; <c>1e-9</c>): every element
    ///     normalizes to <c>0.5</c>. <b>Strategos robustness extension</b> — qdrant raises
    ///     <c>ZeroDivisionError</c> here (rescale divides by <c>high - low = 0</c>).</description></item>
    /// </list>
    /// </remarks>
    public static IReadOnlyList<FusedResult> DistributionBased(
        IReadOnlyList<IReadOnlyList<ScoredCandidate>> scoredLists,
        IReadOnlyList<double>? weights = null,
        int topK = 10)
    {
        ArgumentNullException.ThrowIfNull(scoredLists);

        if (topK < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(topK), topK, "topK must be non-negative.");
        }

        if (weights is not null)
        {
            if (weights.Count != scoredLists.Count)
            {
                throw new ArgumentException(
                    $"weights length ({weights.Count}) must equal scoredLists count ({scoredLists.Count}).",
                    nameof(weights));
            }

            for (int wi = 0; wi < weights.Count; wi++)
            {
                if (!double.IsFinite(weights[wi]) || weights[wi] < 0.0)
                {
                    throw new ArgumentException(
                        $"weights[{wi}] = {weights[wi]} must be finite and ≥ 0.",
                        nameof(weights));
                }
            }
        }

        if (topK == 0 || scoredLists.Count == 0)
        {
            return Array.Empty<FusedResult>();
        }

        var estimatedCapacity = EstimateUniqueCapacity(scoredLists, weights);
        if (estimatedCapacity == 0)
        {
            return Array.Empty<FusedResult>();
        }

        var fused = new Dictionary<string, double>(estimatedCapacity);

        for (int li = 0; li < scoredLists.Count; li++)
        {
            var list = scoredLists[li];
            if (list is null || list.Count == 0)
            {
                continue;
            }

            double weight = weights is null ? 1.0 : weights[li];
            if (weight == 0.0)
            {
                continue;
            }

            if (list.Count == 1)
            {
                var only = list[0];
                ref var onlyRef = ref CollectionsMarshal.GetValueRefOrAddDefault(fused, only.DocumentId, out _);
                onlyRef += weight * 0.5;
                continue;
            }

            if (TryGetSpan(list, out var listSpan))
            {
                AccumulateDistributionSpan(fused, listSpan, weight, li);
                continue;
            }

            AccumulateDistributionList(fused, list, weight, li);
        }

        return MaterializeTopResults(fused, topK);
    }

    private static void AccumulateDistributionList(
        Dictionary<string, double> fused,
        IReadOnlyList<ScoredCandidate> list,
        double weight,
        int listIndex)
    {
        int count = list.Count;
        double sum = 0.0;
        double maxAbs = 0.0;
        for (int ci = 0; ci < count; ci++)
        {
            double s = list[ci].Score;
            sum += s;
            double abs = Math.Abs(s);
            if (abs > maxAbs)
            {
                maxAbs = abs;
            }
        }

        if (maxAbs > RescaleThreshold)
        {
            AccumulateDistributionListScaled(fused, list, weight, listIndex, maxAbs);
            return;
        }

        double mu = sum / count;
        double varSum = 0.0;
        for (int ci = 0; ci < count; ci++)
        {
            double d = list[ci].Score - mu;
            varSum += d * d;
        }

        double sigma = Math.Sqrt(varSum / (count - 1));
        if (sigma < ZeroVarianceEpsilon)
        {
            AccumulateZeroVarianceList(fused, list, weight, listIndex);
            return;
        }

        double low = mu - (3.0 * sigma);
        double high = mu + (3.0 * sigma);
        double invSpanWeight = weight / (high - low);

#if DEBUG
        var seen = new HashSet<string>(count, StringComparer.Ordinal);
#endif
        for (int ci = 0; ci < count; ci++)
        {
            var c = list[ci];
#if DEBUG
            System.Diagnostics.Debug.Assert(
                seen.Add(c.DocumentId),
                $"Duplicate DocumentId '{c.DocumentId}' in scoredLists[{listIndex}].");
#endif
            ref var scoreRef = ref CollectionsMarshal.GetValueRefOrAddDefault(fused, c.DocumentId, out _);
            scoreRef += (c.Score - low) * invSpanWeight;
        }
    }

    private static void AccumulateDistributionListScaled(
        Dictionary<string, double> fused,
        IReadOnlyList<ScoredCandidate> list,
        double weight,
        int listIndex,
        double scale)
    {
        int count = list.Count;
        double sumScaled = 0.0;
        for (int ci = 0; ci < count; ci++)
        {
            sumScaled += list[ci].Score / scale;
        }

        double muScaled = sumScaled / count;
        double varSumScaled = 0.0;
        for (int ci = 0; ci < count; ci++)
        {
            double d = (list[ci].Score / scale) - muScaled;
            varSumScaled += d * d;
        }

        double sigmaScaled = Math.Sqrt(varSumScaled / (count - 1));
        if (sigmaScaled == 0.0 || sigmaScaled < ZeroVarianceEpsilon / scale)
        {
            AccumulateZeroVarianceList(fused, list, weight, listIndex);
            return;
        }

        double lowScaled = muScaled - (3.0 * sigmaScaled);
        double highScaled = muScaled + (3.0 * sigmaScaled);
        double invSpanWeightScaled = weight / (highScaled - lowScaled);

#if DEBUG
        var seen = new HashSet<string>(count, StringComparer.Ordinal);
#endif
        for (int ci = 0; ci < count; ci++)
        {
            var c = list[ci];
#if DEBUG
            System.Diagnostics.Debug.Assert(
                seen.Add(c.DocumentId),
                $"Duplicate DocumentId '{c.DocumentId}' in scoredLists[{listIndex}].");
#endif
            ref var scoreRef = ref CollectionsMarshal.GetValueRefOrAddDefault(fused, c.DocumentId, out _);
            scoreRef += ((c.Score / scale) - lowScaled) * invSpanWeightScaled;
        }
    }

    private static void AccumulateZeroVarianceList(
        Dictionary<string, double> fused,
        IReadOnlyList<ScoredCandidate> list,
        double weight,
        int listIndex)
    {
        var halfWeight = weight * 0.5;
#if DEBUG
        var seenZ = new HashSet<string>(list.Count, StringComparer.Ordinal);
#endif
        for (int ci = 0; ci < list.Count; ci++)
        {
            var c = list[ci];
#if DEBUG
            System.Diagnostics.Debug.Assert(
                seenZ.Add(c.DocumentId),
                $"Duplicate DocumentId '{c.DocumentId}' in scoredLists[{listIndex}].");
#endif
            ref var zRef = ref CollectionsMarshal.GetValueRefOrAddDefault(fused, c.DocumentId, out _);
            zRef += halfWeight;
        }
    }

    private static void AccumulateDistributionSpan(
        Dictionary<string, double> fused,
        ReadOnlySpan<ScoredCandidate> listSpan,
        double weight,
        int listIndex)
    {
        double sum = 0.0;
        double maxAbs = 0.0;
        for (int ci = 0; ci < listSpan.Length; ci++)
        {
            double s = listSpan[ci].Score;
            sum += s;
            double abs = Math.Abs(s);
            if (abs > maxAbs)
            {
                maxAbs = abs;
            }
        }

        if (maxAbs > RescaleThreshold)
        {
            AccumulateDistributionSpanScaled(fused, listSpan, weight, listIndex, maxAbs);
            return;
        }

        double mu = sum / listSpan.Length;
        double varSum = 0.0;
        for (int ci = 0; ci < listSpan.Length; ci++)
        {
            double d = listSpan[ci].Score - mu;
            varSum += d * d;
        }

        double sigma = Math.Sqrt(varSum / (listSpan.Length - 1));
        if (sigma < ZeroVarianceEpsilon)
        {
            AccumulateZeroVarianceSpan(fused, listSpan, weight, listIndex);
            return;
        }

        double low = mu - (3.0 * sigma);
        double high = mu + (3.0 * sigma);
        double invSpanWeight = weight / (high - low);

#if DEBUG
        var seen = new HashSet<string>(listSpan.Length, StringComparer.Ordinal);
#endif
        for (int ci = 0; ci < listSpan.Length; ci++)
        {
            ref readonly var c = ref listSpan[ci];
#if DEBUG
            System.Diagnostics.Debug.Assert(
                seen.Add(c.DocumentId),
                $"Duplicate DocumentId '{c.DocumentId}' in scoredLists[{listIndex}].");
#endif
            ref var scoreRef = ref CollectionsMarshal.GetValueRefOrAddDefault(fused, c.DocumentId, out _);
            scoreRef += (c.Score - low) * invSpanWeight;
        }
    }

    private static void AccumulateDistributionSpanScaled(
        Dictionary<string, double> fused,
        ReadOnlySpan<ScoredCandidate> listSpan,
        double weight,
        int listIndex,
        double scale)
    {
        double sumScaled = 0.0;
        for (int ci = 0; ci < listSpan.Length; ci++)
        {
            sumScaled += listSpan[ci].Score / scale;
        }

        double muScaled = sumScaled / listSpan.Length;
        double varSumScaled = 0.0;
        for (int ci = 0; ci < listSpan.Length; ci++)
        {
            double d = (listSpan[ci].Score / scale) - muScaled;
            varSumScaled += d * d;
        }

        double sigmaScaled = Math.Sqrt(varSumScaled / (listSpan.Length - 1));
        if (sigmaScaled == 0.0 || sigmaScaled < ZeroVarianceEpsilon / scale)
        {
            AccumulateZeroVarianceSpan(fused, listSpan, weight, listIndex);
            return;
        }

        double lowScaled = muScaled - (3.0 * sigmaScaled);
        double highScaled = muScaled + (3.0 * sigmaScaled);
        double invSpanWeightScaled = weight / (highScaled - lowScaled);

#if DEBUG
        var seen = new HashSet<string>(listSpan.Length, StringComparer.Ordinal);
#endif
        for (int ci = 0; ci < listSpan.Length; ci++)
        {
            ref readonly var c = ref listSpan[ci];
#if DEBUG
            System.Diagnostics.Debug.Assert(
                seen.Add(c.DocumentId),
                $"Duplicate DocumentId '{c.DocumentId}' in scoredLists[{listIndex}].");
#endif
            ref var scoreRef = ref CollectionsMarshal.GetValueRefOrAddDefault(fused, c.DocumentId, out _);
            scoreRef += ((c.Score / scale) - lowScaled) * invSpanWeightScaled;
        }
    }

    private static void AccumulateZeroVarianceSpan(
        Dictionary<string, double> fused,
        ReadOnlySpan<ScoredCandidate> listSpan,
        double weight,
        int listIndex)
    {
        var halfWeight = weight * 0.5;
#if DEBUG
        var seenZ = new HashSet<string>(listSpan.Length, StringComparer.Ordinal);
#endif
        for (int ci = 0; ci < listSpan.Length; ci++)
        {
            ref readonly var c = ref listSpan[ci];
#if DEBUG
            System.Diagnostics.Debug.Assert(
                seenZ.Add(c.DocumentId),
                $"Duplicate DocumentId '{c.DocumentId}' in scoredLists[{listIndex}].");
#endif
            ref var zRef = ref CollectionsMarshal.GetValueRefOrAddDefault(fused, c.DocumentId, out _);
            zRef += halfWeight;
        }
    }
}
