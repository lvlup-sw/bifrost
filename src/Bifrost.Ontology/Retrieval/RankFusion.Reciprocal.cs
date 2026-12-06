// =============================================================================
// <copyright file="RankFusion.Reciprocal.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Runtime.InteropServices;

namespace Strategos.Ontology.Retrieval;

/// <summary>
/// Weighted Reciprocal Rank Fusion (Cormack 2009 generalized).
/// </summary>
public static partial class RankFusion
{
    // Aggregate fused scores by DocumentId.
    // A zero-weight list contributes nothing.
    // Debug builds assert that each list contains unique document IDs.
    // Break score ties by ascending ordinal document ID.
    /// <summary>
    /// Fuses multiple ranked lists into a single result list using weighted Reciprocal Rank
    /// Fusion (Cormack, Clarke, Buettcher SIGIR 2009; weighted form per the Elasticsearch /
    /// Bruch 2024 convention <c>weight_L / (k + rank_L(d))</c>).
    /// </summary>
    /// <param name="rankedLists">Input ranked lists. Each inner list is sorted by quality
    /// (rank 1 = top); ranks need not be contiguous; lists must not contain duplicate
    /// <see cref="RankedCandidate.DocumentId"/> values (enforced via <see cref="System.Diagnostics.Debug.Assert(bool)"/>).</param>
    /// <param name="weights">Optional per-list weights (must equal <c>rankedLists.Count</c>
    /// when non-null; every element must be ≥ 0). Null = all <c>1.0</c>, which produces
    /// bit-identical output to Cormack 2009 RRF.</param>
    /// <param name="k">RRF smoothing constant (default <c>60</c> per the original paper).
    /// Must be strictly positive.</param>
    /// <param name="topK">Maximum number of fused results to return (default <c>10</c>).
    /// Must be non-negative. <c>0</c> returns an empty list without computation.</param>
    /// <returns>The fused results sorted by <see cref="FusedResult.FusedScore"/> descending,
    /// with ties broken by <see cref="FusedResult.DocumentId"/> ordinal ascending. Each
    /// element's <see cref="FusedResult.Rank"/> is 1-indexed.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="rankedLists"/> is null.</exception>
    /// <exception cref="ArgumentException">Thrown when <paramref name="weights"/> is non-null
    /// and its length differs from <paramref name="rankedLists"/>, or when any weight is negative.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="k"/> &lt;= 0
    /// or when <paramref name="topK"/> &lt; 0.</exception>
    /// <remarks>
    /// Formula: <c>fused_score(d) = Σ_{L ∈ rankedLists} weight_L / (k + rank_L(d))</c>.
    /// Documents absent from a list contribute <c>0</c> from that list. A list with
    /// <c>weight_L = 0</c> contributes nothing. Sum is computed left-to-right in input order
    /// for float reproducibility (tolerance <c>1e-12</c>).
    /// </remarks>
    public static IReadOnlyList<FusedResult> Reciprocal(
        IReadOnlyList<IReadOnlyList<RankedCandidate>> rankedLists,
        IReadOnlyList<double>? weights = null,
        int k = 60,
        int topK = 10)
    {
        ArgumentNullException.ThrowIfNull(rankedLists);

        if (k <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(k), k, "k must be strictly positive.");
        }

        if (topK < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(topK), topK, "topK must be non-negative.");
        }

        if (weights is not null)
        {
            if (weights.Count != rankedLists.Count)
            {
                throw new ArgumentException(
                    $"weights length ({weights.Count}) must equal rankedLists count ({rankedLists.Count}).",
                    nameof(weights));
            }

            for (int wi = 0; wi < weights.Count; wi++)
            {
                if (weights[wi] < 0.0)
                {
                    throw new ArgumentException(
                        $"weights[{wi}] = {weights[wi]} must be ≥ 0.",
                        nameof(weights));
                }
            }
        }

        if (topK == 0 || rankedLists.Count == 0)
        {
            return Array.Empty<FusedResult>();
        }

        var estimatedCapacity = EstimateUniqueCapacity(rankedLists, weights);
        if (estimatedCapacity == 0)
        {
            return Array.Empty<FusedResult>();
        }

        var scores = new Dictionary<string, double>(estimatedCapacity);

        for (int li = 0; li < rankedLists.Count; li++)
        {
            var list = rankedLists[li];
            if (list is null || list.Count == 0)
            {
                continue;
            }

            double weight = weights is null ? 1.0 : weights[li];
            if (weight == 0.0)
            {
                continue;
            }

#if DEBUG
            var seen = new HashSet<string>(list.Count, StringComparer.Ordinal);
#endif
            if (TryGetSpan(list, out var listSpan))
            {
                for (int ci = 0; ci < listSpan.Length; ci++)
                {
                    ref readonly var cand = ref listSpan[ci];
#if DEBUG
                    System.Diagnostics.Debug.Assert(
                        seen.Add(cand.DocumentId),
                        $"Duplicate DocumentId '{cand.DocumentId}' in rankedLists[{li}].");
#endif
                    double contribution = weight / (k + cand.Rank);
                    ref var scoreRef = ref CollectionsMarshal.GetValueRefOrAddDefault(scores, cand.DocumentId, out var exists);
                    scoreRef = exists ? scoreRef + contribution : contribution;
                }
            }
            else
            {
                for (int ci = 0; ci < list.Count; ci++)
                {
                    var cand = list[ci];
#if DEBUG
                    System.Diagnostics.Debug.Assert(
                        seen.Add(cand.DocumentId),
                        $"Duplicate DocumentId '{cand.DocumentId}' in rankedLists[{li}].");
#endif
                    double contribution = weight / (k + cand.Rank);
                    ref var scoreRef = ref CollectionsMarshal.GetValueRefOrAddDefault(scores, cand.DocumentId, out var exists);
                    scoreRef = exists ? scoreRef + contribution : contribution;
                }
            }
        }

        return MaterializeTopResults(scores, topK);
    }

    internal static bool TryGetSpan<T>(IReadOnlyList<T> list, out ReadOnlySpan<T> span)
    {
        if (list is T[] array)
        {
            span = array;
            return true;
        }

        if (list is List<T> concreteList)
        {
            span = CollectionsMarshal.AsSpan(concreteList);
            return true;
        }

        span = default;
        return false;
    }

    internal static int EstimateUniqueCapacity<T>(IReadOnlyList<IReadOnlyList<T>> lists, IReadOnlyList<double>? weights)
    {
        var totalLen = 0;
        for (int i = 0; i < lists.Count; i++)
        {
            var list = lists[i];
            if (list is { Count: > 0 } && (weights is null || weights[i] > 0.0))
            {
                totalLen += list.Count;
            }
        }

        return Math.Min(totalLen, 65_536);
    }

    private static FusedResult[] MaterializeTopResults(Dictionary<string, double> scores, int topK)
    {
        var count = scores.Count;
        if (count == 0)
        {
            return Array.Empty<FusedResult>();
        }

        if (topK < count && topK <= 64)
        {
            return SelectTopKSmall(scores, topK);
        }

        var rented = ArrayPool<(string DocId, double Score)>.Shared.Rent(count);
        try
        {
            var span = rented.AsSpan(0, count);
            var idx = 0;
            foreach (var kv in scores)
            {
                span[idx++] = (kv.Key, kv.Value);
            }

            span.Sort(default(FusedCandidateComparer));

            var resultCount = Math.Min(topK, count);
            var results = new FusedResult[resultCount];
            for (var i = 0; i < resultCount; i++)
            {
                var entry = span[i];
                results[i] = new FusedResult(entry.DocId, entry.Score, i + 1);
            }

            span.Clear();
            return results;
        }
        finally
        {
            ArrayPool<(string DocId, double Score)>.Shared.Return(rented);
        }
    }

    private static FusedResult[] SelectTopKSmall(Dictionary<string, double> scores, int topK)
    {
        var rented = ArrayPool<(string DocId, double Score)>.Shared.Rent(topK);
        try
        {
            var buf = rented.AsSpan(0, topK);
            var filled = 0;
            var worstScore = double.NegativeInfinity;

            foreach (var kv in scores)
            {
                var candScore = kv.Value;
                if (filled == topK && candScore < worstScore)
                {
                    continue;
                }

                var candId = kv.Key;
                if (filled == topK
                    && candScore == worstScore
                    && string.CompareOrdinal(candId, buf[topK - 1].DocId) >= 0)
                {
                    continue;
                }

                var limit = filled < topK ? filled : topK - 1;
                var pos = limit;
                while (pos > 0)
                {
                    var prev = buf[pos - 1];
                    if (candScore > prev.Score
                        || (candScore == prev.Score && string.CompareOrdinal(candId, prev.DocId) < 0))
                    {
                        buf[pos] = prev;
                        pos--;
                    }
                    else
                    {
                        break;
                    }
                }

                buf[pos] = (candId, candScore);
                if (filled < topK)
                {
                    filled++;
                }

                if (filled == topK)
                {
                    worstScore = buf[topK - 1].Score;
                }
            }

            var results = new FusedResult[filled];
            for (var i = 0; i < filled; i++)
            {
                var entry = buf[i];
                results[i] = new FusedResult(entry.DocId, entry.Score, i + 1);
            }

            buf.Slice(0, filled).Clear();
            return results;
        }
        finally
        {
            ArrayPool<(string DocId, double Score)>.Shared.Return(rented);
        }
    }

    private readonly struct FusedCandidateComparer : IComparer<(string DocId, double Score)>
    {
        public int Compare((string DocId, double Score) x, (string DocId, double Score) y)
        {
            var scoreCmp = y.Score.CompareTo(x.Score);
            return scoreCmp != 0 ? scoreCmp : string.CompareOrdinal(x.DocId, y.DocId);
        }
    }
}
