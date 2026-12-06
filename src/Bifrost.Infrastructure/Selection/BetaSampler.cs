// =============================================================================
// <copyright file="BetaSampler.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;

namespace Strategos.Infrastructure.Selection;

/// <summary>
/// High-throughput zero-allocation Beta(alpha, beta) sampler using Marsaglia-Tsang Gamma
/// generation paired with stack-local Marsaglia polar standard-normal variate caching.
/// </summary>
internal static class BetaSampler
{
    /// <summary>
    /// Samples from a Beta(alpha, beta) distribution in the range [0, 1].
    /// </summary>
    /// <param name="random">The random number generator.</param>
    /// <param name="alpha">The positive finite alpha parameter.</param>
    /// <param name="beta">The positive finite beta parameter.</param>
    /// <returns>A Beta-distributed random sample.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static double SampleBeta(Random random, double alpha, double beta)
    {
        var hasSpare = false;
        var spare = 0.0;

        var x = SampleGamma(random, alpha, ref hasSpare, ref spare);
        var y = SampleGamma(random, beta, ref hasSpare, ref spare);
        var sum = x + y;

        if (sum < double.Epsilon)
        {
            return 0.5;
        }

        return x / sum;
    }

    /// <summary>
    /// Checks whether <paramref name="agentId"/> is excluded by <paramref name="excludedList"/> or <paramref name="excludedSet"/>.
    /// </summary>
    /// <param name="agentId">The candidate agent identifier.</param>
    /// <param name="excludedList">Optional small exclusion list.</param>
    /// <param name="excludedSet">Optional hash set for larger exclusion lists.</param>
    /// <returns><c>true</c> if the candidate is excluded; otherwise, <c>false</c>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool IsExcluded(
        string agentId,
        IReadOnlyList<string>? excludedList,
        IReadOnlySet<string>? excludedSet)
    {
        if (excludedSet is not null)
        {
            return excludedSet.Contains(agentId);
        }

        if (excludedList is not null)
        {
            var count = excludedList.Count;
            for (var i = 0; i < count; i++)
            {
                if (string.Equals(excludedList[i], agentId, StringComparison.Ordinal))
                {
                    return true;
                }
            }
        }

        return false;
    }

    /// <summary>
    /// Prepares exclusion lookup structures, avoiding heap allocation when exclusions are empty, small, or already a set.
    /// </summary>
    /// <param name="excludedAgents">The optional excluded agents collection.</param>
    /// <param name="smallList">Receives the direct list when count is 1..8.</param>
    /// <param name="lookupSet">Receives the set when count exceeds 8 or input is already an <see cref="IReadOnlySet{T}"/>.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void PrepareExclusions(
        IReadOnlyList<string>? excludedAgents,
        out IReadOnlyList<string>? smallList,
        out IReadOnlySet<string>? lookupSet)
    {
        if (excludedAgents is null || excludedAgents.Count == 0)
        {
            smallList = null;
            lookupSet = null;
            return;
        }

        if (excludedAgents is IReadOnlySet<string> existingSet)
        {
            smallList = null;
            lookupSet = existingSet;
            return;
        }

        if (excludedAgents.Count <= 8)
        {
            smallList = excludedAgents;
            lookupSet = null;
            return;
        }

        smallList = null;
        lookupSet = new HashSet<string>(excludedAgents, StringComparer.Ordinal);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double SampleGamma(Random random, double shape, ref bool hasSpare, ref double spare)
    {
        if (!double.IsFinite(shape) || shape <= 0.0)
        {
            ThrowInvalidShape(shape);
        }

        if (shape < 1.0)
        {
            return SampleGammaMarsagliaTsang(random, shape + 1.0, ref hasSpare, ref spare)
                * Math.Pow(random.NextDouble(), 1.0 / shape);
        }

        return SampleGammaMarsagliaTsang(random, shape, ref hasSpare, ref spare);
    }

    private static double SampleGammaMarsagliaTsang(
        Random random,
        double shape,
        ref bool hasSpare,
        ref double spare)
    {
        var d = shape - (1.0 / 3.0);
        var c = 1.0 / Math.Sqrt(9.0 * d);

        while (true)
        {
            double x;
            double v;

            do
            {
                x = SampleStandardNormal(random, ref hasSpare, ref spare);
                v = 1.0 + (c * x);
            }
            while (v <= 0.0);

            v = v * v * v;
            var u = random.NextDouble();
            var x2 = x * x;

            if (u < 1.0 - (0.0331 * x2 * x2))
            {
                return d * v;
            }

            if (Math.Log(u) < (0.5 * x2) + (d * (1.0 - v + Math.Log(v))))
            {
                return d * v;
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double SampleStandardNormal(Random random, ref bool hasSpare, ref double spare)
    {
        if (hasSpare)
        {
            hasSpare = false;
            return spare;
        }

        double u;
        double v;
        double s;

        do
        {
            u = (2.0 * random.NextDouble()) - 1.0;
            v = (2.0 * random.NextDouble()) - 1.0;
            s = (u * u) + (v * v);
        }
        while (s >= 1.0 || s == 0.0);

        var scale = Math.Sqrt((-2.0 * Math.Log(s)) / s);
        spare = v * scale;
        hasSpare = true;
        return u * scale;
    }

    private static void ThrowInvalidShape(double shape)
    {
        throw new ArgumentOutOfRangeException(
            nameof(shape),
            shape,
            "Belief parameters must be finite and positive.");
    }
}
