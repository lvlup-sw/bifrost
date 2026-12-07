using System.Numerics;

namespace Strategos.Execution;

/// <summary>Versioned stripe assignment and eligible-head selection for a relaxed priority pool.</summary>
public sealed class RelaxedDispatchTopology
{
    /// <summary>The version of the sizing, assignment and sampling rules.</summary>
    public const int AlgorithmVersion = 1;

    /// <summary>Binds automatic sizing to the supplied processor or selector count, with an optional explicit override.</summary>
    public RelaxedDispatchTopology(int sizingInput, int? stripeCount = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(sizingInput);
        if (stripeCount is int count && (count is < 1 or > 1024 || !BitOperations.IsPow2(count)))
        {
            throw new ArgumentOutOfRangeException(nameof(stripeCount), "Use a power of two from 1 through 1024.");
        }

        this.SizingInput = sizingInput;
        this.ExplicitSizing = stripeCount.HasValue;
        this.StripeCount = stripeCount ?? (int)BitOperations.RoundUpToPowerOf2(4u * (uint)Math.Min(sizingInput, 256));
    }

    /// <summary>The processor or selector count at binding.</summary>
    public int SizingInput { get; }

    /// <summary>Whether the bound stripe count came from an explicit override.</summary>
    public bool ExplicitSizing { get; }

    /// <summary>The bound number of stripes.</summary>
    public int StripeCount { get; }

    /// <summary>Assigns a stable stripe using the version-one SplitMix64 finalizer.</summary>
    public int GetStripe(long admissionSequence)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(admissionSequence);
        var mixed = (ulong)admissionSequence;
        unchecked
        {
            mixed = (mixed ^ (mixed >> 30)) * 0xbf58476d1ce4e5b9UL;
            mixed = (mixed ^ (mixed >> 27)) * 0x94d049bb133111ebUL;
            mixed ^= mixed >> 31;
        }

        return (int)(mixed & (uint)(this.StripeCount - 1));
    }

    /// <summary>Samples two eligible heads with replacement, then searches cyclically for the first eligible head after both samples miss.</summary>
    /// <remarks>The caller owns admission and eligibility. Each probe returns the best current eligible item in that stripe.</remarks>
    public T? SelectEligible<T>(Func<int, T?> eligibleHead, Func<T, DispatchRank> rank, Random random)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(eligibleHead);
        ArgumentNullException.ThrowIfNull(rank);
        ArgumentNullException.ThrowIfNull(random);
        return this.SelectEligible(eligibleHead, rank, random, null);
    }

    internal T? SelectEligible<T>(Func<int, T?> eligibleHead, Func<T, DispatchRank> rank, Random random, Func<int, T?>? firstFrom)
        where T : class
    {
        if (this.StripeCount == 1)
        {
            return eligibleHead(0);
        }

        int firstStripe = random.Next(this.StripeCount);
        int secondStripe = random.Next(this.StripeCount);
        var first = eligibleHead(firstStripe);
        var second = firstStripe == secondStripe ? first : eligibleHead(secondStripe);
        if (first is not null)
        {
            return second is not null && rank(second) < rank(first) ? second : first;
        }

        if (second is not null)
        {
            return second;
        }

        int origin = random.Next(this.StripeCount);
        if (firstFrom is not null)
        {
            return firstFrom(origin);
        }

        for (int offset = 0; offset < this.StripeCount; offset++)
        {
            int stripe = (origin + offset) & (this.StripeCount - 1);
            if (stripe != firstStripe && stripe != secondStripe && eligibleHead(stripe) is { } head)
            {
                return head;
            }
        }

        return null;
    }
}
