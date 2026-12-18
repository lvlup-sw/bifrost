namespace Bifrost.Execution;

/// <summary>The priority classes supported by the tenant-rotation policy.</summary>
public enum PoolWorkClass
{
    /// <summary>Work ordered by its original admission time.</summary>
    Batch,

    /// <summary>Work whose virtual admission time is advanced by a bounded credit.</summary>
    Interactive,

    /// <summary>Work with no interactive credit or batch penalty.</summary>
    Default,
}

/// <summary>Orders eligible work within a tenant turn.</summary>
/// <remarks>
/// Give each eligible tenant the next turn when it becomes eligible. After a claim, give a
/// still eligible tenant a fresh turn. Ineligible tenants do not occupy turns. Within the
/// selected turn, use increasing virtual time and then the original admission sequence.
/// </remarks>
/// <param name="VirtualTime">The admission time less the class credit, in microseconds.</param>
/// <param name="AdmissionSequence">A unique, monotonically increasing sequence in the pool.</param>
public readonly record struct DispatchRank(long VirtualTime, long AdmissionSequence) : IComparable<DispatchRank>, Bifrost.Concurrency.ITrustedNonThrowingComparable
{
    /// <summary>Creates the shared rank for an admission without changing its tie breaker.</summary>
    /// <param name="admittedAtMicroseconds">Original admission time on the pool's monotonic axis.</param>
    /// <param name="admissionSequence">The stable admission order within the pool.</param>
    /// <param name="workClass">The admission's work class.</param>
    /// <param name="interactiveCredit">The deployment's bounded interactive credit.</param>
    /// <returns>The virtual time and stable tie breaker.</returns>
    public static DispatchRank Create(long admittedAtMicroseconds, long admissionSequence, PoolWorkClass workClass,
        TimeSpan interactiveCredit)
        => Create(admittedAtMicroseconds, admissionSequence, workClass, interactiveCredit, TimeSpan.Zero);

    /// <summary>Applies the configured class offset, saturating at the signed rank limits.</summary>
    public static DispatchRank Create(long admittedAtMicroseconds, long admissionSequence, PoolWorkClass workClass,
        TimeSpan interactiveCredit, TimeSpan batchPenalty)
    {
        if (batchPenalty < TimeSpan.Zero || batchPenalty > TimeSpan.FromDays(365))
        {
            throw new ArgumentOutOfRangeException(nameof(batchPenalty));
        }

        if (interactiveCredit < TimeSpan.Zero || interactiveCredit > TimeSpan.FromDays(365))
        {
            throw new ArgumentOutOfRangeException(nameof(interactiveCredit));
        }

        long offset = workClass switch
        {
            PoolWorkClass.Batch => batchPenalty.Ticks / TimeSpan.TicksPerMicrosecond,
            PoolWorkClass.Default => 0,
            PoolWorkClass.Interactive => -interactiveCredit.Ticks / TimeSpan.TicksPerMicrosecond,
            _ => throw new ArgumentOutOfRangeException(nameof(workClass)),
        };

        long virtualTime = (long)Int128.Clamp((Int128)admittedAtMicroseconds + offset, long.MinValue, long.MaxValue);
        return new(virtualTime, admissionSequence);
    }

    /// <inheritdoc/>
    public int CompareTo(DispatchRank other)
    {
        int rank = this.VirtualTime.CompareTo(other.VirtualTime);
        return rank == 0 ? this.AdmissionSequence.CompareTo(other.AdmissionSequence) : rank;
    }

    /// <summary>Determines whether the left rank precedes the right rank.</summary>
    public static bool operator <(DispatchRank left, DispatchRank right) => left.CompareTo(right) < 0;

    /// <summary>Determines whether the left rank follows the right rank.</summary>
    public static bool operator >(DispatchRank left, DispatchRank right) => left.CompareTo(right) > 0;

    /// <summary>Determines whether the left rank precedes or equals the right rank.</summary>
    public static bool operator <=(DispatchRank left, DispatchRank right) => left.CompareTo(right) <= 0;

    /// <summary>Determines whether the left rank follows or equals the right rank.</summary>
    public static bool operator >=(DispatchRank left, DispatchRank right) => left.CompareTo(right) >= 0;
}
