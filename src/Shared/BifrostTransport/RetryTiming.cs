namespace Bifrost.Transport;

/// <summary>One-based retry number. Sample once at the decision boundary and persist the resulting instant.</summary>
internal static class RetryTiming
{
    internal static TimeSpan Window(int retry, TimeSpan initial, TimeSpan maximum)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(retry, 1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(initial, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(maximum, initial);
        int shifts = Math.Min(retry - 1, 62);
        return initial.Ticks > (maximum.Ticks >> shifts) ? maximum : TimeSpan.FromTicks(initial.Ticks << shifts);
    }

    internal static TimeSpan Delay(int retry, TimeSpan initial, TimeSpan maximum, Random random)
        => TimeSpan.FromTicks(random.NextInt64(Window(retry, initial, maximum).Ticks));
}
