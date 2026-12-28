#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;

#if BIFROST_SCHEMA_LOCAL
namespace Bifrost.Schema.Transport;
#else
namespace Bifrost.Transport;
#endif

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

    internal static TimeSpan Delay(int retry, TimeSpan initial, TimeSpan maximum, Random? random = null)
        => TimeSpan.FromTicks((random ?? Random.Shared).NextInt64(Window(retry, initial, maximum).Ticks));

    /// <summary>Samples a whole number of milliseconds, inclusive at the lower end and exclusive at the upper end.</summary>
    internal static TimeSpan Milliseconds(int minimumInclusive, int maximumExclusive, Random? random = null) =>
        TimeSpan.FromMilliseconds((random ?? Random.Shared).Next(minimumInclusive, maximumExclusive));

    /// <summary>Samples the upper half of a reconnect window, starting at 50–100 ms and capped at 2.5–5 seconds.</summary>
    internal static TimeSpan Reconnect(int attempt, Random? random = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        int cap = Math.Min(5_000, 100 << Math.Min(attempt - 1, 6));
        return Milliseconds(cap / 2, cap + 1, random);
    }

    /// <summary>Samples a fraction of the interval, retaining sub-millisecond precision until the final tick conversion.</summary>
    internal static TimeSpan Fraction(TimeSpan interval, double minimum, double width, Random? random = null) =>
        TimeSpan.FromTicks((long)(interval.Ticks * (minimum + ((random ?? Random.Shared).NextDouble() * width))));

    internal static Task WaitAsync(
        int minimumInclusive,
        int maximumExclusive,
        CancellationToken cancellationToken,
        TimeProvider? timeProvider = null,
        Random? random = null) =>
        Task.Delay(Milliseconds(minimumInclusive, maximumExclusive, random), timeProvider ?? TimeProvider.System, cancellationToken);
}
