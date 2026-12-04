using System.Buffers.Binary;
using System.Globalization;
using System.Text;

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Scheduling;
#else
namespace Strategos.Services.Scheduling;
#endif

internal static class IntervalScheduleJitter
{
    internal static bool IsValid(IntervalJitter? jitter, TimeSpan interval) =>
        jitter is null || jitter is { Fraction: >= 0 and <= 1 } &&
        jitter.MinimumSpacing.Ticks >= PortablePlatform.TicksPerMicrosecond && jitter.MinimumSpacing <= interval &&
        jitter.MinimumSpacing.Ticks % PortablePlatform.TicksPerMicrosecond == 0;

    internal static DateTimeOffset? Next(WorkflowSchedule schedule, DateTimeOffset previousDue)
    {
        var interval = schedule.Definition.Cadence.Interval!.Value;
        return CalendarMath.Add(NominalAt(schedule, previousDue), interval) is { } next ? Shift(schedule, next) : null;
    }

    // The minimum positive spacing caps every shift below half a period. The nearest grid instant is unique.
    internal static DateTimeOffset NominalAt(WorkflowSchedule schedule, DateTimeOffset due)
    {
        if (schedule.Definition.Cadence.Jitter is not { Fraction: > 0 })
        {
            return due;
        }

        long interval = schedule.Definition.Cadence.Interval!.Value.Ticks;
        long ordinal = Math.DivRem((due - schedule.Anchor).Ticks, interval, out long remainder);
        return schedule.Anchor.AddTicks((remainder > interval / 2 ? ordinal + 1 : ordinal) * interval);
    }

    // Only the grid points on either side of the cutoff can move across it.
    internal static (DateTimeOffset Last, long Count) LastBefore(WorkflowSchedule schedule, DateTimeOffset firstDue, DateTimeOffset cutoff)
    {
        var interval = schedule.Definition.Cadence.Interval!.Value;
        if (schedule.Definition.Cadence.Jitter is not { Fraction: > 0 })
        {
            long steps = ((cutoff - firstDue).Ticks - 1) / interval.Ticks;
            return (firstDue.AddTicks(steps * interval.Ticks), steps + 1);
        }

        var firstNominal = NominalAt(schedule, firstDue);
        long nearest = Math.Max(0, (cutoff - firstNominal).Ticks / interval.Ticks);
        var nominal = firstNominal.AddTicks(nearest * interval.Ticks);
        var due = Shift(schedule, nominal);
        if (CalendarMath.Add(nominal, interval) is { } following)
        {
            var followingDue = Shift(schedule, following);
            if (followingDue < cutoff)
            {
                return (followingDue, nearest + 2);
            }
        }

        return due < cutoff ? (due, nearest + 1) : (Shift(schedule, nominal - interval), nearest);
    }

    private static DateTimeOffset Shift(WorkflowSchedule schedule, DateTimeOffset nominal)
    {
        var cadence = schedule.Definition.Cadence;
        if (cadence.Jitter is not { Fraction: > 0 } jitter)
        {
            return nominal;
        }

        long period = cadence.Interval!.Value.Ticks;
        long slack = (period - jitter.MinimumSpacing.Ticks) / (2 * PortablePlatform.TicksPerMicrosecond);
        long requested = (long)(period / PortablePlatform.TicksPerMicrosecond * jitter.Fraction);
        long amplitude = Math.Min(slack, requested);
        if (amplitude == 0)
        {
            return nominal;
        }

        byte[] identity = schedule.PortableIntervalSeed is { } seed
            ? PortableIdentity(seed, (nominal - schedule.Anchor).Ticks / period)
            : NativeIdentity(schedule, nominal);
        string digest = PortablePlatform.Sha256Hex(identity);
        ulong sample = ulong.Parse(digest.Substring(0, 16), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture);
        long offset = (long)(sample % (ulong)((2 * amplitude) + 1)) - amplitude;
        return CalendarMath.Add(nominal, TimeSpan.FromTicks(offset * PortablePlatform.TicksPerMicrosecond)) ?? nominal;
    }

    private static byte[] NativeIdentity(WorkflowSchedule schedule, DateTimeOffset nominal)
    {
        var scope = schedule.Scope;
        return Encoding.UTF8.GetBytes(FormattableString.Invariant(
            $"bifrost-schedule-jitter-v1\0{scope.Service}\0{scope.Tenant}\0{scope.Key}\0{schedule.Definition.Generation}\0{nominal.UtcTicks}"));
    }

    private static byte[] PortableIdentity(Guid seed, long ordinal)
    {
        var bytes = new byte[24];
#if STRATEGOS_ANALYZER
        var guid = seed.ToByteArray();
        Array.Reverse(guid, 0, 4);
        Array.Reverse(guid, 4, 2);
        Array.Reverse(guid, 6, 2);
        guid.CopyTo(bytes, 0);
#else
        seed.TryWriteBytes(bytes, bigEndian: true, out _);
#endif
        BinaryPrimitives.WriteInt64BigEndian(bytes.AsSpan(16), ordinal);
        return bytes;
    }
}
