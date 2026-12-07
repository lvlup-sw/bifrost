// =============================================================================
// <copyright file="CalendarMath.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Cronos;

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Scheduling;
#else
namespace Strategos.Services.Scheduling;
#endif

internal static class CalendarMath
{
    internal static DateTimeOffset CanonicalUtc(DateTimeOffset instant) =>
        FromUtcTicks(instant.UtcTicks);

    internal static DateTimeOffset FromUtcTicks(long ticks) =>
        new(ticks - (ticks % PortablePlatform.TicksPerMicrosecond), TimeSpan.Zero);

    internal static DateTimeOffset? Add(DateTimeOffset instant, TimeSpan duration)
    {
        var ticks = instant.UtcTicks;
        return duration.Ticks < -ticks || duration.Ticks > DateTimeOffset.MaxValue.UtcTicks - ticks
            ? null : FromUtcTicks(ticks + duration.Ticks);
    }

    // Treat Cronos as a wall-clock matcher. The compiled contract skips nonexistent
    // wall times and selects the earlier UTC instant of a repeated wall time.
    // Fast-paths canonical UTC where wall clock and UTC are identical (no gaps or folds).
    internal static DateTimeOffset? NextCron(CronExpression expression, TimeZoneInfo zone, DateTimeOffset after, bool preserveCronosTransitions)
    {
        if (ReferenceEquals(zone, TimeZoneInfo.Utc) || zone.Equals(TimeZoneInfo.Utc))
        {
            return expression.GetNextOccurrence(after, TimeZoneInfo.Utc);
        }

        if (preserveCronosTransitions)
        {
            return expression.GetNextOccurrence(after, zone)?.ToUniversalTime();
        }

        var wall = new DateTimeOffset(TimeZoneInfo.ConvertTime(after, zone).DateTime, TimeSpan.Zero);
        while (expression.GetNextOccurrence(wall, TimeZoneInfo.Utc) is { } candidate)
        {
            var local = candidate.DateTime;
            if (!zone.IsInvalidTime(local))
            {
                TimeSpan offset;
                if (zone.IsAmbiguousTime(local))
                {
                    var offsets = zone.GetAmbiguousTimeOffsets(local);
                    offset = offsets[0];
                    for (int i = 1; i < offsets.Length; i++)
                    {
                        if (offsets[i] > offset)
                        {
                            offset = offsets[i];
                        }
                    }
                }
                else
                {
                    offset = zone.GetUtcOffset(local);
                }

                var utcTicks = local.Ticks - offset.Ticks;
                if (utcTicks > after.UtcTicks && utcTicks <= DateTimeOffset.MaxValue.UtcTicks)
                {
                    return new DateTimeOffset(utcTicks, TimeSpan.Zero);
                }
            }

            wall = candidate;
        }

        return null;
    }

    internal static (TCursor Next, int Scanned) Scan<TCursor>(
        TCursor cursor, int limit, Func<TCursor, bool> includes, Func<TCursor, TCursor> consume)
    {
        var scanned = 0;
        while (scanned < limit && includes(cursor))
        {
            cursor = consume(cursor);
            scanned++;
        }

        return (cursor, scanned);
    }
}
