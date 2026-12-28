// =============================================================================
// <copyright file="CalendarMath.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Cronos;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Scheduling;
#else
namespace Bifrost.Services.Scheduling;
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
            if (TryResolveValidCandidate(zone, candidate.DateTime, after.UtcTicks, out var resolved))
            {
                return resolved;
            }

            wall = candidate;
        }

        return null;
    }

    private static bool TryResolveValidCandidate(TimeZoneInfo zone, DateTime local, long afterUtcTicks, out DateTimeOffset resolved)
    {
        if (zone.IsInvalidTime(local))
        {
            resolved = default;
            return false;
        }

        var offset = ResolveWallOffset(zone, local);
        var utcTicks = local.Ticks - offset.Ticks;
        if (utcTicks <= afterUtcTicks || utcTicks > DateTimeOffset.MaxValue.UtcTicks)
        {
            resolved = default;
            return false;
        }

        resolved = new DateTimeOffset(utcTicks, TimeSpan.Zero);
        return true;
    }

    private static TimeSpan ResolveWallOffset(TimeZoneInfo zone, DateTime local)
    {
        if (!zone.IsAmbiguousTime(local))
        {
            return zone.GetUtcOffset(local);
        }

        var offsets = zone.GetAmbiguousTimeOffsets(local);
        var maxOffset = offsets[0];
        for (int i = 1; i < offsets.Length; i++)
        {
            if (offsets[i] > maxOffset)
            {
                maxOffset = offsets[i];
            }
        }

        return maxOffset;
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
