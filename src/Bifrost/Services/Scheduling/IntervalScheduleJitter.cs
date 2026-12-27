// =============================================================================
// <copyright file="IntervalScheduleJitter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers.Binary;
using System.Globalization;
#if !BIFROST_ANALYZER
using System.Security.Cryptography;
#endif
using System.Text;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Scheduling;
#else
namespace Bifrost.Services.Scheduling;
#endif

internal static class IntervalScheduleJitter
{
    internal static bool IsValid(IntervalJitter? jitter, TimeSpan interval) =>
        jitter is null || jitter is { Fraction: >= 0 and <= 1 } &&
        jitter.MinimumSpacing.Ticks >= PortablePlatform.TicksPerMicrosecond && jitter.MinimumSpacing <= interval &&
        jitter.MinimumSpacing.Ticks % PortablePlatform.TicksPerMicrosecond == 0;

    internal static DateTimeOffset? Next(WorkflowSchedule schedule, DateTimeOffset previousDue)
    {
        var interval = schedule.Definition.Cadence.Interval ?? throw new InvalidOperationException("Interval cadence requires an interval.");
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

        long period = (cadence.Interval ?? throw new InvalidOperationException("Interval cadence requires an interval.")).Ticks;
        long slack = (period - jitter.MinimumSpacing.Ticks) / (2 * PortablePlatform.TicksPerMicrosecond);
        long requested = (long)(period / PortablePlatform.TicksPerMicrosecond * jitter.Fraction);
        long amplitude = Math.Min(slack, requested);
        if (amplitude == 0)
        {
            return nominal;
        }

        ulong sample = SampleDigestUInt64(schedule, nominal, period);
        long offset = (long)(sample % (ulong)((2 * amplitude) + 1)) - amplitude;
        return CalendarMath.Add(nominal, TimeSpan.FromTicks(offset * PortablePlatform.TicksPerMicrosecond)) ?? nominal;
    }

#if !BIFROST_ANALYZER
    private static ulong SampleDigestUInt64(WorkflowSchedule schedule, DateTimeOffset nominal, long period)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        if (schedule.PortableIntervalSeed is { } seed)
        {
            Span<byte> portableBytes = stackalloc byte[24];
            seed.TryWriteBytes(portableBytes, bigEndian: true, out _);
            BinaryPrimitives.WriteInt64BigEndian(portableBytes.Slice(16), (nominal - schedule.Anchor).Ticks / period);
            SHA256.HashData(portableBytes, hash);
            return BinaryPrimitives.ReadUInt64BigEndian(hash);
        }

        var scope = schedule.Scope;
        long generation = schedule.Definition.Generation;
        long utcTicks = nominal.UtcTicks;
        ReadOnlySpan<byte> prefix = "bifrost-schedule-jitter-v1\0"u8;

        int maxBytes = prefix.Length
            + Encoding.UTF8.GetMaxByteCount(scope.Service.Length)
            + Encoding.UTF8.GetMaxByteCount(scope.Tenant.Length)
            + Encoding.UTF8.GetMaxByteCount(scope.Key.Length)
            + 48;

        if (maxBytes <= 512)
        {
            Span<byte> utf8 = stackalloc byte[512];
            int pos = WriteNativeIdentity(utf8, prefix, scope, generation, utcTicks);
            SHA256.HashData(utf8.Slice(0, pos), hash);
            return BinaryPrimitives.ReadUInt64BigEndian(hash);
        }

        byte[] fallback = Encoding.UTF8.GetBytes(FormattableString.Invariant(
            $"bifrost-schedule-jitter-v1\0{scope.Service}\0{scope.Tenant}\0{scope.Key}\0{generation}\0{utcTicks}"));
        SHA256.HashData(fallback, hash);
        return BinaryPrimitives.ReadUInt64BigEndian(hash);
    }

    private static int WriteNativeIdentity(
        Span<byte> dest,
        ReadOnlySpan<byte> prefix,
        ScheduleScope scope,
        long generation,
        long utcTicks)
    {
        prefix.CopyTo(dest);
        int pos = prefix.Length;
        pos += Encoding.UTF8.GetBytes(scope.Service.AsSpan(), dest.Slice(pos));
        dest[pos++] = 0;
        pos += Encoding.UTF8.GetBytes(scope.Tenant.AsSpan(), dest.Slice(pos));
        dest[pos++] = 0;
        pos += Encoding.UTF8.GetBytes(scope.Key.AsSpan(), dest.Slice(pos));
        dest[pos++] = 0;
        _ = generation.TryFormat(dest.Slice(pos), out int genWritten, default, CultureInfo.InvariantCulture);
        pos += genWritten;
        dest[pos++] = 0;
        _ = utcTicks.TryFormat(dest.Slice(pos), out int ticksWritten, default, CultureInfo.InvariantCulture);
        pos += ticksWritten;
        return pos;
    }
#else
    private static ulong SampleDigestUInt64(WorkflowSchedule schedule, DateTimeOffset nominal, long period)
    {
        byte[] identity = schedule.PortableIntervalSeed is { } seed
            ? PortableIdentity(seed, (nominal - schedule.Anchor).Ticks / period)
            : NativeIdentity(schedule, nominal);
        string digest = PortablePlatform.Sha256Hex(identity);
        return ulong.Parse(digest.Substring(0, 16), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture);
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
        var guid = seed.ToByteArray();
        Array.Reverse(guid, 0, 4);
        Array.Reverse(guid, 4, 2);
        Array.Reverse(guid, 6, 2);
        guid.CopyTo(bytes, 0);
        BinaryPrimitives.WriteInt64BigEndian(bytes.AsSpan(16), ordinal);
        return bytes;
    }
#endif
}
