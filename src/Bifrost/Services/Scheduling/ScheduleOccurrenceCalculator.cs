// =============================================================================
// <copyright file="ScheduleOccurrenceCalculator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#if !BIFROST_ANALYZER
using System.Buffers;
using System.Security.Cryptography;
#endif
using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

#if !BIFROST_ANALYZER
using BitFaster.Caching;
using BitFaster.Caching.Lfu;
using BitFaster.Caching.Scheduler;
#endif

#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

using Cronos;

// Also compiled into the netstandard2.0 generators, where ArgumentNullException.ThrowIfNull does not exist.
#pragma warning disable CA1510

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Scheduling;
#else
namespace Bifrost.Services.Scheduling;
#endif

/// <summary>Evaluates portable calendars and missed occurrences independently of the wake provider.</summary>
public static class ScheduleOccurrenceCalculator
{
    private const int ScanLimit = 512;
    private const int BatchLimit = 100;
    private const long MaxGeneration = 9_007_199_254_740_991;
    private static readonly Encoding ManualRequestEncoding = new UTF8Encoding(false, true);

#if !BIFROST_ANALYZER
    internal const int MaxCachedExpressions = 4096;
    private static readonly ICache<string, TimeZoneInfo> TimeZoneCache =
        new ConcurrentLfuBuilder<string, TimeZoneInfo>()
            .WithConcurrencyLevel(Environment.ProcessorCount)
            .WithCapacity(MaxCachedExpressions)
            .WithScheduler(new ForegroundScheduler())
            .WithKeyComparer(StringComparer.Ordinal)
            .Build();

    private static readonly ICache<string, CachedCron> CronCache =
        new ConcurrentLfuBuilder<string, CachedCron>()
            .WithConcurrencyLevel(Environment.ProcessorCount)
            .WithCapacity(MaxCachedExpressions)
            .WithScheduler(new ForegroundScheduler())
            .WithKeyComparer(StringComparer.Ordinal)
            .Build();

    internal static int CachedCronCount => CronCache.Count;

    internal static int CachedTimeZoneCount => TimeZoneCache.Count;
#endif

    /// <summary>Checks the compiled cadence, timezone, generation and missed-occurrence policy.</summary>
    public static bool IsValid(ScheduleDefinition definition)
    {
        try
        {
            _ = Prepare(definition);
            return HasValidMetadata(definition);
        }
        catch (Exception e) when (e is ArgumentException or FormatException or JsonException or TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            return false;
        }
    }

    /// <summary>Validates an installation and calculates its first due instant.</summary>
    public static WorkflowScheduleState Initialize(WorkflowSchedule schedule) => Initialize(schedule, null);

    internal static WorkflowScheduleState Initialize(
        WorkflowSchedule schedule, Func<DateTimeOffset, DateTimeOffset?>? registered)
    {
        PortablePlatform.ThrowIfNull(schedule, nameof(schedule));
        PortablePlatform.ThrowIfNull(schedule.Scope, nameof(schedule.Scope));
        PortablePlatform.ThrowIfNull(schedule.Definition, nameof(schedule.Definition));
        CheckScope(schedule.Scope);

        var definition = schedule.Definition;
        PreparedCadence prepared;
        try
        {
            prepared = Prepare(definition);
        }
        catch (Exception e) when (e is ArgumentException or FormatException or JsonException or TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            throw new ArgumentException("The schedule, scope and original deployment settings must form a valid compiled generation.", nameof(schedule), e);
        }

        if ((schedule.ExecutionTimeout is not null || schedule.AttemptRetry is not null) &&
            (definition.Target != ScheduleTargetKind.Job || schedule.Overlap == ScheduleOverlapPolicy.QueueAll ||
             schedule.ExecutionTimeout is { } timeout && (timeout.Ticks < PortablePlatform.TicksPerMicrosecond || timeout.Ticks > Retry.MaximumDelayTicks) ||
             schedule.AttemptRetry is { } retry && Retry.Error(retry.MaxAttempts, retry.Delay) is not null))
        {
            throw new ArgumentException("Use a bounded timeout and retry budget on a job schedule with SkipIfActive or KeepOnePending.", nameof(schedule));
        }

        if (schedule.Overlap is < ScheduleOverlapPolicy.QueueAll or > ScheduleOverlapPolicy.KeepOnePending ||
            !HasValidMetadata(definition) || definition.Job is null || definition.Input is null ||
            (schedule.PortableIntervalSeed is { } seed && (seed == Guid.Empty || definition.Cadence.Kind != CadenceKind.Interval)) ||
            (schedule.PortableCronTransitions && definition.Cadence.Kind != CadenceKind.Cron) ||
            schedule.Scope.Key != definition.Key || string.IsNullOrWhiteSpace(schedule.GraphDigest) ||
            schedule.MissedAfter < TimeSpan.Zero || schedule.AdmissionWindow.Ticks < PortablePlatform.TicksPerMicrosecond)
        {
            throw new ArgumentException("The schedule, scope and original deployment settings must form a valid compiled generation.", nameof(schedule));
        }

        var canonicalAnchor = CanonicalUtc(schedule.Anchor);
        var normalized = schedule.Anchor.Offset == TimeSpan.Zero && schedule.Anchor.UtcTicks == canonicalAnchor.UtcTicks
            ? schedule
            : schedule with { Anchor = canonicalAnchor };

        var first = ResolveFirstDueInstant(normalized, prepared, registered);
        return new WorkflowScheduleState(normalized, first >= normalized.Anchor ? first : null);
    }

    private static DateTimeOffset? ResolveFirstDueInstant(
        WorkflowSchedule normalized,
        PreparedCadence prepared,
        Func<DateTimeOffset, DateTimeOffset?>? registered)
    {
        if (normalized.Runtime is { RunNow: true } initial && !Excluded(initial, prepared.Zone, normalized.Anchor))
        {
            return normalized.Anchor;
        }

        if (normalized.Definition.Cadence.Kind == CadenceKind.OneShot)
        {
            var oneShotAt = normalized.Definition.Cadence.At
                ?? throw new InvalidOperationException("One-shot cadence requires a target timestamp.");
            return CanonicalUtc(oneShotAt);
        }

        return Next(normalized, prepared, normalized.Anchor, registered, checkSpacing: false);
    }

    /// <summary>Calculates a bounded batch from the persisted cursor and an explicit clock.</summary>
    public static WorkflowSchedulePlan Reconcile(WorkflowScheduleState state, DateTimeOffset now) => Reconcile(state, now, null);

    // Advances missed occurrences without per-step record allocations or closures,
    // using closed-form jumps for both interval schedules and periodic UTC cron calendars.
    internal static WorkflowSchedulePlan Reconcile(WorkflowScheduleState state, DateTimeOffset now,
        Func<DateTimeOffset, DateTimeOffset?>? registered)
    {
        PortablePlatform.ThrowIfNull(state, nameof(state));
        now = CanonicalUtc(now);
        if (state.Lifecycle != ScheduleLifecycle.Active || state.NextAt is not { } cursor || cursor > now)
        {
            return new WorkflowSchedulePlan(state, []);
        }

        var schedule = state.Schedule;
        var definition = schedule.Definition;
        var cadence = Prepare(definition);

        DateTimeOffset windowThrough;
        DateTimeOffset lateBefore;
        long initialLate;
        long lateCount;
        DateTimeOffset? latestLate;
        bool lateSettled;

        if (state.Window is { } existingWindow)
        {
            windowThrough = existingWindow.Through;
            lateBefore = existingWindow.LateBefore;
            initialLate = existingWindow.LateCount;
            lateCount = initialLate;
            latestLate = existingWindow.LatestLate;
            lateSettled = existingWindow.LateSettled;
        }
        else
        {
            windowThrough = now;
            lateBefore = CalendarMath.Add(now, -schedule.MissedAfter) ?? DateTimeOffset.MinValue;
            initialLate = 0;
            lateCount = 0;
            latestLate = null;
            lateSettled = false;
        }

        ImmutableArray<WorkflowOccurrence>.Builder? occurrences = null;
        DateTimeOffset? next = cursor;
        int scanned = 0;

        bool supportsFastForward = definition.Cadence.Kind == CadenceKind.Interval
            || (definition.Cadence.Kind == CadenceKind.Cron
                && schedule.Runtime is not { ExcludedDates.Length: > 0 }
                && ReferenceEquals(cadence.Zone, TimeZoneInfo.Utc)
                && cadence.UtcExactPeriod.HasValue);

        while (scanned < ScanLimit
            && next is { } instant
            && instant < lateBefore
            && (occurrences?.Count ?? 0) < BatchLimit
            && !CanSkipMissed(definition, supportsFastForward, lateCount))
        {
            latestLate = instant;
            lateCount++;
            if (definition.Missed == MissedOccurrencePolicy.Replay && lateCount <= definition.ReplayLimit)
            {
                occurrences ??= ImmutableArray.CreateBuilder<WorkflowOccurrence>();
                occurrences.Add(Occurrence(schedule, instant, now));
            }

            next = Next(schedule, cadence, instant, registered);
            scanned++;
        }

        if (next is { } late && late < lateBefore && scanned < ScanLimit && (occurrences?.Count ?? 0) < BatchLimit &&
            CanSkipMissed(definition, supportsFastForward, lateCount))
        {
            if (definition.Cadence.Kind == CadenceKind.Interval)
            {
                var (last, count) = IntervalScheduleJitter.LastBefore(schedule, late, lateBefore);
                latestLate = last;
                lateCount += count;
                next = Next(schedule, cadence, last, registered);
            }
            else
            {
                FastForwardUtcCron(
                    schedule,
                    cadence.Cron!,
                    cadence.UtcExactPeriod!.Value,
                    lateBefore,
                    ref next,
                    ref latestLate,
                    ref lateCount,
                    ref scanned);
            }
        }

        if ((next is { } stillLate && stillLate < lateBefore) || (occurrences?.Count ?? 0) == BatchLimit)
        {
            var partialWindow = next.HasValue
                ? new ScheduleSweepWindow(windowThrough, lateBefore, lateCount, latestLate, lateSettled)
                : null;
            return new WorkflowSchedulePlan(
                state with { NextAt = next, Window = partialWindow },
                occurrences is null ? [] : occurrences.ToImmutable())
            {
                NewlyMissed = lateCount - initialLate,
            };
        }

        if (!lateSettled && definition.Missed == MissedOccurrencePolicy.Coalesce && latestLate is { } latest)
        {
            occurrences ??= ImmutableArray.CreateBuilder<WorkflowOccurrence>();
            occurrences.Add(Occurrence(schedule, latest, now));
        }

        lateSettled = true;
        while (scanned < ScanLimit
            && next is { } due
            && due <= windowThrough
            && (occurrences?.Count ?? 0) < BatchLimit)
        {
            occurrences ??= ImmutableArray.CreateBuilder<WorkflowOccurrence>();
            occurrences.Add(Occurrence(schedule, due, now));
            next = Next(schedule, cadence, due, registered);
            scanned++;
        }

        var pending = next is { } remaining && remaining <= windowThrough
            ? new ScheduleSweepWindow(windowThrough, lateBefore, lateCount, latestLate, lateSettled)
            : null;
        return new WorkflowSchedulePlan(
            state with { NextAt = next, Window = pending },
            occurrences is null ? [] : occurrences.ToImmutable())
        {
            NewlyMissed = lateCount - initialLate,
        };
    }

    private static bool CanSkipMissed(ScheduleDefinition definition, bool supportsFastForward, long lateCount) =>
        supportsFastForward &&
        (definition.Missed != MissedOccurrencePolicy.Replay || lateCount >= definition.ReplayLimit);

    private static void FastForwardUtcCron(
        WorkflowSchedule schedule,
        CronExpression cron,
        TimeSpan period,
        DateTimeOffset lateBefore,
        ref DateTimeOffset? next,
        ref DateTimeOffset? latestLate,
        ref long lateCount,
        ref int scanned)
    {
        var initialLate = next!.Value;
        latestLate = initialLate;
        lateCount++;
        scanned++;
        next = CalendarMath.NextCron(cron, TimeZoneInfo.Utc, initialLate, preserveCronosTransitions: schedule.PortableCronTransitions);
        if (next is not { } firstLate || firstLate >= lateBefore || scanned >= ScanLimit)
        {
            return;
        }

        if (period.Ticks == TimeSpan.TicksPerMinute)
        {
            long skipped = ((lateBefore - firstLate).Ticks - 1) / TimeSpan.TicksPerMinute + 1;
            var last = firstLate.AddTicks((skipped - 1) * TimeSpan.TicksPerMinute);
            latestLate = last;
            lateCount += skipped;
            scanned += (int)Math.Min(skipped, ScanLimit - scanned);
            next = CalendarMath.Add(last, TimeSpan.FromMinutes(1));
            return;
        }

        var periodEnd = CalendarMath.Add(firstLate, period);
        if (periodEnd is { } bound && bound <= lateBefore)
        {
            FastForwardPeriodicUtcCron(
                schedule,
                cron,
                period,
                firstLate,
                bound,
                lateBefore,
                ref next,
                ref latestLate,
                ref lateCount,
                ref scanned);
            return;
        }

        while (scanned < ScanLimit && next is { } rem && rem < lateBefore)
        {
            latestLate = rem;
            lateCount++;
            scanned++;
            next = CalendarMath.NextCron(cron, TimeZoneInfo.Utc, rem, preserveCronosTransitions: schedule.PortableCronTransitions);
        }
    }

    private static void FastForwardPeriodicUtcCron(
        WorkflowSchedule schedule,
        CronExpression cron,
        TimeSpan period,
        DateTimeOffset firstLate,
        DateTimeOffset bound,
        DateTimeOffset lateBefore,
        ref DateTimeOffset? next,
        ref DateTimeOffset? latestLate,
        ref long lateCount,
        ref int scanned)
    {
        long perPeriod = 0;
        DateTimeOffset lastInPeriod = firstLate;
        DateTimeOffset? probe = firstLate;
        int budget = ScanLimit - scanned;
        int probeSteps = 0;

        while (probe is { } candidate && candidate < bound && probeSteps < budget)
        {
            lastInPeriod = candidate;
            perPeriod++;
            probeSteps++;
            probe = CalendarMath.NextCron(cron, TimeZoneInfo.Utc, candidate, preserveCronosTransitions: schedule.PortableCronTransitions);
        }

        if (probe is not { } reached || reached < bound || perPeriod <= 0)
        {
            latestLate = lastInPeriod;
            lateCount += perPeriod;
            scanned += probeSteps;
            next = probe;
            return;
        }

        long fullPeriods = (lateBefore - firstLate).Ticks / period.Ticks;
        long skipped = fullPeriods * perPeriod;
        lateCount += skipped;
        latestLate = lastInPeriod.AddTicks((fullPeriods - 1) * period.Ticks);
        next = firstLate.AddTicks(fullPeriods * period.Ticks);

        int tailBudget = budget - probeSteps;
        while (tailBudget > 0 && next is { } tail && tail < lateBefore)
        {
            latestLate = tail;
            lateCount++;
            skipped++;
            tailBudget--;
            next = CalendarMath.NextCron(cron, TimeZoneInfo.Utc, tail, preserveCronosTransitions: schedule.PortableCronTransitions);
        }

        scanned += (int)Math.Min(skipped, ScanLimit - scanned);
    }

    /// <summary>Returns the canonical UTC microsecond used by all provider identities.</summary>
    public static DateTimeOffset CanonicalUtc(DateTimeOffset instant) =>
        CalendarMath.CanonicalUtc(instant);

    /// <summary>Hashes the service, tenant, schedule, generation and nominal UTC instant.</summary>
    public static string OccurrenceId(ScheduleScope scope, long generation, DateTimeOffset nominal)
    {
        CheckScope(scope);
        PortablePlatform.ThrowIfLessThan(generation, 1, nameof(generation));
        PortablePlatform.ThrowIfGreaterThan(generation, MaxGeneration, nameof(generation));
        long canonicalTicks = CanonicalUtc(nominal).UtcTicks;

#if !BIFROST_ANALYZER
        ReadOnlySpan<byte> prefix = "bifrost-schedule-v2\0"u8;
        int maxBytes = prefix.Length
            + Encoding.UTF8.GetMaxByteCount(scope.Service.Length)
            + Encoding.UTF8.GetMaxByteCount(scope.Tenant.Length)
            + Encoding.UTF8.GetMaxByteCount(scope.Key.Length)
            + 48;

        if (maxBytes <= 512)
        {
            Span<byte> utf8 = stackalloc byte[512];
            prefix.CopyTo(utf8);
            int pos = prefix.Length;
            pos += Encoding.UTF8.GetBytes(scope.Service.AsSpan(), utf8.Slice(pos));
            utf8[pos++] = 0;
            pos += Encoding.UTF8.GetBytes(scope.Tenant.AsSpan(), utf8.Slice(pos));
            utf8[pos++] = 0;
            pos += Encoding.UTF8.GetBytes(scope.Key.AsSpan(), utf8.Slice(pos));
            utf8[pos++] = 0;
            _ = generation.TryFormat(utf8.Slice(pos), out int genWritten, default, CultureInfo.InvariantCulture);
            pos += genWritten;
            utf8[pos++] = 0;
            _ = canonicalTicks.TryFormat(utf8.Slice(pos), out int ticksWritten, default, CultureInfo.InvariantCulture);
            pos += ticksWritten;

            Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
            SHA256.HashData(utf8.Slice(0, pos), hash);
            return Convert.ToHexStringLower(hash);
        }
#endif

        var input = FormattableString.Invariant(
            $"bifrost-schedule-v2\0{scope.Service}\0{scope.Tenant}\0{scope.Key}\0{generation}\0{canonicalTicks}");
        return PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(input));
    }

    /// <summary>Hashes the scoped manual request independently of delivery time and calendar identity.</summary>
    public static string ManualOccurrenceId(ScheduleScope scope, string requestId)
    {
        CheckScope(scope);
        PortablePlatform.ThrowIfNullOrWhiteSpace(requestId, nameof(requestId));
        if (requestId.IndexOf('\0') >= 0 || ManualRequestEncoding.GetByteCount(requestId) > 512)
        {
            throw new ArgumentException("Use at most 512 UTF-8 bytes without NUL.", nameof(requestId));
        }

#if !BIFROST_ANALYZER
        ReadOnlySpan<byte> prefix = "bifrost-manual-schedule-v2\0"u8;
        int maxBytes = prefix.Length
            + Encoding.UTF8.GetMaxByteCount(scope.Service.Length)
            + Encoding.UTF8.GetMaxByteCount(scope.Tenant.Length)
            + Encoding.UTF8.GetMaxByteCount(scope.Key.Length)
            + 520;

        if (maxBytes <= 1024)
        {
            Span<byte> utf8 = stackalloc byte[1024];
            prefix.CopyTo(utf8);
            int pos = prefix.Length;
            pos += ManualRequestEncoding.GetBytes(scope.Service.AsSpan(), utf8.Slice(pos));
            utf8[pos++] = 0;
            pos += ManualRequestEncoding.GetBytes(scope.Tenant.AsSpan(), utf8.Slice(pos));
            utf8[pos++] = 0;
            pos += ManualRequestEncoding.GetBytes(scope.Key.AsSpan(), utf8.Slice(pos));
            utf8[pos++] = 0;
            pos += ManualRequestEncoding.GetBytes(requestId.AsSpan(), utf8.Slice(pos));

            Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
            SHA256.HashData(utf8.Slice(0, pos), hash);
            return Convert.ToHexStringLower(hash);
        }
#endif

        return PortablePlatform.Sha256Hex(ManualRequestEncoding.GetBytes(
            $"bifrost-manual-schedule-v2\0{scope.Service}\0{scope.Tenant}\0{scope.Key}\0{requestId}"));
    }

    /// <summary>Builds a manual occurrence from the installed deployment settings.</summary>
    public static WorkflowOccurrence ManualOccurrence(WorkflowScheduleState state, string requestId, DateTimeOffset now)
    {
        if (state is null)
        {
            throw new ArgumentNullException(nameof(state));
        }

        now = CanonicalUtc(now);
        return Occurrence(state.Schedule, now, now, ManualOccurrenceId(state.Schedule.Scope, requestId)) with
        {
            ScheduleRevision = state.Revision,
        };
    }

    /// <summary>Evaluates one lifecycle request under the journal's existing mutation boundary.</summary>
    public static ScheduleControlResult ChangeLifecycle(WorkflowScheduleState? current, ScheduleVersion expected, ScheduleControl control)
    {
        ValidateVersion(expected);
        var next = control switch
        {
            ScheduleControl.Pause => ScheduleLifecycle.Paused,
            ScheduleControl.Resume => ScheduleLifecycle.Active,
            ScheduleControl.Remove => ScheduleLifecycle.Removed,
            _ => throw new ArgumentOutOfRangeException(nameof(control)),
        };
        if (current is null || current.Lifecycle == ScheduleLifecycle.Removed)
        {
            return new(ScheduleControlOutcome.Missing);
        }

        if (current.Schedule.Definition.Generation != expected.Generation || current.Revision != expected.Revision)
        {
            return new(ScheduleControlOutcome.Conflict, current);
        }

        if (current.Lifecycle == next || (control == ScheduleControl.Pause && current.NextAt is null))
        {
            return new(ScheduleControlOutcome.Unchanged, current);
        }

        return new(ScheduleControlOutcome.Updated, current with { Lifecycle = next, Revision = checked(current.Revision + 1) });
    }

    /// <summary>Checks the expected version before replacing an installed calendar.</summary>
    public static ScheduleRegistrationOutcome? CheckReplacement(WorkflowScheduleState? current, ScheduleVersion expected)
    {
        if (current is null || current.Lifecycle == ScheduleLifecycle.Removed)
        {
            return ScheduleRegistrationOutcome.Missing;
        }

        return current.Schedule.Definition.Generation != expected.Generation || current.Revision != expected.Revision
            ? ScheduleRegistrationOutcome.Conflict : null;
    }

    /// <summary>Requires a valid installed generation and control revision.</summary>
    public static void ValidateVersion(ScheduleVersion version)
    {
        PortablePlatform.ThrowIfLessThan(version.Generation, 1, nameof(version));
        PortablePlatform.ThrowIfGreaterThan(version.Generation, MaxGeneration, nameof(version));
        PortablePlatform.ThrowIfLessThan(version.Revision, 0, nameof(version));
    }

    /// <summary>Validates the expected version and the new generation before updating a calendar.</summary>
    public static void ValidateReplacement(WorkflowSchedule replacement, ScheduleVersion expected)
    {
        PortablePlatform.ThrowIfNull(replacement, nameof(replacement));
        PortablePlatform.ThrowIfNull(replacement.Definition, nameof(replacement));
        ValidateVersion(expected);
        if (replacement.Definition.Generation <= expected.Generation)
        {
            throw new ArgumentException("An updated schedule needs a newer compiled generation.", nameof(replacement));
        }
    }

    /// <summary>Encodes the exact installed generation settings for same-generation conflict detection.</summary>
    public static string RegistrationFingerprint(WorkflowSchedule schedule)
    {
#if !BIFROST_ANALYZER
        using var json = Bifrost.Buffers.PooledJsonWriterScope.Rent();
        JsonSerializer.Serialize(json.Writer, schedule, ScheduleJsonContext.Default.WorkflowSchedule);
        json.Writer.Flush();
        return Bifrost.Buffers.Utf8Sha256.HexLower(json.WrittenSpan);
#else
        return PortablePlatform.Sha256Hex(JsonSerializer.SerializeToUtf8Bytes(schedule, ScheduleJsonContext.Default.WorkflowSchedule));
#endif
    }

    /// <summary>Whether a registration differs from a stored fingerprint only in the graph digest it binds.</summary>
    /// <param name="stored">The stored registration fingerprint.</param>
    /// <param name="storedDigest">The graph digest the stored schedule binds.</param>
    /// <param name="proposed">The initialized proposed schedule.</param>
    /// <returns>True when only the digest differs, so the schedule can be rebound in place.</returns>
    internal static bool DiffersOnlyInGraphDigest(string stored, string storedDigest, WorkflowSchedule proposed)
    {
        PortablePlatform.ThrowIfNull(proposed, nameof(proposed));
        return !string.Equals(storedDigest, proposed.GraphDigest, StringComparison.Ordinal)
            && string.Equals(stored, RegistrationFingerprint(proposed with { GraphDigest = storedDigest }), StringComparison.Ordinal);
    }

    private static bool HasValidMetadata(ScheduleDefinition definition) =>
        definition.Generation is >= 1 and <= MaxGeneration
        && PortablePlatform.IsDefined(definition.Missed)
        && (definition.Missed == MissedOccurrencePolicy.Replay
            ? definition.ReplayLimit is > 0
            : definition.ReplayLimit is null);

    private static PreparedCadence Prepare(ScheduleDefinition definition)
    {
        PortablePlatform.ThrowIfNull(definition, nameof(definition));
        PortablePlatform.ThrowIfNullOrWhiteSpace(definition.TimeZone, nameof(definition.TimeZone));
        var zone = ResolveTimeZone(definition);

        return definition.Cadence switch
        {
            { Kind: CadenceKind.Cron, Cron: { } expression, Interval: null, At: null, Jitter: null, Registration: null }
                when expression.Length <= 256 => PrepareCron(expression, zone, definition),
            { Kind: CadenceKind.Interval, Cron: null, Interval: { } interval, At: null, Registration: null } candidate
                when interval.Ticks >= PortablePlatform.TicksPerMicrosecond && interval.Ticks % PortablePlatform.TicksPerMicrosecond == 0 &&
                    IntervalScheduleJitter.IsValid(candidate.Jitter, interval)
                    => new PreparedCadence(null, zone, null),
            { Kind: CadenceKind.OneShot, Cron: null, Interval: null, At: { } at, Jitter: null, Registration: null }
                when at.Offset == TimeSpan.Zero => new PreparedCadence(null, zone, null),
            { Kind: CadenceKind.Custom, Cron: null, Interval: null, At: null, Jitter: null, Registration: { } registration }
                when definition.TimeZone == "UTC" && IsValidRegistration(registration) => new PreparedCadence(null, zone, null),
            _ => throw new ArgumentException("The schedule has an invalid portable cadence.", nameof(definition)),
        };
    }

    private static TimeZoneInfo ResolveTimeZone(ScheduleDefinition definition)
    {
        if (string.Equals(definition.TimeZone, "UTC", StringComparison.Ordinal))
        {
            return TimeZoneInfo.Utc;
        }

#if !BIFROST_ANALYZER
        if (TimeZoneCache.TryGet(definition.TimeZone, out var cachedZone))
        {
            return cachedZone;
        }
#endif

        if (!PortablePlatform.IsIanaTimeZone(definition.TimeZone))
        {
            throw new ArgumentException("Use an IANA timezone identifier.", nameof(definition));
        }

        var resolved = TimeZoneInfo.FindSystemTimeZoneById(definition.TimeZone);
#if !BIFROST_ANALYZER
        TimeZoneCache.AddOrUpdate(definition.TimeZone, resolved);
#endif
        return resolved;
    }

    private static PreparedCadence PrepareCron(string expression, TimeZoneInfo zone, ScheduleDefinition definition)
    {
#if !BIFROST_ANALYZER
        if (CronCache.TryGet(expression, out var cached))
        {
            return new PreparedCadence(cached.Expression, zone, cached.UtcExactPeriod);
        }
#endif

        if (!TryAnalyzeFiveCronFields(expression, out var utcPeriod))
        {
            throw new ArgumentException("The schedule has an invalid portable cadence.", nameof(definition));
        }

        var parsed = CronExpression.Parse(expression, CronFormat.Standard);
#if !BIFROST_ANALYZER
        CronCache.AddOrUpdate(expression, new CachedCron(parsed, utcPeriod));
#endif
        return new PreparedCadence(parsed, zone, utcPeriod);
    }

    private static bool TryAnalyzeFiveCronFields(string expression, out TimeSpan? utcPeriod)
    {
        utcPeriod = null;
        int f0Start = -1;
        int f0Len = 0;
        int f1Start = -1;
        int f1Len = 0;
        int f2Start = -1;
        int f2Len = 0;
        int f3Start = -1;
        int f3Len = 0;
        int f4Start = -1;
        int f4Len = 0;

        int fieldCount = 0;
        int index = 0;
        int length = expression.Length;

        while (index < length)
        {
            while (index < length && char.IsWhiteSpace(expression[index]))
            {
                index++;
            }

            if (index >= length)
            {
                break;
            }

            int start = index;
            while (index < length && !char.IsWhiteSpace(expression[index]))
            {
                index++;
            }

            int tokenLen = index - start;
            switch (fieldCount)
            {
                case 0:
                    f0Start = start;
                    f0Len = tokenLen;
                    break;
                case 1:
                    f1Start = start;
                    f1Len = tokenLen;
                    break;
                case 2:
                    f2Start = start;
                    f2Len = tokenLen;
                    break;
                case 3:
                    f3Start = start;
                    f3Len = tokenLen;
                    break;
                case 4:
                    f4Start = start;
                    f4Len = tokenLen;
                    break;
                default:
                    return false;
            }

            fieldCount++;
        }

        if (fieldCount != 5)
        {
            return false;
        }

        bool domStar = f2Len == 1 && expression[f2Start] == '*';
        bool monthStar = f3Len == 1 && expression[f3Start] == '*';
        if (!domStar || !monthStar)
        {
            return true;
        }

        bool dowStar = f4Len == 1 && expression[f4Start] == '*';
        if (dowStar)
        {
            bool hourStar = f1Len == 1 && expression[f1Start] == '*';
            bool minStar = f0Len == 1 && expression[f0Start] == '*';
            utcPeriod = ResolveDailyOrSubDailyPeriod(hourStar, minStar);
        }
        else if (!HasMonthRelativeDowModifier(expression, f4Start, f4Len))
        {
            utcPeriod = TimeSpan.FromDays(7);
        }

        return true;
    }

    private static TimeSpan ResolveDailyOrSubDailyPeriod(bool hourStar, bool minStar)
    {
        if (!hourStar)
        {
            return TimeSpan.FromDays(1);
        }

        return minStar ? TimeSpan.FromMinutes(1) : TimeSpan.FromHours(1);
    }

    private static bool HasMonthRelativeDowModifier(string expression, int start, int length)
    {
        int end = start + length;
        for (int i = start; i < end; i++)
        {
            char c = expression[i];
            if (c is '#' or 'L' or 'l')
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsValidRegistration(RegisteredCadence registration)
    {
        if (registration.Key is null || string.IsNullOrWhiteSpace(registration.PayloadJson) ||
            registration.MinimumSpacing.Ticks < PortablePlatform.TicksPerMicrosecond ||
            registration.MinimumSpacing.Ticks % PortablePlatform.TicksPerMicrosecond != 0)
        {
            return false;
        }

        using var payload = JsonDocument.Parse(registration.PayloadJson);
        return payload.RootElement.ValueKind != JsonValueKind.Null;
    }

    private static DateTimeOffset? Next(
        WorkflowSchedule schedule, PreparedCadence cadence, DateTimeOffset after,
        Func<DateTimeOffset, DateTimeOffset?>? registered, bool checkSpacing = true) =>
        schedule.Definition.Cadence.Kind switch
        {
            CadenceKind.OneShot => null,
            CadenceKind.Interval => IntervalScheduleJitter.Next(schedule, after),
            CadenceKind.Cron => NextIncludedCron(schedule, cadence, after),
            CadenceKind.Custom => NextRegistered(registered ?? throw new InvalidOperationException(
                "A custom cadence needs its exact host registration."), after, schedule.Definition.Cadence.Registration!, checkSpacing),
            _ => throw new InvalidOperationException("The installed calendar has an invalid cadence."),
        };

    private static DateTimeOffset? NextIncludedCron(WorkflowSchedule schedule, PreparedCadence cadence, DateTimeOffset after)
    {
        while (CalendarMath.NextCron(cadence.Cron!, cadence.Zone, after, schedule.PortableCronTransitions) is { } next)
        {
            if (schedule.Runtime is not { } input || !Excluded(input, cadence.Zone, next))
            {
                return next;
            }

            after = next;
        }

        return null;
    }

    private static bool Excluded(CalendarInputs settings, TimeZoneInfo zone, DateTimeOffset instant) =>
        !settings.ExcludedDates.IsDefaultOrEmpty &&
        settings.ExcludedDates.Contains(TimeZoneInfo.ConvertTime(instant, zone).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));

    private static DateTimeOffset? NextRegistered(Func<DateTimeOffset, DateTimeOffset?> next, DateTimeOffset after,
        RegisteredCadence registration, bool checkSpacing)
    {
        if (next(after) is not { } proposed)
        {
            return null;
        }

        var instant = CanonicalUtc(proposed);
        if (instant <= after || (checkSpacing && instant - after < registration.MinimumSpacing))
        {
            throw new ArgumentException("The custom cadence must advance with its compiled minimum spacing.");
        }

        return instant;
    }

    // An adopted calendar persisted by a previous release can have a zoned cursor.
    private static WorkflowOccurrence Occurrence(WorkflowSchedule schedule, DateTimeOffset due, DateTimeOffset now,
        string? id = null)
    {
        var definition = schedule.Definition;
        due = CanonicalUtc(due);
        var nominal = id is null ? IntervalScheduleJitter.NominalAt(schedule, due) : due;
        return new WorkflowOccurrence(
            id ?? OccurrenceId(schedule.Scope, definition.Generation, nominal), schedule.Scope, definition.Generation,
            definition.Job, definition.Input!, schedule.GraphDigest, nominal,
            CalendarMath.Add(now, schedule.AdmissionWindow) ?? CanonicalUtc(DateTimeOffset.MaxValue))
        {
            RuntimeTemplate = schedule.Runtime?.Template,
            RuntimeInput = schedule.Runtime?.Select(TimeZoneInfo.ConvertTime(nominal, ResolveTimeZone(definition)).DayOfWeek),
            RejectOnFull = schedule.RejectOnFull,
            ExecutionTimeout = schedule.ExecutionTimeout,
            AttemptRetry = schedule.AttemptRetry,
            JitteredDueAt = due == nominal ? null : due,
        };
    }

    private static void CheckScope(ScheduleScope scope)
    {
        PortablePlatform.ThrowIfNull(scope, nameof(scope));
        _ = new OperationKey(scope.Service);
        _ = new OperationKey(scope.Tenant);
        _ = new OperationKey(scope.Key);
    }

    private readonly struct PreparedCadence(CronExpression? cron, TimeZoneInfo zone, TimeSpan? utcExactPeriod)
    {
        public CronExpression? Cron => cron;

        public TimeZoneInfo Zone => zone;

        public TimeSpan? UtcExactPeriod => utcExactPeriod;
    }

#if !BIFROST_ANALYZER
    private readonly record struct CachedCron(CronExpression Expression, TimeSpan? UtcExactPeriod);
#endif
}

/// <summary>JSON metadata for schedules stored by an external journal.</summary>
[JsonSerializable(typeof(WorkflowSchedule))]
[JsonSerializable(typeof(WorkflowScheduleState))]
[JsonSerializable(typeof(WorkflowOccurrence))]
internal sealed partial class ScheduleJsonContext : JsonSerializerContext;
