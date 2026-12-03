// =============================================================================
// <copyright file="ScheduleOccurrenceCalculator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

using Strategos.Services;

using Cronos;

namespace Strategos.Services.Scheduling;

/// <summary>Evaluates portable calendars and missed occurrences independently of the wake provider.</summary>
public static class ScheduleOccurrenceCalculator
{
    private const int ScanLimit = 512;
    private const int BatchLimit = 100;
    private const long MaxGeneration = 9_007_199_254_740_991;

    /// <summary>Checks the compiled cadence, timezone, generation and missed-occurrence policy.</summary>
    public static bool IsValid(ScheduleDefinition definition)
    {
        try
        {
            _ = Prepare(definition);
            return definition.Generation is >= 1 and <= MaxGeneration && Enum.IsDefined(definition.Missed)
                && (definition.Missed == MissedOccurrencePolicy.Replay
                    ? definition.ReplayLimit is > 0 : definition.ReplayLimit is null);
        }
        catch (Exception e) when (e is ArgumentException or FormatException or TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            return false;
        }
    }

    /// <summary>Validates an installation and calculates its first due instant.</summary>
    public static WorkflowScheduleState Initialize(WorkflowSchedule schedule)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        ArgumentNullException.ThrowIfNull(schedule.Scope);
        ArgumentNullException.ThrowIfNull(schedule.Definition);
        CheckScope(schedule.Scope);
        if (!IsValid(schedule.Definition) || schedule.Definition.Job is null || schedule.Definition.Input is null ||
            schedule.Scope.Key != schedule.Definition.Key || string.IsNullOrWhiteSpace(schedule.GraphDigest) ||
            schedule.MissedAfter < TimeSpan.Zero || schedule.AdmissionWindow.Ticks < TimeSpan.TicksPerMicrosecond)
        {
            throw new ArgumentException("The schedule, scope and original deployment settings must form a valid compiled generation.", nameof(schedule));
        }

        var normalized = schedule with { Anchor = CanonicalUtc(schedule.Anchor) };
        var first = normalized.Definition.Cadence.Kind == CadenceKind.OneShot
            ? CanonicalUtc(normalized.Definition.Cadence.At!.Value)
            : Next(normalized.Definition.Cadence, Prepare(normalized.Definition), normalized.Anchor);
        return new WorkflowScheduleState(normalized, first >= normalized.Anchor ? first : null);
    }

    /// <summary>Calculates a bounded batch from the persisted cursor and an explicit clock.</summary>
    public static WorkflowSchedulePlan Reconcile(WorkflowScheduleState state, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(state);
        now = CanonicalUtc(now);
        if (state.NextAt is not { } cursor || cursor > now)
        {
            return new WorkflowSchedulePlan(state, []);
        }

        var definition = state.Schedule.Definition;
        var cadence = Prepare(definition);
        var window = state.Window ?? new ScheduleSweepWindow(now, CalendarMath.Add(now, -state.Schedule.MissedAfter) ?? DateTimeOffset.MinValue);
        var occurrences = ImmutableArray.CreateBuilder<WorkflowOccurrence>();
        var (next, scanned) = CalendarMath.Scan((DateTimeOffset?)cursor, ScanLimit,
            candidate => candidate is { } instant && instant < window.LateBefore && occurrences.Count < BatchLimit &&
                !CanSkipIntervals(),
            candidate =>
            {
                var instant = candidate!.Value;
                window = window with { LatestLate = instant, LateCount = window.LateCount + 1 };
                if (definition.Missed == MissedOccurrencePolicy.Replay && window.LateCount <= definition.ReplayLimit)
                {
                    occurrences.Add(Occurrence(state.Schedule, instant, now));
                }

                return Next(definition.Cadence, cadence, instant);
            });

        if (next is { } late && late < window.LateBefore && scanned < ScanLimit && occurrences.Count < BatchLimit &&
            CanSkipIntervals())
        {
            // No remaining missed intervals qualify for replay. Advance without scanning them individually.
            var period = definition.Cadence.Interval!.Value;
            var count = ((window.LateBefore - late).Ticks - 1) / period.Ticks + 1;
            var last = late + TimeSpan.FromTicks((count - 1) * period.Ticks);
            window = window with { LatestLate = last, LateCount = window.LateCount + count };
            next = CalendarMath.Add(last, period);
        }

        if (next is { } stillLate && stillLate < window.LateBefore || occurrences.Count == BatchLimit)
        {
            return new WorkflowSchedulePlan(state with { NextAt = next, Window = next.HasValue ? window : null }, occurrences.ToImmutable());
        }

        if (!window.LateSettled && definition.Missed == MissedOccurrencePolicy.Coalesce && window.LatestLate is { } latest)
        {
            occurrences.Add(Occurrence(state.Schedule, latest, now));
        }

        window = window with { LateSettled = true };
        (next, _) = CalendarMath.Scan(next, ScanLimit - scanned,
            candidate => candidate is { } due && due <= window.Through && occurrences.Count < BatchLimit,
            candidate =>
            {
                var due = candidate!.Value;
                occurrences.Add(Occurrence(state.Schedule, due, now));
                return Next(definition.Cadence, cadence, due);
            });

        var pending = next is { } remaining && remaining <= window.Through ? window : null;
        return new WorkflowSchedulePlan(state with { NextAt = next, Window = pending }, occurrences.ToImmutable());

        bool CanSkipIntervals() => definition.Cadence.Kind == CadenceKind.Interval &&
            (definition.Missed != MissedOccurrencePolicy.Replay || window.LateCount >= definition.ReplayLimit);
    }

    /// <summary>Returns the canonical UTC microsecond used by all provider identities.</summary>
    public static DateTimeOffset CanonicalUtc(DateTimeOffset instant) =>
        CalendarMath.CanonicalUtc(instant);

    /// <summary>Hashes the service, tenant, schedule, generation and nominal UTC instant.</summary>
    public static string OccurrenceId(ScheduleScope scope, long generation, DateTimeOffset nominal)
    {
        CheckScope(scope);
        ArgumentOutOfRangeException.ThrowIfLessThan(generation, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(generation, MaxGeneration);
        var input = FormattableString.Invariant(
            $"bifrost-schedule-v2\0{scope.Service}\0{scope.Tenant}\0{scope.Key}\0{generation}\0{CanonicalUtc(nominal).UtcTicks}");
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));
    }

    /// <summary>Encodes the exact installed generation settings for same-generation conflict detection.</summary>
    public static string RegistrationFingerprint(WorkflowSchedule schedule) =>
        Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(schedule, ScheduleJsonContext.Default.WorkflowSchedule)));

    private static (CronExpression? Cron, TimeZoneInfo Zone) Prepare(ScheduleDefinition definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentException.ThrowIfNullOrWhiteSpace(definition.TimeZone);
        var zone = definition.TimeZone == "UTC"
            ? TimeZoneInfo.Utc
            : TimeZoneInfo.TryConvertIanaIdToWindowsId(definition.TimeZone, out _)
                ? TimeZoneInfo.FindSystemTimeZoneById(definition.TimeZone)
                : throw new ArgumentException("Use an IANA timezone identifier.", nameof(definition));
        return definition.Cadence switch
        {
            { Kind: CadenceKind.Cron, Cron: { } expression, Interval: null, At: null }
                when expression.Length <= 256 && expression.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Length == 5
                    => (CronExpression.Parse(expression, CronFormat.Standard), zone),
            { Kind: CadenceKind.Interval, Cron: null, Interval: { } interval, At: null }
                when interval.Ticks >= TimeSpan.TicksPerMicrosecond && interval.Ticks % TimeSpan.TicksPerMicrosecond == 0
                    => (null, zone),
            { Kind: CadenceKind.OneShot, Cron: null, Interval: null, At: { } at } when at.Offset == TimeSpan.Zero => (null, zone),
            _ => throw new ArgumentException("Use five-field cron, a positive microsecond interval or an absolute UTC one-shot.", nameof(definition)),
        };
    }

    private static DateTimeOffset? Next(
        CadenceDefinition definition, (CronExpression? Cron, TimeZoneInfo Zone) cadence, DateTimeOffset after) =>
        definition.Kind switch
        {
            CadenceKind.OneShot => null,
            CadenceKind.Interval => CalendarMath.Add(after, definition.Interval!.Value),
            CadenceKind.Cron => CalendarMath.NextCron(cadence.Cron!, cadence.Zone, after, preserveCronosTransitions: false),
            _ => throw new InvalidOperationException("The installed calendar has an invalid cadence."),
        };

    private static WorkflowOccurrence Occurrence(WorkflowSchedule schedule, DateTimeOffset nominal, DateTimeOffset now)
    {
        var definition = schedule.Definition;
        return new WorkflowOccurrence(
            OccurrenceId(schedule.Scope, definition.Generation, nominal), schedule.Scope, definition.Generation,
            definition.Job, definition.Input!, schedule.GraphDigest, nominal,
            CalendarMath.Add(now, schedule.AdmissionWindow) ?? CanonicalUtc(DateTimeOffset.MaxValue));
    }

    private static void CheckScope(ScheduleScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        _ = new OperationKey(scope.Service);
        _ = new OperationKey(scope.Tenant);
        _ = new OperationKey(scope.Key);
    }
}

/// <summary>JSON metadata for schedules stored by an external journal.</summary>
[JsonSerializable(typeof(WorkflowSchedule))]
[JsonSerializable(typeof(WorkflowScheduleState))]
[JsonSerializable(typeof(WorkflowOccurrence))]
public sealed partial class ScheduleJsonContext : JsonSerializerContext;
