// =============================================================================
// <copyright file="ScheduleOccurrenceCalculator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif

using Cronos;

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Scheduling;
#else
namespace Strategos.Services.Scheduling;
#endif

/// <summary>Evaluates portable calendars and missed occurrences independently of the wake provider.</summary>
public static class ScheduleOccurrenceCalculator
{
    private const int ScanLimit = 512;
    private const int BatchLimit = 100;
    private const long MaxGeneration = 9_007_199_254_740_991;
    private static readonly Encoding ManualRequestEncoding = new UTF8Encoding(false, true);

    /// <summary>Checks the compiled cadence, timezone, generation and missed-occurrence policy.</summary>
    public static bool IsValid(ScheduleDefinition definition)
    {
        try
        {
            _ = Prepare(definition);
            return definition.Generation is >= 1 and <= MaxGeneration && PortablePlatform.IsDefined(definition.Missed)
                && (definition.Missed == MissedOccurrencePolicy.Replay
                    ? definition.ReplayLimit is > 0 : definition.ReplayLimit is null);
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
        if (!IsValid(schedule.Definition) || schedule.Definition.Job is null || schedule.Definition.Input is null ||
            (schedule.PortableIntervalSeed is { } seed && (seed == Guid.Empty || schedule.Definition.Cadence.Kind != CadenceKind.Interval)) ||
            (schedule.PortableCronTransitions && schedule.Definition.Cadence.Kind != CadenceKind.Cron) ||
            schedule.Scope.Key != schedule.Definition.Key || string.IsNullOrWhiteSpace(schedule.GraphDigest) ||
            schedule.MissedAfter < TimeSpan.Zero || schedule.AdmissionWindow.Ticks < PortablePlatform.TicksPerMicrosecond)
        {
            throw new ArgumentException("The schedule, scope and original deployment settings must form a valid compiled generation.", nameof(schedule));
        }

        var normalized = schedule with { Anchor = CanonicalUtc(schedule.Anchor) };
        var first = normalized.Definition.Cadence.Kind == CadenceKind.OneShot
            ? CanonicalUtc(normalized.Definition.Cadence.At!.Value)
            : Next(normalized, Prepare(normalized.Definition), normalized.Anchor, registered, checkSpacing: false);
        return new WorkflowScheduleState(normalized, first >= normalized.Anchor ? first : null);
    }

    /// <summary>Calculates a bounded batch from the persisted cursor and an explicit clock.</summary>
    public static WorkflowSchedulePlan Reconcile(WorkflowScheduleState state, DateTimeOffset now) => Reconcile(state, now, null);

    // No remaining missed intervals qualify for replay. Advance without scanning them individually.
    internal static WorkflowSchedulePlan Reconcile(WorkflowScheduleState state, DateTimeOffset now,
        Func<DateTimeOffset, DateTimeOffset?>? registered)
    {
        PortablePlatform.ThrowIfNull(state, nameof(state));
        now = CanonicalUtc(now);
        if (state.Wake is not { DueAt: var cursor } || cursor > now)
        {
            return new WorkflowSchedulePlan(state, []);
        }

        var definition = state.Schedule.Definition;
        var cadence = Prepare(definition);
        var window = state.Window ?? new ScheduleSweepWindow(now, CalendarMath.Add(now, -state.Schedule.MissedAfter) ?? DateTimeOffset.MinValue);
        var initialLate = window.LateCount;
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

                return Next(state.Schedule, cadence, instant, registered);
            });

        if (next is { } late && late < window.LateBefore && scanned < ScanLimit && occurrences.Count < BatchLimit &&
            CanSkipIntervals())
        {
            var (last, count) = IntervalScheduleJitter.LastBefore(state.Schedule, late, window.LateBefore);
            window = window with { LatestLate = last, LateCount = window.LateCount + count };
            next = Next(state.Schedule, cadence, last, registered);
        }

        if (next is { } stillLate && stillLate < window.LateBefore || occurrences.Count == BatchLimit)
        {
            return new WorkflowSchedulePlan(state with { NextAt = next, Window = next.HasValue ? window : null }, occurrences.ToImmutable())
            { NewlyMissed = window.LateCount - initialLate };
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
                return Next(state.Schedule, cadence, due, registered);
            });

        var pending = next is { } remaining && remaining <= window.Through ? window : null;
        return new WorkflowSchedulePlan(state with { NextAt = next, Window = pending }, occurrences.ToImmutable())
        { NewlyMissed = window.LateCount - initialLate };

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
        PortablePlatform.ThrowIfLessThan(generation, 1, nameof(generation));
        PortablePlatform.ThrowIfGreaterThan(generation, MaxGeneration, nameof(generation));
        var input = FormattableString.Invariant(
            $"bifrost-schedule-v2\0{scope.Service}\0{scope.Tenant}\0{scope.Key}\0{generation}\0{CanonicalUtc(nominal).UtcTicks}");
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

        return PortablePlatform.Sha256Hex(ManualRequestEncoding.GetBytes(
            $"bifrost-manual-schedule-v2\0{scope.Service}\0{scope.Tenant}\0{scope.Key}\0{requestId}"));
    }

    /// <summary>Builds a manual occurrence from the installed deployment settings.</summary>
    public static WorkflowOccurrence ManualOccurrence(WorkflowScheduleState state, string requestId, DateTimeOffset now)
    {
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
    public static string RegistrationFingerprint(WorkflowSchedule schedule) =>
        PortablePlatform.Sha256Hex(JsonSerializer.SerializeToUtf8Bytes(schedule, ScheduleJsonContext.Default.WorkflowSchedule));

    private static (CronExpression? Cron, TimeZoneInfo Zone) Prepare(ScheduleDefinition definition)
    {
        PortablePlatform.ThrowIfNull(definition, nameof(definition));
        PortablePlatform.ThrowIfNullOrWhiteSpace(definition.TimeZone, nameof(definition.TimeZone));
        var zone = definition.TimeZone == "UTC"
            ? TimeZoneInfo.Utc
            : PortablePlatform.IsIanaTimeZone(definition.TimeZone)
                ? TimeZoneInfo.FindSystemTimeZoneById(definition.TimeZone)
                : throw new ArgumentException("Use an IANA timezone identifier.", nameof(definition));
        return definition.Cadence switch
        {
            { Kind: CadenceKind.Cron, Cron: { } expression, Interval: null, At: null, Jitter: null, Registration: null }
                when expression.Length <= 256 && expression.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Length == 5
                    => (CronExpression.Parse(expression, CronFormat.Standard), zone),
            { Kind: CadenceKind.Interval, Cron: null, Interval: { } interval, At: null, Registration: null } candidate
                when interval.Ticks >= PortablePlatform.TicksPerMicrosecond && interval.Ticks % PortablePlatform.TicksPerMicrosecond == 0 &&
                    IntervalScheduleJitter.IsValid(candidate.Jitter, interval)
                    => (null, zone),
            { Kind: CadenceKind.OneShot, Cron: null, Interval: null, At: { } at, Jitter: null, Registration: null }
                when at.Offset == TimeSpan.Zero => (null, zone),
            { Kind: CadenceKind.Custom, Cron: null, Interval: null, At: null, Jitter: null, Registration: { } registration }
                when definition.TimeZone == "UTC" && IsValidRegistration(registration) => (null, zone),
            _ => throw new ArgumentException("The schedule has an invalid portable cadence.", nameof(definition)),
        };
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
        WorkflowSchedule schedule, (CronExpression? Cron, TimeZoneInfo Zone) cadence, DateTimeOffset after,
        Func<DateTimeOffset, DateTimeOffset?>? registered, bool checkSpacing = true) =>
        schedule.Definition.Cadence.Kind switch
        {
            CadenceKind.OneShot => null,
            CadenceKind.Interval => IntervalScheduleJitter.Next(schedule, after),
            CadenceKind.Cron => CalendarMath.NextCron(cadence.Cron!, cadence.Zone, after, preserveCronosTransitions: schedule.PortableCronTransitions),
            CadenceKind.Custom => NextRegistered(registered ?? throw new InvalidOperationException(
                "A custom cadence needs its exact host registration."), after, schedule.Definition.Cadence.Registration!, checkSpacing),
            _ => throw new InvalidOperationException("The installed calendar has an invalid cadence."),
        };

    private static DateTimeOffset? NextRegistered(Func<DateTimeOffset, DateTimeOffset?> next, DateTimeOffset after,
        RegisteredCadence registration, bool checkSpacing)
    {
        if (next(after) is not { } proposed)
        {
            return null;
        }

        var instant = CanonicalUtc(proposed);
        if (instant <= after || checkSpacing && instant - after < registration.MinimumSpacing)
        {
            throw new ArgumentException("The custom cadence must advance with its compiled minimum spacing.");
        }

        return instant;
    }

    private static WorkflowOccurrence Occurrence(WorkflowSchedule schedule, DateTimeOffset due, DateTimeOffset now,
        string? id = null)
    {
        var definition = schedule.Definition;
        // An adopted calendar persisted by a previous release can have a zoned cursor.
        due = CanonicalUtc(due);
        var nominal = id is null ? IntervalScheduleJitter.NominalAt(schedule, due) : due;
        return new WorkflowOccurrence(
            id ?? OccurrenceId(schedule.Scope, definition.Generation, nominal), schedule.Scope, definition.Generation,
            definition.Job, definition.Input!, schedule.GraphDigest, nominal,
            CalendarMath.Add(now, schedule.AdmissionWindow) ?? CanonicalUtc(DateTimeOffset.MaxValue))
        {
            RejectOnFull = schedule.RejectOnFull,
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
}

/// <summary>JSON metadata for schedules stored by an external journal.</summary>
[JsonSerializable(typeof(WorkflowSchedule))]
[JsonSerializable(typeof(WorkflowScheduleState))]
[JsonSerializable(typeof(WorkflowOccurrence))]
public sealed partial class ScheduleJsonContext : JsonSerializerContext;
