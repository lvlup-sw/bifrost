using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;

using Cronos;

using Npgsql;

using Strategos.Services;
using Strategos.Services.Scheduling;

namespace Strategos.Quartz;

/// <summary>Checks one portable Bifrost PostgreSQL schedule against a target compiled schedule using read-only source access.</summary>
/// <remarks>The trusted caller supplies the authorized source scope, its effective clock settings and the exact compiled target.
/// A matching clock grants no publisher authority and leaves delivery and receipt reconciliation to the source owner.</remarks>
public sealed class PortableScheduleHandoverReader(NpgsqlDataSource source)
{
    private const int MaxDefinitionBytes = 1_048_576;
    private const int SourceReplayLimit = 100;
    private const int SourceLateScanLimit = 512;
    private const int MaxCronOrdinalCheck = 4_096;
    private readonly NpgsqlDataSource source = source ?? throw new ArgumentNullException(nameof(source));

    /// <summary>Observes the original persisted schedule and checks it entirely in memory against the supplied target.</summary>
    public Task<PortableScheduleHandoverCheck> CheckAsync(PortableScheduleSource identity, PortableScheduleSourceSettings settings,
        WorkflowSchedule target, CancellationToken cancellationToken = default) =>
        this.CheckAsync(identity, settings, target, null, cancellationToken);

    internal async Task<PortableScheduleHandoverCheck> CheckAsync(PortableScheduleSource identity, PortableScheduleSourceSettings settings,
        WorkflowSchedule target, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        PortableScheduleSourceIdentity.Validate(identity);
        ArgumentNullException.ThrowIfNull(settings);
        foreach (var value in new[] { settings.MinimumCadence, settings.LateThreshold, settings.DefaultAdmissionWindow })
        {
            if (value < TimeSpan.FromMicroseconds(1) || !WholeMicroseconds(value))
            {
                throw new ArgumentException("Supply the original positive scheduler settings in whole microseconds.", nameof(settings));
            }
        }

        ArgumentNullException.ThrowIfNull(target);
        var result = new PortableScheduleHandoverCheck(identity, settings, target, null,
            PortableScheduleCompatibility.Unresolved, "A unique observation of the authorized portable runtime and exact schedule revision was unavailable.");
        PortableScheduleObservation? observation;
        try
        {
            observation = await this.ObserveAsync(identity, transaction, cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException e) when (e.SqlState is PostgresErrorCodes.InvalidSchemaName or PostgresErrorCodes.UndefinedTable
            or PostgresErrorCodes.UndefinedColumn)
        {
            return result;
        }
        catch (JsonException)
        {
            return result with { Reason = "The persisted portable schedule metadata could not be read." };
        }

        if (observation is null)
        {
            return result;
        }

        result = result with { Source = observation };
        if (observation.Lifecycle is PortableScheduleLifecycle.Finished or PortableScheduleLifecycle.Removed)
        {
            return observation.Cursor is null && observation.LateRange is null
                ? result with { Compatibility = PortableScheduleCompatibility.NoSourceWake, Reason = "The source retains no current wake." }
                : result with { Reason = "The terminal source has inconsistent clock metadata." };
        }

        if (observation.Lifecycle is not (PortableScheduleLifecycle.Active or PortableScheduleLifecycle.Paused) ||
            observation.Cursor is not { Ordinal: > 0 } cursor || observation.JitterSeed == Guid.Empty ||
            observation.WakeRevision == Guid.Empty || !Canonical(observation.Anchor) ||
            !Canonical(cursor.NominalAt) || !Canonical(cursor.DueAt) || cursor.NominalAt <= observation.Anchor || cursor.DueAt <= observation.Anchor)
        {
            return result with { Reason = "The source lifecycle, clock, or original wake identity is incomplete." };
        }

        try
        {
            var initial = ScheduleOccurrenceCalculator.Initialize(target);
            result = result with { TargetInitialDueAt = initial.NextAt, SourceOccurrenceId = PortableScheduleSourceIdentity.OccurrenceId(identity, cursor.NominalAt) };
            return Compare(result, observation, cursor, initial.Schedule);
        }
        catch (Exception e) when (e is KeyNotFoundException or InvalidOperationException or FormatException or ArgumentException or OverflowException or JsonException)
        {
            return result with { Reason = "The source definition or compiled target failed clock validation." };
        }
    }

    private static PortableScheduleHandoverCheck Compare(PortableScheduleHandoverCheck result, PortableScheduleObservation observed,
        PortableScheduleCursor cursor, WorkflowSchedule target)
    {
        if (observed.SourceDefinition is not { } definition || observed.SourcePool is null)
        {
            return result with { Reason = "The immutable source definition is missing or exceeds the diagnostic read bound." };
        }

        if (definition.GetProperty("Pool").GetString() != observed.SourcePool)
        {
            return result with { Reason = "The immutable source definition does not match its persisted pool." };
        }

        var cadence = definition.GetProperty("Cadence");
        var disposition = cadence.GetProperty("cadence").GetString() switch
        {
            "interval" => CheckInterval(result, observed, cursor, target, cadence),
            "cron" => CheckCron(result, observed, cursor, cadence, target),
            "at" => CheckOneShot(result, observed, cursor, target, cadence.GetProperty("Instant").GetDateTimeOffset()),
            _ => result with { Reason = "The source cadence needs separate timezone or registered calculator evidence." },
        };
        if (disposition.Compatibility != PortableScheduleCompatibility.EquivalentTiming)
        {
            return disposition;
        }

        var missed = definition.GetProperty("MissedFire").GetInt32() switch
        {
            0 => MissedOccurrencePolicy.Skip,
            1 => MissedOccurrencePolicy.Coalesce,
            2 => MissedOccurrencePolicy.Replay,
            _ => throw new FormatException(),
        };
        int delivery = definition.GetProperty("Delivery").GetInt32();
        if (delivery is < 0 or > 1)
        {
            throw new FormatException();
        }

        var admissionWindow = definition.GetProperty("AdmissionWindow");
        TimeSpan effectiveWindow = admissionWindow.ValueKind == JsonValueKind.Null
            ? result.SourceSettings.DefaultAdmissionWindow : admissionWindow.Deserialize<TimeSpan>();
        if (missed != target.Definition.Missed || (missed == MissedOccurrencePolicy.Replay && target.Definition.ReplayLimit != SourceReplayLimit) ||
            target.MissedAfter != result.SourceSettings.LateThreshold - TimeSpan.FromMicroseconds(1) ||
            effectiveWindow != target.AdmissionWindow || (delivery == 1) != target.RejectOnFull)
        {
            return Incompatible(result, "The missed-occurrence boundary, replay limit, or admission policy differs.");
        }

        return observed.LateRange is { } range
            ? CheckLateInterval(result, observed, cursor, range, target.Definition.Cadence, missed)
            : disposition with { EquivalentNextDueAt = cursor.DueAt };
    }

    private static PortableScheduleHandoverCheck CheckLateInterval(PortableScheduleHandoverCheck result, PortableScheduleObservation source,
        PortableScheduleCursor cursor, PortableScheduleLateRange range, CadenceDefinition cadence, MissedOccurrencePolicy missed)
    {
        if (cadence is not { Kind: CadenceKind.Interval, Interval: { } period } ||
            range.Count % SourceLateScanLimit != 0 || range.Count > range.Latest.Ordinal ||
            range.Latest.Ordinal != cursor.Ordinal - 1 || cursor.DueAt > range.Cutoff ||
            cursor.NominalAt - range.Latest.NominalAt != period || range.Latest.DueAt != SourceDue(range.Latest, source.JitterSeed,
                cadence.Jitter is { } jitter ? Amplitude(period, jitter.MinimumSpacing, jitter.Fraction) : 0) ||
            result.SourceSettings.LateThreshold.Ticks > DateTimeOffset.MaxValue.UtcTicks - range.Cutoff.UtcTicks)
        {
            return result with { Reason = "The retained partial late scan does not match the original bounded interval cursor." };
        }

        var through = range.Cutoff + result.SourceSettings.LateThreshold;
        if (through > source.ObservedAt)
        {
            return result with { Reason = "The retained partial late scan horizon is later than the source observation." };
        }

        long first = range.Latest.Ordinal - range.Count + 1;
        var window = new ScheduleSweepWindow(through, range.Cutoff.AddMicroseconds(1), range.Count, range.Latest.DueAt);
        var replay = new List<string>();
        if (missed == MissedOccurrencePolicy.Replay)
        {
            var nominal = source.Anchor.AddTicks(checked(first * period.Ticks));
            for (int index = 0; index < SourceReplayLimit; index++)
            {
                replay.Add(PortableScheduleSourceIdentity.OccurrenceId(source.Identity, nominal.AddTicks(checked(index * period.Ticks))));
            }
        }

        return result with
        {
            Reason = "The late scan boundary is verified. The selected replay identities and source authority require reconciliation.",
            LateRangeEvidence = new(window, first, replay.AsReadOnly()),
        };
    }

    private static PortableScheduleHandoverCheck CheckCron(PortableScheduleHandoverCheck result, PortableScheduleObservation source,
        PortableScheduleCursor cursor, JsonElement cadence, WorkflowSchedule target)
    {
        if (target.Definition.Cadence.Kind != CadenceKind.Cron || target.Anchor != source.Anchor)
        {
            return Incompatible(result, "The target cron cadence or source anchor differs.");
        }

        string? expression = cadence.GetProperty("Expression").GetString();
        string? zone = cadence.TryGetProperty("TimeZoneId", out var timeZone) ? timeZone.GetString() : null;
        bool utc = zone is null or "UTC" or "Etc/UTC";
        if (utc ? target.Definition.TimeZone is not ("UTC" or "Etc/UTC")
            : zone != target.Definition.TimeZone || !target.PortableCronTransitions)
        {
            return result with { Reason = "The persisted cron zone needs separate transition rules before it can be compared." };
        }

        if (expression is null || expression != target.Definition.Cadence.Cron ||
            result.SourceSettings.MinimumCadence > TimeSpan.FromMinutes(1))
        {
            return result with { Reason = "The cron declaration or minimum spacing needs separate compatibility evidence." };
        }

        if (cursor.Ordinal > MaxCronOrdinalCheck)
        {
            return result with { Reason = "The retained cron ordinal exceeds the bounded verification range." };
        }

        var sourceZone = utc ? TimeZoneInfo.Utc : TimeZoneInfo.FindSystemTimeZoneById(zone!);
        var cron = CronExpression.Parse(expression, CronFormat.Standard);
        var expected = source.Anchor;
        for (long ordinal = 1; ordinal <= cursor.Ordinal; ordinal++)
        {
            if (cron.GetNextOccurrence(expected, sourceZone) is not { } next || next > cursor.NominalAt)
            {
                return result with { Reason = "The persisted cursor and ordinal do not match the original cron calendar." };
            }

            expected = next;
        }

        if (cursor.NominalAt != expected || cursor.DueAt != expected ||
            result.TargetInitialDueAt != cron.GetNextOccurrence(source.Anchor, sourceZone))
        {
            return result with { Reason = "The persisted cursor or compiled initial occurrence disagrees with the original cron calendar." };
        }

        return Equivalent(result);
    }

    private static PortableScheduleHandoverCheck CheckOneShot(PortableScheduleHandoverCheck result, PortableScheduleObservation observed,
        PortableScheduleCursor cursor, WorkflowSchedule target, DateTimeOffset instant)
    {
        if (!Canonical(instant) || cursor.Ordinal != 1 || cursor.NominalAt != instant || cursor.DueAt != instant)
        {
            return result with { Reason = "The persisted one-shot cursor does not match the original definition." };
        }

        return target.Definition.Cadence.Kind == CadenceKind.OneShot && result.TargetInitialDueAt == instant && target.Anchor == observed.Anchor
            ? Equivalent(result) : Incompatible(result, "The target one-shot instant or anchor differs.");
    }

    private static PortableScheduleHandoverCheck CheckInterval(PortableScheduleHandoverCheck result, PortableScheduleObservation observed,
        PortableScheduleCursor cursor, WorkflowSchedule target, JsonElement cadence)
    {
        TimeSpan period = cadence.GetProperty("Period").Deserialize<TimeSpan>();
        double jitter = cadence.GetProperty("Jitter").GetDouble();
        if (period < result.SourceSettings.MinimumCadence || !WholeMicroseconds(period) || jitter is not (>= 0 and <= 1) ||
            (cursor.NominalAt - observed.Anchor).Ticks != checked(period.Ticks * cursor.Ordinal))
        {
            return result with { Reason = "The persisted interval cursor is inconsistent with the original interval grid." };
        }

        long amplitude = Amplitude(period, result.SourceSettings.MinimumCadence, jitter);
        if (cursor.DueAt != SourceDue(cursor, observed.JitterSeed, amplitude))
        {
            return result with { Reason = "The persisted due clock disagrees with the original seed and ordinal." };
        }

        if (target.Definition.Cadence is not { Kind: CadenceKind.Interval, Interval: { } targetPeriod } ||
            targetPeriod != period || target.Anchor != observed.Anchor)
        {
            return Incompatible(result, "The target interval grid or anchor differs.");
        }

        var targetJitter = target.Definition.Cadence.Jitter;
        long targetAmplitude = targetJitter is null ? 0 : Amplitude(period, targetJitter.MinimumSpacing, targetJitter.Fraction);
        if (targetAmplitude != amplitude || (amplitude != 0 && target.PortableIntervalSeed != observed.JitterSeed))
        {
            return Incompatible(result, "The installed jitter amplitude or seed differs from the portable clock.");
        }

        return Equivalent(result);
    }

    private static PortableScheduleHandoverCheck Equivalent(PortableScheduleHandoverCheck result) =>
        result with { Compatibility = PortableScheduleCompatibility.EquivalentTiming, Reason = "The supported timing rules agree for the observed cursor." };

    private static PortableScheduleHandoverCheck Incompatible(PortableScheduleHandoverCheck result, string reason) =>
        result with { Compatibility = PortableScheduleCompatibility.Incompatible, Reason = reason };

    private static long Amplitude(TimeSpan period, TimeSpan spacing, double fraction) =>
        Math.Min((period - spacing).Ticks / (2 * TimeSpan.TicksPerMicrosecond),
            (long)(period.Ticks / TimeSpan.TicksPerMicrosecond * fraction));

    private static DateTimeOffset SourceDue(PortableScheduleCursor cursor, Guid seed, long amplitude)
    {
        Span<byte> input = stackalloc byte[24];
        Span<byte> digest = stackalloc byte[32];
        seed.TryWriteBytes(input, bigEndian: true, out _);
        BinaryPrimitives.WriteInt64BigEndian(input[16..], cursor.Ordinal);
        SHA256.HashData(input, digest);
        ulong sample = BinaryPrimitives.ReadUInt64BigEndian(digest);
        long offset = (long)(sample % (ulong)((2 * amplitude) + 1)) - amplitude;
        long ticks = cursor.NominalAt.UtcTicks + (offset * TimeSpan.TicksPerMicrosecond);
        return ticks >= 0 && ticks <= DateTimeOffset.MaxValue.UtcTicks ? new DateTimeOffset(ticks, TimeSpan.Zero) : cursor.NominalAt;
    }

    private static bool WholeMicroseconds(TimeSpan duration) => duration.Ticks % TimeSpan.TicksPerMicrosecond == 0;

    private static bool Canonical(DateTimeOffset instant) =>
        instant.Offset == TimeSpan.Zero && instant.UtcTicks % TimeSpan.TicksPerMicrosecond == 0;

    private static PortableScheduleLateRange? ReadLateRange(NpgsqlDataReader reader)
    {
        if (!reader.GetBoolean(11))
        {
            return null;
        }

        var range = reader.IsDBNull(7) ? null : JsonSerializer.Deserialize<PortableScheduleLateRange>(reader.GetString(7));
        if (range is not { Latest: { Ordinal: > 0 } latest, Count: > 0 } ||
            !Canonical(range.Cutoff) || !Canonical(latest.NominalAt) || !Canonical(latest.DueAt) || latest.DueAt > range.Cutoff)
        {
            throw new JsonException("The portable scheduler late range is incomplete.");
        }

        return range;
    }

    private async Task<PortableScheduleObservation?> ObserveAsync(PortableScheduleSource identity, NpgsqlTransaction? transaction,
        CancellationToken cancellationToken)
    {
        string schema = identity.RuntimeNamespace;
        string sql = $"""
            SELECT s.lifecycle, s.anchor_at, s.jitter_seed, s.wake_revision, s.nominal_at, s.due_at, s.ordinal,
                CASE WHEN octet_length(s.late_range::text) <= 8192 THEN s.late_range::text END, r.pool,
                CASE WHEN octet_length(r.definition::text) <= {MaxDefinitionBytes} THEN r.definition::text END,
                statement_timestamp(), s.late_range IS NOT NULL
            FROM "{schema}".runtime_namespace AS runtime
            JOIN "{schema}".schedule_namespace AS scheduler ON scheduler.singleton AND scheduler.runtime_generation = runtime.generation
            JOIN "{schema}".schedule AS s ON s.tenant COLLATE pg_catalog."C" = $3 AND s.schedule_id COLLATE pg_catalog."C" = $4
            LEFT JOIN "{schema}".schedule_revision AS r ON r.tenant COLLATE pg_catalog."C" = s.tenant
                AND r.schedule_id COLLATE pg_catalog."C" = s.schedule_id
                AND r.generation = s.generation AND r.version = s.definition_version
            WHERE runtime.singleton AND runtime.schema_version = 4 AND runtime.namespace_name COLLATE pg_catalog."C" = $1
                AND scheduler.scheduler_name COLLATE pg_catalog."C" = $1 AND runtime.generation = $2
                AND runtime.provider COLLATE pg_catalog."C" = 'postgresql' AND scheduler.provider COLLATE pg_catalog."C" = 'postgresql'
                AND s.generation = $5 AND s.version = $6
            LIMIT 2
            """;
        await using var command = transaction is null ? this.source.CreateCommand(sql) : new NpgsqlCommand(sql, transaction.Connection, transaction);
        command.Parameters.AddWithValue(identity.RuntimeNamespace);
        command.Parameters.AddWithValue(identity.RuntimeGeneration);
        command.Parameters.AddWithValue(identity.Tenant);
        command.Parameters.AddWithValue(identity.ScheduleId);
        command.Parameters.AddWithValue(identity.Generation);
        command.Parameters.AddWithValue(identity.Version);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var observation = ReadObservation(identity, reader);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? null : observation;
    }

    private static PortableScheduleObservation ReadObservation(PortableScheduleSource identity, NpgsqlDataReader reader)
    {
        PortableScheduleCursor? cursor = reader.IsDBNull(4)
            ? null : new(reader.GetFieldValue<DateTimeOffset>(4), reader.GetFieldValue<DateTimeOffset>(5), reader.GetInt64(6));
        var lateRange = ReadLateRange(reader);
        return new PortableScheduleObservation(identity, (PortableScheduleLifecycle)reader.GetInt16(0), reader.GetFieldValue<DateTimeOffset>(1),
            reader.GetGuid(2), reader.GetGuid(3), cursor, lateRange, reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? null : JsonSerializer.Deserialize<JsonElement>(reader.GetString(9)), reader.GetFieldValue<DateTimeOffset>(10));
    }
}
