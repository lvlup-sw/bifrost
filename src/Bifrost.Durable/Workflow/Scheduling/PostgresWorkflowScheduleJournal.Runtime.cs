using System.Collections.Immutable;
using System.Globalization;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Collections;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Scheduling;
using Npgsql;

namespace Bifrost.Durable.Workflow.Scheduling;

/// <summary>Creates or updates an instance of an approved compiled schedule template.</summary>
public sealed record RuntimeCalendarCommand(Guid RequestId, string Key, string Template, ScheduleVersion? Expected,
    CadenceDefinition Cadence, string TimeZone, DateTimeOffset EffectiveAt, string Input)
{
    /// <summary>A lifecycle request leaves the cadence and input unchanged.</summary>
    public ScheduleControl? Control { get; init; }

    /// <summary>Emit one occurrence at activation, including when activation coincides with a cron tick.</summary>
    public bool RunNow { get; init; }

    /// <summary>How ticks during an unfinished execution are handled.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ScheduleOverlapPolicy Overlap { get; init; }

    /// <summary>Per-weekday JSON input overrides in the calendar's time zone.</summary>
    public ImmutableSortedDictionary<DayOfWeek, string> Weekdays { get; init; } = ImmutableSortedDictionary<DayOfWeek, string>.Empty;

    /// <summary>Local holidays for recurring cron schedules.</summary>
    public ImmutableArray<DateOnly> Exclusions { get; init; } = [];
}

/// <summary>The durable answer recorded for one calendar request.</summary>
public sealed record CalendarReceipt(ScheduleVersion Version, ScheduleLifecycle Lifecycle, DateTimeOffset? NextAt);

[JsonSerializable(typeof(RuntimeCalendarCommand))]
[JsonSerializable(typeof(CalendarReceipt))]
internal sealed partial class CalendarCommandJson : JsonSerializerContext;

public sealed partial class PostgresWorkflowScheduleJournal
{
    /// <summary>Applies an authenticated revision or replays the original answer after an uncertain commit.</summary>
    public async Task<CalendarReceipt> ApplyCalendarAsync(PostgresScheduleBindings bindings, ClaimsPrincipal actor,
        RuntimeCalendarCommand command, DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        var scope = Authorize(bindings, actor, command);
        await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(scope), RecoveryMutation.Ingress,
            command.RequestId, cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var receipt = await this.ApplyRuntimeAsync(transaction, bindings, scope, command, now, permit, cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        return receipt;
    }

    /// <summary>Stages the calendar on the same PostgreSQL transaction as the business write. Roll back on any failure.</summary>
    public async Task<CalendarReceipt> StageCalendarAsync(NpgsqlTransaction transaction, PostgresScheduleBindings bindings,
        ClaimsPrincipal actor, RuntimeCalendarCommand command, DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var scope = Authorize(bindings, actor, command);
        if (this.RecoveryEnabled)
        {
            throw new InvalidOperationException("An independently protected calendar requires its own recovery transaction.");
        }

        WorkflowTransactions.ValidateStoreTransaction(this.dataSource, transaction);
        return await this.ApplyRuntimeAsync(transaction, bindings, scope, command, now, null, cancellationToken);
    }

    private static ScheduleScope Authorize(PostgresScheduleBindings bindings, ClaimsPrincipal actor, RuntimeCalendarCommand command)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(actor);
        ArgumentNullException.ThrowIfNull(command);
        ArgumentOutOfRangeException.ThrowIfEqual(command.RequestId, Guid.Empty);
        ArgumentException.ThrowIfNullOrWhiteSpace(command.Template);
        ArgumentException.ThrowIfNullOrWhiteSpace(command.Key);
        if (actor.Identity is not ClaimsIdentity { IsAuthenticated: true } identity ||
            identity.FindAll("tenant").Take(2).ToArray() is not [var claim] ||
            !identity.HasClaim("bifrost.calendar", bindings.Service + "/" + command.Template))
        {
            throw new UnauthorizedAccessException("A grant for the tenant and schedule template is required.");
        }

        return new ScheduleScope(bindings.Service, claim.Value, command.Key);
    }

    private async Task<CalendarReceipt> ApplyRuntimeAsync(NpgsqlTransaction transaction, PostgresScheduleBindings bindings,
        ScheduleScope scope, RuntimeCalendarCommand command, DateTimeOffset now, IRecoveryMutationPermit? permit,
        CancellationToken cancellationToken)
    {
        var binding = bindings.RuntimeBinding(command.Template, scope.Key);
        var fingerprint = ComputeCommandFingerprint(command);
        var connection = transaction.Connection!;
        await this.LockScheduleCapacityAsync(connection, transaction, scope.Service, permit, cancellationToken);
        await using var replay = new NpgsqlCommand("""
            SELECT CASE WHEN fingerprint = $5 THEN receipt::text ELSE '' END FROM bifrost_schedule.calendar_request
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND request_id = $4
            """, connection, transaction);
        BindScope(replay, scope);
        PgParamBuilder.For(replay.Parameters)
            .Uuid(command.RequestId)
            .Text(fingerprint);
        if (await replay.ExecuteScalarAsync(cancellationToken) is string prior)
        {
            return prior.Length == 0 ? throw new InvalidOperationException("Calendar request ID was reused with different inputs.")
                : JsonSerializer.Deserialize(prior, CalendarCommandJson.Default.CalendarReceipt)
                    ?? throw new InvalidOperationException("Calendar receipt deserialized to null.");
        }

        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken);
        if (current is null ? command.Expected is not null || command.Control is not null :
            current.Schedule.Runtime?.Template != command.Template || current.Lifecycle == ScheduleLifecycle.Removed ||
            command.Expected != new ScheduleVersion(current.Schedule.Definition.Generation, current.Revision))
        {
            throw new InvalidOperationException("Calendar revision conflict.");
        }

        WorkflowScheduleState state;
        if (command.Control is { } control)
        {
            var expected = command.Expected ?? throw new InvalidOperationException("Calendar revision conflict.");
            var result = ScheduleOccurrenceCalculator.ChangeLifecycle(current, expected, control);
            state = result.State ?? throw new InvalidOperationException("Schedule lifecycle change returned null state.");
            if (control == ScheduleControl.Resume && result.Outcome == ScheduleControlOutcome.Updated &&
                state.NextAt is { } due && due < now)
            {
                var schedule = state.Schedule;
                var runtime = schedule.Runtime ?? throw new InvalidOperationException("Resumed schedule has no runtime binding.");
                var resumed = ScheduleOccurrenceCalculator.Initialize(schedule with
                {
                    Anchor = now,
                    Runtime = runtime with { RunNow = false },
                });
                state = state with { NextAt = resumed.NextAt, Window = null };
            }

            await UpdateScheduleStateAsync(connection, transaction, state, cancellationToken);
        }
        else
        {
            state = this.PrepareRuntime(scope, binding, bindings.GraphDigest, command, current, now);
            if (current is null && !await this.HasCalendarRoomAsync(connection, transaction, scope, cancellationToken))
            {
                throw new InvalidOperationException("The calendar capacity is exhausted.");
            }

            if (!await UpsertCalendarAsync(transaction, state, ScheduleOccurrenceCalculator.RegistrationFingerprint(state.Schedule), cancellationToken))
            {
                throw new InvalidOperationException("Calendar revision conflict.");
            }

            await this.AdvanceCalendarAsync(transaction, scope, state.Schedule.Definition.Generation, cancellationToken);
        }

        var receipt = new CalendarReceipt(new ScheduleVersion(state.Schedule.Definition.Generation, state.Revision), state.Lifecycle, state.NextAt);
        await using var insert = new NpgsqlCommand("""
            INSERT INTO bifrost_schedule.calendar_request(service, tenant, schedule_key, request_id, fingerprint, receipt)
            VALUES ($1, $2, $3, $4, $5, $6)
            """, connection, transaction);
        BindScope(insert, scope);
        PgParamBuilder.For(insert.Parameters)
            .Uuid(command.RequestId)
            .Text(fingerprint);
        Json(insert, JsonSerializer.Serialize(receipt, CalendarCommandJson.Default.CalendarReceipt));
        await insert.ExecuteNonQueryAsync(cancellationToken);
        return receipt;
    }

    private WorkflowScheduleState PrepareRuntime(ScheduleScope scope, PostgresScheduleBindings.Binding binding, string digest,
        RuntimeCalendarCommand command, WorkflowScheduleState? current, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(command.Cadence);
        ArgumentNullException.ThrowIfNull(command.Weekdays);
        ArgumentNullException.ThrowIfNull(command.Input);
        if (command.Cadence.Kind == CadenceKind.Custom || command.Cadence.Jitter is not null ||
            command.Exclusions.IsDefault || command.Exclusions.Length > 366 ||
            (command.Exclusions.Length > 0 && command.Cadence.Kind != CadenceKind.Cron) ||
            (command.Cadence.Kind == CadenceKind.OneShot && command.RunNow) ||
            command.Weekdays.Keys.Any(day => !Enum.IsDefined(day)))
        {
            throw new ArgumentException("Invalid runtime calendar settings.", nameof(command));
        }

        var anchor = command.EffectiveAt > now ? command.EffectiveAt : now;
        if (command.Cadence.At < anchor)
        {
            throw new ArgumentException("A single occurrence must be at or after activation.", nameof(command));
        }

        var settings = new CalendarInputs(command.Template, binding.Projection.Normalize(command.Input),
            [.. command.Weekdays.Select(binding, static (binding, item) => new WeekdayInput(item.Key, binding.Projection.Normalize(item.Value)))],
            [.. command.Exclusions.Distinct().Order().Select(date => date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture))], command.RunNow);
        var generation = Math.Max(binding.Schedule.Generation, checked((current?.Schedule.Definition.Generation ?? 0) + 1));
        var definition = binding.Schedule with { Key = scope.Key, Generation = generation, Cadence = command.Cadence, TimeZone = command.TimeZone };
        var schedule = new WorkflowSchedule(scope, definition, digest, anchor) { Runtime = settings, Overlap = command.Overlap };
        var result = ScheduleOccurrenceCalculator.Initialize(schedule);
        this.limits.ValidateInterval(definition.Cadence);
        return result with { Lifecycle = current?.Lifecycle ?? ScheduleLifecycle.Active };
    }

    private static string ComputeCommandFingerprint(RuntimeCalendarCommand command)
    {
        using var writer = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(writer.Writer, command, CalendarCommandJson.Default.RuntimeCalendarCommand);
        return Bifrost.Buffers.Utf8Sha256.HexLower(writer.WrittenSpan);
    }
}
