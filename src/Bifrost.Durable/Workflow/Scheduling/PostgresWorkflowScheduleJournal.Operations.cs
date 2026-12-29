using System.Text.Json;

using Npgsql;

using Bifrost.Buffers;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    private const string ReceiptProjection = """
        SELECT CASE WHEN live.archived THEN saved.body ELSE live.body END, live.disposition, live.work_id, live.reason
        FROM bifrost_schedule.occurrence live
        LEFT JOIN bifrost_schedule.archived_occurrence saved ON saved.id = live.id

        """;

    /// <inheritdoc />
    public async ValueTask<WorkflowScheduleState?> ReadScheduleAsync(ScheduleScope scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var state = await ReadScheduleAsync(connectionScope.Connection, null, scope, cancellationToken);
        return state?.Lifecycle == ScheduleLifecycle.Removed ? null : state;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkflowScheduleState>> ReadSchedulesAsync(string service, string tenant,
        string? afterKey = null, int limit = 100, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, afterKey, limit);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        await using var command = new NpgsqlCommand("""
            SELECT body FROM bifrost_schedule.schedule
            WHERE service = $1 AND tenant = $2 AND ($3 IS NULL OR schedule_key > $3)
              AND COALESCE((body->>'Lifecycle')::integer, 0) <> $4
            ORDER BY schedule_key LIMIT $5
            """, connectionScope.Connection);
        PgParamBuilder.For(command.Parameters)
            .Text(service)
            .Text(tenant)
            .Text(afterKey)
            .Int((int)ScheduleLifecycle.Removed)
            .Int(limit);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        var result = new List<WorkflowScheduleState>();
        while (await row.ReadAsync(cancellationToken))
        {
            result.Add(JsonSerializer.Deserialize(row.GetString(0), ScheduleJsonContext.Default.WorkflowScheduleState)!);
        }

        return result;
    }

    /// <inheritdoc />
    public async ValueTask<ScheduleControlResult> ChangeLifecycleAsync(ScheduleScope scope, ScheduleVersion expected,
        ScheduleControl control, CancellationToken cancellationToken = default)
    {
        ScheduleOccurrenceCalculator.ValidateVersion(expected);
        var recoveryScope = GetRecoveryScope(scope);
        var identity = FormattableString.Invariant($"schedule-control-v1\0{recoveryScope.Scope}\0{expected.Generation}\0{expected.Revision}\0{(int)control}");
        var operation = Utf8Sha256.DeterministicGuid(identity);
        await using var permit = await this.EnterRecoveryAsync(recoveryScope, RecoveryMutation.Ingress, operation, cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken);
        var result = ScheduleOccurrenceCalculator.ChangeLifecycle(current, expected, control);
        if (result.Outcome != ScheduleControlOutcome.Updated)
        {
            await RecordNoMutationAsync(permit);
            return result;
        }

        await UpdateScheduleStateAsync(connection, transaction, result.State!, cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        if (result.State is { } committed)
        {
            _ = cadences?.IsFaulted(committed);
        }

        return result;
    }

    /// <inheritdoc />
    public async ValueTask<ManualScheduleResult> TriggerAsync(ScheduleScope scope, ScheduleVersion expected, string requestId,
        DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ScheduleOccurrenceCalculator.ValidateVersion(expected);
        var id = ScheduleOccurrenceCalculator.ManualOccurrenceId(scope, requestId);
        await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(scope), RecoveryMutation.Ingress,
            OperationId(id), cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await this.LockScheduleCapacityAsync(connection, transaction, scope.Service, permit, cancellationToken);
        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken);
        await using var legacyManual = new NpgsqlCommand("""
            SELECT original_id FROM bifrost_schedule.portable_manual_receipt
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND request_id = $4
            """, connection, transaction);
        BindScope(legacyManual, scope);
        PgParamBuilder.For(legacyManual.Parameters).Text(requestId);
        if (await legacyManual.ExecuteScalarAsync(cancellationToken) is string originalId)
        {
            await RecordNoMutationAsync(permit);
            return new(ManualScheduleOutcome.Duplicate, originalId);
        }

        var prior = await ReadOccurrenceAsync(connection, transaction, scope, id, cancellationToken);
        if (prior is not null || current is null || current.Lifecycle == ScheduleLifecycle.Removed ||
            current.Schedule.Definition.Generation != expected.Generation || current.Revision != expected.Revision)
        {
            await RecordNoMutationAsync(permit);
            if (prior?.Occurrence.Generation == expected.Generation && prior.Occurrence.ScheduleRevision == expected.Revision)
            {
                return new(ManualScheduleOutcome.Duplicate, id);
            }

            return new(prior is null && (current is null || current.Lifecycle == ScheduleLifecycle.Removed)
                ? ManualScheduleOutcome.Missing : ManualScheduleOutcome.Conflict);
        }

        var (available, manualPending) = await this.ReadDeliveryCapacityAsync(connection, transaction, scope, cancellationToken);
        if (available == 0 || manualPending >= this.limits.ManualSlotsPerService)
        {
            await RecordNoMutationAsync(permit);
            return new(ManualScheduleOutcome.Capacity);
        }

        var occurrence = ScheduleOccurrenceCalculator.ManualOccurrence(current, requestId, now);
        if (await this.RecordOccurrencesAsync(connection, transaction, current, [occurrence], occurrence.NominalAt, true, available,
                cancellationToken) != 1)
        {
            throw new InvalidOperationException("The locked schedule did not record the manual occurrence.");
        }

        await this.ObserveAsync(ExecutionTransaction.Request, id, "schedule-manual-occurrence", cancellationToken);
        await CommitProtectedAsync(transaction, permit, cancellationToken);
        return new(ManualScheduleOutcome.Accepted, id);
    }

    /// <inheritdoc />
    public async ValueTask<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(ScheduleScope scope, string occurrenceId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(occurrenceId);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        return await ReadOccurrenceAsync(connectionScope.Connection, null, scope, occurrenceId, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<WorkflowOccurrenceHistoryPage> ReadHistoryAsync(ScheduleScope scope, WorkflowOccurrenceStatus? status = null,
        WorkflowOccurrenceHistoryCursor? after = null, int limit = 100,
        WorkflowOccurrenceHistoryOrder order = WorkflowOccurrenceHistoryOrder.OldestFirst, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);

        ScheduleDeliveryRules.ValidateHistoryPage(scope, status, after, limit, order);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        await using var command = new NpgsqlCommand(ReceiptProjection + (order == WorkflowOccurrenceHistoryOrder.NewestFirst
            ? """
            WHERE live.service = $1 AND live.tenant = $2 AND live.schedule_key = $3
              AND ($4 IS NULL OR (live.nominal_at, live.id) < ($4, $5))
              AND ($6 IS NULL OR live.disposition = $6)
            ORDER BY live.nominal_at DESC, live.id DESC LIMIT $7
            """
            : """
            WHERE live.service = $1 AND live.tenant = $2 AND live.schedule_key = $3
              AND ($4 IS NULL OR (live.nominal_at, live.id) > ($4, $5))
              AND ($6 IS NULL OR live.disposition = $6)
            ORDER BY live.nominal_at, live.id LIMIT $7
            """), connectionScope.Connection);
        BindScope(command, scope);
        Timestamp(command, after?.NominalAt);
        PgParamBuilder.For(command.Parameters)
            .Text(after?.OccurrenceId)
            .SmallInt(status.HasValue ? (short)status.Value : null)
            .Int(limit + 1);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        var matches = new List<WorkflowOccurrenceReceipt>(limit + 1);
        while (await row.ReadAsync(cancellationToken))
        {
            matches.Add(ReadOccurrenceReceipt(row));
        }

        return ScheduleDeliveryRules.HistoryPage(scope, status, matches, limit, order);
    }

    private static async Task<WorkflowScheduleState?> ReadScheduleAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction,
        ScheduleScope scope, CancellationToken cancellationToken)
    {
        const string select = """
            SELECT body FROM bifrost_schedule.schedule
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3
            """;
        await using var command = new NpgsqlCommand(transaction is null ? select : select + " FOR NO KEY UPDATE", connection, transaction);
        BindScope(command, scope);
        return await command.ExecuteScalarAsync(cancellationToken) is string body
            ? JsonSerializer.Deserialize(body, ScheduleJsonContext.Default.WorkflowScheduleState) : null;
    }

    private static async Task UpdateScheduleStateAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        WorkflowScheduleState state, CancellationToken cancellationToken)
    {
        await using var update = new NpgsqlCommand("""
            UPDATE bifrost_schedule.schedule SET body = $4, next_at = $5
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3
            """, connection, transaction);
        BindScope(update, state.Schedule.Scope);
        Json(update, JsonSerializer.Serialize(state, ScheduleJsonContext.Default.WorkflowScheduleState));
        Timestamp(update, state.Wake?.DueAt);
        await update.ExecuteNonQueryAsync(cancellationToken);
        if (state.Lifecycle != ScheduleLifecycle.Removed)
        {
            return;
        }

        await using var discard = new NpgsqlCommand("""
            UPDATE bifrost_schedule.occurrence SET disposition=3, reason='CalendarRemoved'
            WHERE service=$1 AND tenant=$2 AND schedule_key=$3 AND disposition=0 AND reason='OverlapPending'
            """, connection, transaction);
        BindScope(discard, state.Schedule.Scope);
        await discard.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction,
        ScheduleScope scope, string occurrenceId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ReceiptProjection + """
            WHERE live.service = $1 AND live.tenant = $2 AND live.schedule_key = $3 AND live.id = $4
            """, connection, transaction);
        BindScope(command, scope);
        PgParamBuilder.For(command.Parameters).Text(occurrenceId);
        await using var row = await command.ExecuteReaderAsync(cancellationToken);
        if (!await row.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ReadOccurrenceReceipt(row);
    }

    private static WorkflowOccurrenceReceipt ReadOccurrenceReceipt(NpgsqlDataReader row)
    {
        var pg = PgRowReader.Over(row);
        return new(
            JsonSerializer.Deserialize(pg.String(0), ScheduleJsonContext.Default.WorkflowOccurrence)
                ?? throw new InvalidOperationException("Schedule occurrence deserialized to null."),
            ReadDisposition(pg.Int16(1)),
            pg.GuidOrNull(2))
        {
            Reason = pg.StringOrNull(3),
        };
    }

    private static WorkflowOccurrenceStatus ReadDisposition(short value) => value switch
    {
        0 => WorkflowOccurrenceStatus.Pending,
        1 => WorkflowOccurrenceStatus.Delivered,
        2 => WorkflowOccurrenceStatus.NeedsReview,
        3 => WorkflowOccurrenceStatus.Superseded,
        4 => WorkflowOccurrenceStatus.Rejected,
        5 => WorkflowOccurrenceStatus.Throttled,
        _ => throw new InvalidOperationException("Unrecognized schedule occurrence disposition."),
    };

    /// <summary>Reads the schedule capacity stored for a service, or null before any host installed one.</summary>
    /// <remarks>Only the stored dimensions are filled; <see cref="WorkflowScheduleLimits.MinimumInterval"/> keeps its default.</remarks>
    /// <param name="service">The schedule service.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The stored limits, or null.</returns>
    public async ValueTask<WorkflowScheduleLimits?> ReadScheduleLimitsAsync(string service, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        return await ReadStoredLimitsAsync(connectionScope.Connection, null, service, cancellationToken);
    }

    /// <summary>
    /// Replaces the schedule capacity stored for a service under the capacity lock, and returns the limits it replaced.
    /// Hosts configured with the replacement register schedules again; hosts still configured with the old limits are refused.
    /// </summary>
    /// <param name="service">The schedule service.</param>
    /// <param name="replacement">The new stored capacity.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The limits that were stored before, or null when none were.</returns>
    public async ValueTask<WorkflowScheduleLimits?> ChangeScheduleLimitsAsync(string service, WorkflowScheduleLimits replacement,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentNullException.ThrowIfNull(replacement);
        replacement.Validate();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var gate = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 801147))", connection, transaction))
        {
            PgParamBuilder.For(gate.Parameters).Text(service);
            await gate.ExecuteNonQueryAsync(cancellationToken);
        }

        var previous = await ReadStoredLimitsAsync(connection, transaction, service, cancellationToken);
        await using (var change = new NpgsqlCommand("""
            INSERT INTO bifrost_schedule.capacity
                (service, schedules_per_tenant, schedules_per_service, pending_per_tenant, pending_per_service, manual_slots_per_service)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (service) DO UPDATE SET schedules_per_tenant = EXCLUDED.schedules_per_tenant,
                schedules_per_service = EXCLUDED.schedules_per_service, pending_per_tenant = EXCLUDED.pending_per_tenant,
                pending_per_service = EXCLUDED.pending_per_service, manual_slots_per_service = EXCLUDED.manual_slots_per_service
            """, connection, transaction))
        {
            PgParamBuilder.For(change.Parameters)
                .Text(service)
                .Int(replacement.SchedulesPerTenant)
                .Int(replacement.SchedulesPerService)
                .Int(replacement.PendingPerTenant)
                .Int(replacement.PendingPerService)
                .Int(replacement.ManualSlotsPerService);
            await change.ExecuteNonQueryAsync(cancellationToken);
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return previous;
    }

    private static async Task<WorkflowScheduleLimits?> ReadStoredLimitsAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction,
        string service, CancellationToken cancellationToken)
    {
        await using var read = new NpgsqlCommand("""
            SELECT schedules_per_tenant, schedules_per_service, pending_per_tenant, pending_per_service, manual_slots_per_service
            FROM bifrost_schedule.capacity WHERE service = $1
            """, connection, transaction);
        PgParamBuilder.For(read.Parameters).Text(service);
        await using var row = await read.ExecuteReaderAsync(cancellationToken);
        return await row.ReadAsync(cancellationToken)
            ? new WorkflowScheduleLimits
            {
                SchedulesPerTenant = row.GetInt32(0),
                SchedulesPerService = row.GetInt32(1),
                PendingPerTenant = row.GetInt32(2),
                PendingPerService = row.GetInt32(3),
                ManualSlotsPerService = row.GetInt32(4),
            }
            : null;
    }
}
