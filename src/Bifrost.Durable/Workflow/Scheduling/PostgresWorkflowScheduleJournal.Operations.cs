using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Npgsql;
using NpgsqlTypes;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    private const string ReceiptProjection = """
        SELECT CASE WHEN live.archived THEN saved.body ELSE live.body END, live.disposition, live.work_id, live.reason
        FROM strategos_schedule.occurrence live
        LEFT JOIN strategos_schedule.archived_occurrence saved ON saved.id = live.id

        """;

    /// <inheritdoc />
    public async ValueTask<WorkflowScheduleState?> ReadScheduleAsync(ScheduleScope scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var state = await ReadScheduleAsync(connection, null, scope, cancellationToken).ConfigureAwait(false);
        return state?.Lifecycle == ScheduleLifecycle.Removed ? null : state;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkflowScheduleState>> ReadSchedulesAsync(string service, string tenant,
        string? afterKey = null, int limit = 100, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, afterKey, limit);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand("""
            SELECT body FROM strategos_schedule.schedule
            WHERE service = $1 AND tenant = $2 AND ($3 IS NULL OR schedule_key > $3)
              AND COALESCE((body->>'Lifecycle')::integer, 0) <> $4
            ORDER BY schedule_key LIMIT $5
            """, connection);
        command.Parameters.AddWithValue(service);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(NpgsqlDbType.Text, afterKey is null ? DBNull.Value : afterKey);
        command.Parameters.AddWithValue((int)ScheduleLifecycle.Removed);
        command.Parameters.AddWithValue(limit);
        await using var row = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var result = new List<WorkflowScheduleState>();
        while (await row.ReadAsync(cancellationToken).ConfigureAwait(false))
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
        var operation = new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 16));
        await using var permit = await this.EnterRecoveryAsync(recoveryScope, RecoveryMutation.Ingress, operation, cancellationToken)
            .ConfigureAwait(false);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken).ConfigureAwait(false);
        var result = ScheduleOccurrenceCalculator.ChangeLifecycle(current, expected, control);
        if (result.Outcome != ScheduleControlOutcome.Updated)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return result;
        }

        await UpdateScheduleStateAsync(connection, transaction, result.State!, cancellationToken).ConfigureAwait(false);
        await CommitProtectedAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
        if (result.State is { } committed) _ = cadences?.IsFaulted(committed);
        return result;
    }

    /// <inheritdoc />
    public async ValueTask<ManualScheduleResult> TriggerAsync(ScheduleScope scope, ScheduleVersion expected, string requestId,
        DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ScheduleOccurrenceCalculator.ValidateVersion(expected);
        var id = ScheduleOccurrenceCalculator.ManualOccurrenceId(scope, requestId);
        await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(scope), RecoveryMutation.Ingress,
            OperationId(id), cancellationToken).ConfigureAwait(false);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await this.LockScheduleCapacityAsync(connection, transaction, scope.Service, permit, cancellationToken).ConfigureAwait(false);
        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken).ConfigureAwait(false);
        await using var legacyManual = new NpgsqlCommand("""
            SELECT original_id FROM strategos_schedule.portable_manual_receipt
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND request_id = $4
            """, connection, transaction);
        BindScope(legacyManual, scope);
        legacyManual.Parameters.AddWithValue(requestId);
        if (await legacyManual.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is string originalId)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return new(ManualScheduleOutcome.Duplicate, originalId);
        }

        var prior = await ReadOccurrenceAsync(connection, transaction, scope, id, cancellationToken).ConfigureAwait(false);
        if (prior is not null || current is null || current.Lifecycle == ScheduleLifecycle.Removed ||
            current.Schedule.Definition.Generation != expected.Generation || current.Revision != expected.Revision)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            if (prior?.Occurrence.Generation == expected.Generation && prior.Occurrence.ScheduleRevision == expected.Revision)
            {
                return new(ManualScheduleOutcome.Duplicate, id);
            }

            return new(prior is null && (current is null || current.Lifecycle == ScheduleLifecycle.Removed)
                ? ManualScheduleOutcome.Missing : ManualScheduleOutcome.Conflict);
        }

        var (available, manualPending) = await this.ReadDeliveryCapacityAsync(connection, transaction, scope, cancellationToken)
            .ConfigureAwait(false);
        if (available == 0 || manualPending >= this.limits.ManualSlotsPerService)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return new(ManualScheduleOutcome.Capacity);
        }

        var occurrence = ScheduleOccurrenceCalculator.ManualOccurrence(current, requestId, now);
        if (await RecordOccurrencesAsync(connection, transaction, [occurrence], occurrence.NominalAt, true, available,
                cancellationToken).ConfigureAwait(false) != 1)
        {
            throw new InvalidOperationException("The locked schedule did not record the manual occurrence.");
        }

        await this.ObserveAsync(ExecutionTransaction.Request, id, "schedule-manual-occurrence", cancellationToken).ConfigureAwait(false);
        await CommitProtectedAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
        return new(ManualScheduleOutcome.Accepted, id);
    }

    /// <inheritdoc />
    public async ValueTask<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(ScheduleScope scope, string occurrenceId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(occurrenceId);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        return await ReadOccurrenceAsync(connection, null, scope, occurrenceId, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<WorkflowOccurrenceHistoryPage> ReadHistoryAsync(ScheduleScope scope, WorkflowOccurrenceStatus? status = null,
        WorkflowOccurrenceHistoryCursor? after = null, int limit = 100, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateHistoryPage(scope, status, after, limit);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(ReceiptProjection + """
            WHERE live.service = $1 AND live.tenant = $2 AND live.schedule_key = $3
              AND ($4 IS NULL OR (live.nominal_at, live.id) > ($4, $5))
              AND ($6 IS NULL OR live.disposition = $6)
            ORDER BY live.nominal_at, live.id LIMIT $7
            """, connection);
        BindScope(command, scope);
        Timestamp(command, after?.NominalAt);
        command.Parameters.AddWithValue(NpgsqlDbType.Text, after is null ? DBNull.Value : after.OccurrenceId);
        command.Parameters.AddWithValue(NpgsqlDbType.Smallint, status.HasValue ? (short)status.Value : DBNull.Value);
        command.Parameters.AddWithValue(limit + 1);
        await using var row = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var matches = new List<WorkflowOccurrenceReceipt>(limit + 1);
        while (await row.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            matches.Add(await ReadOccurrenceReceiptAsync(row, cancellationToken).ConfigureAwait(false));
        }

        return ScheduleDeliveryRules.HistoryPage(scope, status, matches, limit);
    }

    private static async Task<WorkflowScheduleState?> ReadScheduleAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction,
        ScheduleScope scope, CancellationToken cancellationToken)
    {
        const string select = """
            SELECT body FROM strategos_schedule.schedule
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3
            """;
        await using var command = new NpgsqlCommand(transaction is null ? select : select + " FOR NO KEY UPDATE", connection, transaction);
        BindScope(command, scope);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is string body
            ? JsonSerializer.Deserialize(body, ScheduleJsonContext.Default.WorkflowScheduleState) : null;
    }

    private static async Task UpdateScheduleStateAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        WorkflowScheduleState state, CancellationToken cancellationToken)
    {
        await using var update = new NpgsqlCommand("""
            UPDATE strategos_schedule.schedule SET body = $4, next_at = $5
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3
            """, connection, transaction);
        BindScope(update, state.Schedule.Scope);
        Json(update, JsonSerializer.Serialize(state, ScheduleJsonContext.Default.WorkflowScheduleState));
        Timestamp(update, state.Wake?.DueAt);
        await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction,
        ScheduleScope scope, string occurrenceId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ReceiptProjection + """
            WHERE live.service = $1 AND live.tenant = $2 AND live.schedule_key = $3 AND live.id = $4
            """, connection, transaction);
        BindScope(command, scope);
        command.Parameters.AddWithValue(occurrenceId);
        await using var row = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await row.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await ReadOccurrenceReceiptAsync(row, cancellationToken).ConfigureAwait(false);
    }

    private static async ValueTask<WorkflowOccurrenceReceipt> ReadOccurrenceReceiptAsync(NpgsqlDataReader row, CancellationToken cancellationToken) =>
        new(JsonSerializer.Deserialize(row.GetString(0), ScheduleJsonContext.Default.WorkflowOccurrence)!,
            ReadDisposition(row.GetInt16(1)), await row.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false) ? null : row.GetGuid(2))
        { Reason = await row.IsDBNullAsync(3, cancellationToken).ConfigureAwait(false) ? null : row.GetString(3) };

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
}
