using System.Text.Json;

using Npgsql;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    /// <inheritdoc />
    public async ValueTask<WorkflowScheduleState?> ReadScheduleAsync(ScheduleScope scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        return await ReadScheduleAsync(connection, null, scope, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<ManualScheduleResult> TriggerAsync(ScheduleScope scope, long expectedGeneration, string requestId,
        DateTimeOffset now, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);
        var id = ScheduleOccurrenceCalculator.ManualOccurrenceId(scope, requestId);
        await using var permit = await this.EnterRecoveryAsync(GetRecoveryScope(scope), RecoveryMutation.Ingress,
            OperationId(id), cancellationToken).ConfigureAwait(false);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        // Different schedules share one service's manual delivery capacity.
        await using var gate = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 801147))", connection, transaction);
        gate.Parameters.AddWithValue(scope.Service);
        await gate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        var current = await ReadScheduleAsync(connection, transaction, scope, cancellationToken).ConfigureAwait(false);
        var prior = await ReadOccurrenceAsync(connection, transaction, scope, id, cancellationToken).ConfigureAwait(false);
        if (prior is not null || current?.Schedule.Definition.Generation != expectedGeneration)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            if (prior?.Occurrence.Generation == expectedGeneration)
            {
                return new(ManualScheduleOutcome.Duplicate, id);
            }

            return new(prior is null && current is null ? ManualScheduleOutcome.Missing : ManualScheduleOutcome.Conflict);
        }

        await using var slots = new NpgsqlCommand("""
            SELECT count(*) FROM (
                SELECT 1 FROM strategos_schedule.occurrence WHERE service = $1 AND is_manual AND disposition = 0 LIMIT $2
            ) AS pending
            """, connection, transaction);
        slots.Parameters.AddWithValue(scope.Service);
        slots.Parameters.AddWithValue(ScheduleDeliveryRules.ManualSlotsPerService);
        if (await slots.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is long pending &&
            pending == ScheduleDeliveryRules.ManualSlotsPerService)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
            return new(ManualScheduleOutcome.Capacity);
        }

        var occurrence = ScheduleOccurrenceCalculator.ManualOccurrence(current.Schedule, requestId, now);
        if (await RecordOccurrencesAsync(connection, transaction, [occurrence], occurrence.NominalAt, true,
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

    private static async Task<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction,
        ScheduleScope scope, string occurrenceId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("""
            SELECT body, disposition, work_id FROM strategos_schedule.occurrence
            WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND id = $4
            """, connection, transaction);
        BindScope(command, scope);
        command.Parameters.AddWithValue(occurrenceId);
        await using var row = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await row.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var status = row.GetInt16(1) switch
        {
            0 => WorkflowOccurrenceStatus.Pending,
            1 => WorkflowOccurrenceStatus.Delivered,
            2 => WorkflowOccurrenceStatus.NeedsReview,
            3 => WorkflowOccurrenceStatus.Superseded,
            4 => WorkflowOccurrenceStatus.Rejected,
            _ => throw new InvalidOperationException("Unrecognized schedule occurrence disposition."),
        };
        return new(JsonSerializer.Deserialize(row.GetString(0), ScheduleJsonContext.Default.WorkflowOccurrence)!,
            status, await row.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false) ? null : row.GetGuid(2));
    }
}
