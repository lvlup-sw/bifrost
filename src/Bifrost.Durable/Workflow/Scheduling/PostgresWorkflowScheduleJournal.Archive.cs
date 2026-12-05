using System.Globalization;
using System.Security.Cryptography;
using System.Text;

using Npgsql;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    private const string ArchiveSelection = """
        FROM strategos_schedule.occurrence
        WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND id = ANY($4)
          AND disposition = 1 AND work_id IS NOT NULL AND NOT archived
          AND deadline <= LEAST($5, clock_timestamp())
        ORDER BY id

        """;

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<string>> ArchiveDeliveredAsync(ScheduleScope scope, IReadOnlyCollection<string> occurrenceIds,
        DateTimeOffset admissionCutoff, bool dryRun = true, CancellationToken cancellationToken = default)
    {
        var ids = ScheduleDeliveryRules.ArchiveIds(scope, occurrenceIds);
        var cutoff = ScheduleOccurrenceCalculator.CanonicalUtc(admissionCutoff);
        var recoveryScope = GetRecoveryScope(scope);
        var operation = new Guid(SHA256.HashData(Encoding.UTF8.GetBytes(
            string.Create(CultureInfo.InvariantCulture, $"schedule-archive-v1\0{recoveryScope.Scope}\0{cutoff.UtcTicks}\0{string.Join("\0", ids)}")))
            .AsSpan(0, 16));

        await using var permit = dryRun ? null : await this.EnterRecoveryAsync(recoveryScope, RecoveryMutation.WorkflowWrite, operation,
            cancellationToken).ConfigureAwait(false);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        const string archive = "WITH candidates AS (SELECT id, body " + ArchiveSelection + """
            FOR UPDATE
        ), saved AS (
            INSERT INTO strategos_schedule.archived_occurrence (id, body)
            SELECT id, body FROM candidates RETURNING id
        )
        UPDATE strategos_schedule.occurrence live SET archived = true, body = '{}'::jsonb
        FROM saved WHERE live.id = saved.id RETURNING live.id
        """;
        await using var command = new NpgsqlCommand(dryRun ? "SELECT id " + ArchiveSelection : archive, connection, transaction);
        BindScope(command, scope);
        command.Parameters.AddWithValue(ids);
        Timestamp(command, cutoff);
        var matches = new List<string>(ids.Length);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                matches.Add(reader.GetString(0));
            }
        }

        if (matches.Count == 0)
        {
            await RecordNoMutationAsync(permit).ConfigureAwait(false);
        }
        else if (!dryRun)
        {
            await this.ObserveAsync(ExecutionTransaction.Resume, operation.ToString("N"), "schedule-occurrence-archive", cancellationToken)
                .ConfigureAwait(false);
            await CommitProtectedAsync(transaction, permit, cancellationToken).ConfigureAwait(false);
            DurableExecutionTelemetry.RecordScheduleArchive(matches.Count);
        }

        matches.Sort(StringComparer.Ordinal);
        return matches.AsReadOnly();
    }
}
