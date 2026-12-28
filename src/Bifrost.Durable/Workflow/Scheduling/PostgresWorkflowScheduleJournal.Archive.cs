using System.Globalization;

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
    private const string ArchiveSelection = """
        FROM bifrost_schedule.occurrence
        WHERE service = $1 AND tenant = $2 AND schedule_key = $3 AND id = ANY($4)
          AND disposition = 1 AND work_id IS NOT NULL AND NOT archived AND workflow_owner IS NULL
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
        var operation = Utf8Sha256.DeterministicGuid(
            string.Create(CultureInfo.InvariantCulture, $"schedule-archive-v1\0{recoveryScope.Scope}\0{cutoff.UtcTicks}\0{string.Join("\0", ids)}"));

        await using var permit = dryRun ? null : await this.EnterRecoveryAsync(recoveryScope, RecoveryMutation.WorkflowWrite, operation,
            cancellationToken);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        const string archive = "WITH candidates AS (SELECT id, body " + ArchiveSelection + """
            FOR UPDATE
        ), saved AS (
            INSERT INTO bifrost_schedule.archived_occurrence (id, body)
            SELECT id, body FROM candidates RETURNING id
        )
        UPDATE bifrost_schedule.occurrence live SET archived = true, body = '{}'::jsonb
        FROM saved WHERE live.id = saved.id RETURNING live.id
        """;
        await using var command = new NpgsqlCommand(dryRun ? "SELECT id " + ArchiveSelection : archive, connection, transaction);
        BindScope(command, scope);
        PgParamBuilder.For(command.Parameters).TextArray(ids);
        Timestamp(command, cutoff);
        var matches = new List<string>(ids.Length);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                matches.Add(reader.GetString(0));
            }
        }

        if (matches.Count == 0)
        {
            await RecordNoMutationAsync(permit);
        }
        else if (!dryRun)
        {
            await this.ObserveAsync(ExecutionTransaction.Resume, operation.ToString("N"), "schedule-occurrence-archive", cancellationToken);
            await CommitProtectedAsync(transaction, permit, cancellationToken);
            DurableExecutionTelemetry.RecordScheduleArchive(matches.Count);
        }

        matches.Sort(StringComparer.Ordinal);
        return matches.AsReadOnly();
    }
}
