using Npgsql;
using NpgsqlTypes;

namespace Strategos.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    private const string HotDeliveries = """
        FROM strategos_schedule.occurrence
        WHERE service = $1 AND tenant = $2 AND schedule_key = $3
          AND disposition = 1 AND work_id IS NOT NULL AND delivered_at IS NOT NULL AND NOT archived

        """;

    private const string RetentionSelection = "WITH newest AS (SELECT delivered_at, id " + HotDeliveries + """
          AND NOT is_manual ORDER BY delivered_at DESC, id DESC OFFSET $4 LIMIT 1
        ), automatic AS (
          SELECT id, delivered_at
        """ + "\n" + HotDeliveries + """
          AND NOT is_manual AND deadline <= statement_timestamp()
          AND (delivered_at, id) <= (SELECT delivered_at, id FROM newest)
          ORDER BY delivered_at, id LIMIT $6
        ), manual AS (
          SELECT id, delivered_at
        """ + "\n" + HotDeliveries + """
          AND is_manual AND deadline <= statement_timestamp()
          AND delivered_at <= CASE WHEN $5 <= statement_timestamp() - timestamptz '0001-01-01 UTC'
              THEN statement_timestamp() - $5 ELSE '-infinity'::timestamptz END
          ORDER BY delivered_at, id LIMIT $6
        )
        SELECT id, statement_timestamp() FROM (
          SELECT id, delivered_at FROM automatic
          UNION ALL
          SELECT id, delivered_at FROM manual
        ) AS eligible ORDER BY delivered_at, id LIMIT $6
        """;

    internal async Task SweepRetentionAsync(PostgresScheduleRetentionPolicy policy, int batchSize, CancellationToken cancellationToken)
    {
        if (!this.RecoveryEnabled)
        {
            throw new InvalidOperationException("The schedule retention sweep requires an independent recovery session.");
        }

        var ids = new List<string>(batchSize);
        DateTimeOffset cutoff = default;
        await using (var command = this.dataSource.CreateCommand(RetentionSelection))
        {
            BindScope(command, policy.Scope);
            command.Parameters.AddWithValue(policy.AutomaticHistoryLimit);
            command.Parameters.AddWithValue(NpgsqlDbType.Interval, policy.ManualReceiptRetention);
            command.Parameters.AddWithValue(batchSize);
            await using var rows = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await rows.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                ids.Add(rows.GetString(0));
                cutoff = ReadUtc(rows, 1);
            }
        }

        if (ids.Count != 0)
        {
            await this.ArchiveDeliveredAsync(policy.Scope, ids, cutoff, dryRun: false, cancellationToken).ConfigureAwait(false);
        }
    }
}
