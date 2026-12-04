using System.Text.Json;
using Bifrost.Contracts;
using Npgsql;
using NpgsqlTypes;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal : IWorkflowScheduleDiscovery
{
    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ScheduleDescriptorV1>> DiscoverAsync(string service, string tenant, string? name,
        string? afterKey, int limit, CancellationToken cancellationToken = default)
    {
        ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, afterKey, limit);
        if (name is not null) ScheduleDeliveryRules.ValidateSchedulePage(service, tenant, name, 1);
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        return await this.DiscoverCoreAsync(connection, null, service, tenant, name, afterKey, limit, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<IReadOnlyList<ScheduleDescriptorV1>> DiscoverCoreAsync(NpgsqlConnection connection,
        NpgsqlTransaction? transaction, string service, string tenant, string? name, string? afterKey, int limit, CancellationToken cancellationToken)
    {
        // One statement snapshots both registration and checkpoints, including receipts moved to the archive.
        await using var query = new NpgsqlCommand("""
            WITH page AS MATERIALIZED (
                SELECT * FROM strategos_schedule.schedule
                WHERE service = $1 AND tenant = $2 AND ($3 IS NULL OR schedule_key = $3)
                  AND ($4 IS NULL OR schedule_key COLLATE "C" > $4)
                  AND COALESCE((body->>'Lifecycle')::integer, 0) <> $5
                ORDER BY schedule_key COLLATE "C" LIMIT $6
            )
            SELECT p.body, checkpoint.last_fire, checkpoint.next_fire
            FROM page p CROSS JOIN LATERAL (
                WITH fires AS MATERIALIZED (
                    SELECT COALESCE(((CASE WHEN o.archived THEN a.body ELSE o.body END)->>'JitteredDueAt')::timestamptz, o.nominal_at) AS due,
                           o.disposition, o.is_manual
                    FROM strategos_schedule.occurrence o LEFT JOIN strategos_schedule.archived_occurrence a ON a.id = o.id
                    WHERE o.service = p.service AND o.tenant = p.tenant AND o.schedule_key = p.schedule_key AND o.generation = p.generation
                ), bounds AS (
                    SELECT min(due) FILTER (WHERE disposition <> 1) AS blocked,
                           min(due) FILTER (WHERE disposition <> 1 AND NOT is_manual) AS next_fire FROM fires
                )
                SELECT (SELECT max(due) FROM fires WHERE disposition = 1 AND (blocked IS NULL OR due < blocked)) AS last_fire,
                       next_fire FROM bounds
            ) checkpoint ORDER BY p.schedule_key COLLATE "C"
            """, connection, transaction);
        query.Parameters.AddWithValue(service);
        query.Parameters.AddWithValue(tenant);
        query.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)name ?? DBNull.Value);
        query.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)afterKey ?? DBNull.Value);
        query.Parameters.AddWithValue((int)ScheduleLifecycle.Removed);
        query.Parameters.AddWithValue(limit);
        await using var row = await query.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var results = new List<ScheduleDescriptorV1>();
        while (await row.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var state = JsonSerializer.Deserialize(row.GetString(0), ScheduleJsonContext.Default.WorkflowScheduleState)!;
            results.Add(WorkflowScheduleDescriptor.Create(state, ReadOptionalUtc(row, 1), ReadOptionalUtc(row, 2), cadences));
        }

        return results;
    }

    private static DateTimeOffset? ReadOptionalUtc(NpgsqlDataReader row, int index) =>
        row.IsDBNull(index) ? null : ReadUtc(row, index);
}
