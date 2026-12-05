using Bifrost.Contracts;
using Npgsql;
using Strategos.Execution.Scheduling;
using Strategos.Services.Scheduling;

namespace Strategos.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    /// <inheritdoc />
    public async ValueTask<ScheduleChangePage> ReadChangesAsync(ScheduleScope scope, long after, int limit, Guid? historyId = null, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(after);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 100);
        await using var query = this.dataSource.CreateCommand("""
            WITH bounds AS (
                SELECT min(sequence) AS first, max(sequence) AS last, (array_agg(history_id))[1] AS epoch,
                    coalesce(bool_or(sequence=1 AND kind='Registered'),false) AS starts_at_registration
                FROM strategos_schedule.calendar_change WHERE service=$1 AND tenant=$2 AND schedule_key=$3
            ), page AS (
                SELECT *, CASE WHEN ($6::uuid IS NOT NULL AND $6 IS DISTINCT FROM epoch) OR $4 > coalesce(last,0) OR $4 < first-1 THEN coalesce(first-1,0) ELSE $4 END AS start_at
                FROM bounds
            )
            SELECT p.start_at, (($6::uuid IS NOT NULL AND $6 IS DISTINCT FROM epoch) OR $4 > coalesce(p.last,0) OR $4 < coalesce(p.first-1,0) OR
                (p.first=1 AND NOT p.starts_at_registration) OR (p.first IS NULL AND EXISTS
                    (SELECT FROM strategos_schedule.schedule WHERE service=$1 AND tenant=$2 AND schedule_key=$3))),
                e.sequence,e.kind,e.recorded_at,e.generation,e.revision,e.occurrence_id,e.work_id,e.disposition,e.missed_count,e.missed_policy,p.epoch
            FROM page p LEFT JOIN LATERAL (SELECT * FROM strategos_schedule.calendar_change
                WHERE service=$1 AND tenant=$2 AND schedule_key=$3 AND sequence > p.start_at ORDER BY sequence LIMIT $5) e ON true
            ORDER BY e.sequence
            """);
        BindScope(query, scope);
        query.Parameters.AddWithValue(after);
        query.Parameters.AddWithValue(limit);
        query.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Uuid, (object?)historyId ?? DBNull.Value);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        long through = reader.GetInt64(0);
        bool partial = !await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) && reader.GetBoolean(1);
        var epoch = await reader.IsDBNullAsync(12, cancellationToken).ConfigureAwait(false) ? (Guid?)null : reader.GetGuid(12);
        var items = new List<ScheduleChangeV1>();
        do
        {
            if (await reader.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false)) break;
            var item = ReadChange(reader);
            through = item.Sequence;
            items.Add(item);
        }
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));

        return new(through, partial, items.ToArray(), epoch);
    }

    private static ScheduleChangeV1 ReadChange(NpgsqlDataReader row) =>
        new(row.GetInt64(2), row.GetString(3), row.GetFieldValue<DateTimeOffset>(4), row.GetInt64(5), row.GetInt64(6),
            row.IsDBNull(7) ? null : row.GetString(7), row.IsDBNull(8) ? null : row.GetGuid(8).ToString("D"),
            row.IsDBNull(9) ? null : ReadDisposition(row.GetInt16(9)).ToString(), row.IsDBNull(10) ? null : row.GetInt64(10),
            row.IsDBNull(11) ? null : row.GetString(11));
}
