using Bifrost.Contracts;
using Bifrost.Execution.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Workflow.Scheduling;

public sealed partial class PostgresWorkflowScheduleJournal
{
    /// <inheritdoc />
    public async ValueTask<ScheduleChangePage> ReadChangesAsync(ScheduleScope scope, long after, int limit, Guid? historyId = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentOutOfRangeException.ThrowIfNegative(after);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 100);
        await using var query = this.dataSource.CreateCommand("""
            WITH bounds AS (
                SELECT min(sequence) AS first, max(sequence) AS last, (array_agg(history_id))[1] AS epoch,
                    coalesce(bool_or(sequence=1 AND kind='Registered'),false) AS starts_at_registration
                FROM bifrost_schedule.calendar_change WHERE service=$1 AND tenant=$2 AND schedule_key=$3
            ), page AS (
                SELECT *, CASE WHEN ($6::uuid IS NOT NULL AND $6 IS DISTINCT FROM epoch) OR $4 > coalesce(last,0) OR $4 < first-1 THEN coalesce(first-1,0) ELSE $4 END AS start_at
                FROM bounds
            )
            SELECT p.start_at, (($6::uuid IS NOT NULL AND $6 IS DISTINCT FROM epoch) OR $4 > coalesce(p.last,0) OR $4 < coalesce(p.first-1,0) OR
                (p.first=1 AND NOT p.starts_at_registration) OR (p.first IS NULL AND EXISTS
                    (SELECT FROM bifrost_schedule.schedule WHERE service=$1 AND tenant=$2 AND schedule_key=$3))),
                e.sequence,e.kind,e.recorded_at,e.generation,e.revision,e.occurrence_id,e.work_id,e.disposition,e.missed_count,e.missed_policy,p.epoch
            FROM page p LEFT JOIN LATERAL (SELECT * FROM bifrost_schedule.calendar_change
                WHERE service=$1 AND tenant=$2 AND schedule_key=$3 AND sequence > p.start_at ORDER BY sequence LIMIT $5) e ON true
            ORDER BY e.sequence
            """);
        BindScope(query, scope);
        PgParamBuilder.For(query.Parameters)
            .BigInt(after)
            .Int(limit)
            .Uuid(historyId);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        var page = PgRowReader.Over(reader);
        long through = page.Int64(0);
        bool partial = page.BooleanOrNull(1) == true;
        var epoch = page.GuidOrNull(12);
        var items = new List<ScheduleChangeV1>();
        do
        {
            var pg = PgRowReader.Over(reader);
            if (pg.IsNull(2))
            {
                break;
            }

            var item = ReadChange(pg);
            through = item.Sequence;
            items.Add(item);
        }
        while (await reader.ReadAsync(cancellationToken));

        return new(through, partial, items.ToArray(), epoch);
    }

    private static ScheduleChangeV1 ReadChange(PgRowReader row) =>
        new(
            row.Int64(2),
            row.String(3),
            row.DateTimeOffset(4),
            row.Int64(5),
            row.Int64(6),
            row.StringOrNull(7),
            row.GuidOrNull(8)?.ToString("D"),
            row.Int16OrNull(9) is { } disposition ? ReadDisposition(disposition).ToString() : null,
            row.Int64OrNull(10),
            row.StringOrNull(11));
}
