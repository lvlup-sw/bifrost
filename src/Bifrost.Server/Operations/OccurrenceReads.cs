using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Services.Scheduling;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    private async Task<OperationsObservationV1> OccurrenceAsync(string tenant, string service, string id, CancellationToken token)
    {
        await using var command = this.source.CreateCommand("""
            SELECT statement_timestamp(),o.nominal_at,o.observed_at,o.scheduler,o.delivered_at,o.publisher,
                o.work_id,o.disposition,o.reason,coalesce(i.last_claim_at,a.recorded_at),
                CASE WHEN i.last_claim_at IS NULL THEN a.replica ELSE cr.replica_name END
            FROM (VALUES (1)) seed(n)
            LEFT JOIN bifrost_schedule.occurrence o ON o.tenant=$1 AND o.service=$2 AND o.id=$3
            LEFT JOIN bifrost_allocation.intent i ON i.tenant=o.tenant AND i.work_id=o.work_id
            LEFT JOIN bifrost_allocation.claim_replica cr ON cr.replica_id=i.last_claim_replica_id
            LEFT JOIN LATERAL (
                SELECT recorded_at,replica FROM bifrost_allocation.attempt_event
                WHERE tenant=o.tenant AND work_id=o.work_id AND kind=1 ORDER BY sequence DESC LIMIT 1
            ) a ON true
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(service)
            .Text(id);
        await using var row = await command.ExecuteReaderAsync(token);
        await row.ReadAsync(token);
        var at = FormatTime(row.GetDateTime(0));
        if (PgRowReader.Over(row).IsNull(1)) return new() { ObservedAt = at, Status = "Unknown" };
        return new()
        {
            ObservedAt = at, OccurrenceId = id, NominalAt = FormatTime(row.GetDateTime(1)),
            RecordedAt = PgRowReader.Over(row).IsNull(2) ? null : FormatTime(row.GetDateTime(2)),
            Scheduler = PgRowReader.Over(row).StringOrNull(3),
            AdmittedAt = PgRowReader.Over(row).IsNull(4) ? null : FormatTime(row.GetDateTime(4)),
            Publisher = PgRowReader.Over(row).StringOrNull(5),
            WorkId = PgRowReader.Over(row).IsNull(6) ? null : row.GetGuid(6).ToString("D"),
            Status = ((WorkflowOccurrenceStatus)row.GetInt16(7)).ToString(),
            Reason = PgRowReader.Over(row).StringOrNull(8),
            ClaimedAt = PgRowReader.Over(row).IsNull(9) ? null : FormatTime(row.GetDateTime(9)),
            Worker = PgRowReader.Over(row).StringOrNull(10),
        };
    }
}
