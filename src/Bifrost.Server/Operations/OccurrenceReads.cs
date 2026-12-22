using Bifrost.Contracts.Generated;
using Bifrost.Services.Scheduling;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    private async Task<OperationsObservationV1> OccurrenceAsync(string tenant, string service, string id, CancellationToken token)
    {
        await using var command = this.source.CreateCommand("""
            SELECT statement_timestamp(),o.nominal_at,o.observed_at,o.scheduler,o.delivered_at,o.publisher,
                o.work_id,o.disposition,o.reason,coalesce(i.last_claim_at,a.recorded_at),
                CASE WHEN i.last_claim_at IS NULL THEN a.replica ELSE coalesce(cr.replica_name,i.last_claim_replica) END
            FROM (VALUES (1)) seed(n)
            LEFT JOIN bifrost_schedule.occurrence o ON o.tenant=$1 AND o.service=$2 AND o.id=$3
            LEFT JOIN bifrost_allocation.intent i ON i.tenant=o.tenant AND i.work_id=o.work_id
            LEFT JOIN bifrost_allocation.claim_replica cr ON cr.replica_id=i.last_claim_replica_id
            LEFT JOIN LATERAL (
                SELECT recorded_at,replica FROM bifrost_allocation.attempt_event
                WHERE tenant=o.tenant AND work_id=o.work_id AND kind=1 ORDER BY sequence DESC LIMIT 1
            ) a ON true
            """);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(service);
        command.Parameters.AddWithValue(id);
        await using var row = await command.ExecuteReaderAsync(token);
        await row.ReadAsync(token);
        var at = FormatTime(row.GetDateTime(0));
        if (await row.IsDBNullAsync(1, token)) return new() { ObservedAt = at, Status = "Unknown" };
        return new()
        {
            ObservedAt = at, OccurrenceId = id, NominalAt = FormatTime(row.GetDateTime(1)),
            RecordedAt = await row.IsDBNullAsync(2, token) ? null : FormatTime(row.GetDateTime(2)),
            Scheduler = await row.IsDBNullAsync(3, token) ? null : row.GetString(3),
            AdmittedAt = await row.IsDBNullAsync(4, token) ? null : FormatTime(row.GetDateTime(4)),
            Publisher = await row.IsDBNullAsync(5, token) ? null : row.GetString(5),
            WorkId = await row.IsDBNullAsync(6, token) ? null : row.GetGuid(6).ToString("D"),
            Status = ((WorkflowOccurrenceStatus)row.GetInt16(7)).ToString(),
            Reason = await row.IsDBNullAsync(8, token) ? null : row.GetString(8),
            ClaimedAt = await row.IsDBNullAsync(9, token) ? null : FormatTime(row.GetDateTime(9)),
            Worker = await row.IsDBNullAsync(10, token) ? null : row.GetString(10),
        };
    }
}
