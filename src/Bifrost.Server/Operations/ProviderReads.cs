using Bifrost.Contracts.Generated;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    private async Task<OperationsObservationV1> ProviderAsync(string tenant, string provider, CancellationToken token)
    {
        await using var command = this.source.CreateCommand("""
            WITH operations AS (
                SELECT payload->>'Step' AS endpoint,holding AS held,
                       (payload->>'Ordinal')::int AS grants,
                       CASE WHEN payload->>'Phase' IN ('0','Waiting') THEN reason END AS delay,
                       retry_at AS retry
                FROM bifrost_allocation.inline_operation
                WHERE service_schema=$3 AND tenant=$1 AND resource_key=$2
            ), summary AS (
                SELECT endpoint,count(*) FILTER(WHERE held)::int AS active,sum(grants)::int AS charged,
                    count(*) FILTER(WHERE delay='operation-capacity')::int AS concurrency,
                    count(*) FILTER(WHERE delay='operation-rate')::int AS rate,
                    min(retry) FILTER(WHERE delay='operation-rate' AND retry>statement_timestamp()) AS refill
                FROM operations GROUP BY endpoint
            )
            SELECT statement_timestamp(),endpoint,active,charged,concurrency,rate,refill FROM (VALUES(1)) seed(n)
            LEFT JOIN summary ON true ORDER BY endpoint LIMIT 101
            """);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(provider);
        command.Parameters.AddWithValue(this.service);
        var targets = new List<TargetObservationV1>();
        int active = 0, concurrency = 0, rate = 0;
        DateTime? refill = null;
        await using var row = await command.ExecuteReaderAsync(token);
        await row.ReadAsync(token);
        var observed = FormatTime(row.GetDateTime(0));
        if (await row.IsDBNullAsync(1, token)) return new() { Status = "Unknown", ObservedAt = observed };
        do
        {
            if (targets.Count == 100) return new() { Status = "TooManyTargets", ObservedAt = observed };
            targets.Add(new() { Target = row.GetString(1), Disposition = "Granted", Count = row.GetInt32(3) });
            active += row.GetInt32(2);
            concurrency += row.GetInt32(4);
            rate += row.GetInt32(5);
            if (!await row.IsDBNullAsync(6, token) && (refill is null || row.GetDateTime(6) < refill)) refill = row.GetDateTime(6);
        }
        while (await row.ReadAsync(token));

        return new()
        {
            ObservedAt = observed, Status = "Known", Active = active, Pending = concurrency + rate, Blocked = concurrency + rate,
            Reason = (concurrency, rate) switch
            {
                (0, 0) => null,
                (0, _) => "Rate",
                (_, 0) => "Concurrency",
                _ => "RateAndConcurrency",
            },
            EligibleAt = refill is null ? null : FormatTime(refill.Value),
            Targets = targets,
        };
    }
}
