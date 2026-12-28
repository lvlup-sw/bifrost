using System.Globalization;

using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

public sealed partial class OperationsStore
{
    private readonly IReadOnlyDictionary<string, NpgsqlDataSource>? publishers;

    /// <summary>Configures an explicit tenant-to-publisher store map for outbox observations.</summary>
    public OperationsStore(NpgsqlDataSource source, string documentSchema, ReadOnlyMemory<byte> cursorKey,
        IReadOnlyDictionary<string, NpgsqlDataSource> publisherStores) : this(source, documentSchema, cursorKey)
    {
        ArgumentNullException.ThrowIfNull(publisherStores);
        this.publishers = new Dictionary<string, NpgsqlDataSource>(publisherStores, StringComparer.Ordinal);
    }

    internal async Task<OperationsObservationV1> ObserveAsync(string tenant, OperationsQueryV1 query, CancellationToken token)
    {
        if (new[] { query.Pool, query.Key, query.Service, query.Id }.Any(x => x is not null && !ValidText(x, 256)))
        {
            throw new ArgumentException("Invalid operations selector.", nameof(query));
        }

        return query.View switch
        {
            "Event" when query.Id is not null => await this.EventAsync(tenant, query.Id, token),
            "Provider" when query.Key is not null => await this.ProviderAsync(tenant, query.Key, token),
            "CapacitySample" when query.Pool is not null => await this.SampleAsync(tenant, query.Pool, query.Key, token),
            "Capacity" when query.Pool is not null => await this.CapacityAsync(tenant, query.Pool, query.Key, token),
            "Occurrence" when query.Id is not null && query.Service is not null => await this.OccurrenceAsync(tenant, query.Service, query.Id, token),
            "Operation" when Guid.TryParse(query.Id, out var invocation) => await this.OperationAsync(tenant, invocation, token),
            "Outbox" => await this.OutboxAsync(tenant, token),
            "FleetTenant" when query.Key is not null => await this.OutboxAsync(query.Key, token),
            "Fleet" => await this.OutboxAsync(null, token),
            _ => throw new ArgumentException("Unsupported operations query.", nameof(query)),
        };
    }

    private async Task<OperationsObservationV1> OperationAsync(string tenant, Guid invocation, CancellationToken token)
    {
        await using var command = this.source.CreateCommand("""
            SELECT statement_timestamp(), i.work_id, i.admitted_at, i.revision,
                CASE WHEN i.invocation_id IS NULL THEN 'Unknown'
                     WHEN i.pruned_at IS NOT NULL THEN 'Expired'
                     WHEN i.outcome_kind IS NOT NULL THEN CASE i.outcome_kind
                       WHEN 1 THEN 'Succeeded' WHEN 2 THEN 'Failed' WHEN 3 THEN 'Cancelled'
                       WHEN 4 THEN 'ReviewRequired' WHEN 5 THEN 'Superseded' ELSE 'Unknown' END
                     WHEN i.work_id IS NULL AND i.deadline <= statement_timestamp() THEN 'Expired'
                     WHEN i.lease_expires_at > statement_timestamp() THEN 'Running'
                     ELSE 'Pending' END
            FROM (VALUES (1)) seed(n)
            LEFT JOIN bifrost_allocation.intent i ON i.tenant=$1 AND i.invocation_id=$2
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Uuid(invocation);
        await using var row = await command.ExecuteReaderAsync(token);
        await row.ReadAsync(token);
        return new()
        {
            ObservedAt = FormatTime(row.GetDateTime(0)), Status = row.GetString(4),
            WorkId = PgRowReader.Over(row).IsNull(1) ? null : row.GetGuid(1).ToString("D"),
            AdmittedAt = PgRowReader.Over(row).IsNull(2) ? null : FormatTime(row.GetDateTime(2)),
            Revision = PgRowReader.Over(row).IsNull(3) ? null : row.GetInt64(3).ToString(CultureInfo.InvariantCulture),
        };
    }

    private async Task<OperationsObservationV1> CapacityAsync(string tenant, string pool, string? key, CancellationToken token)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.source, token);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, token);
        await using var command = new NpgsqlCommand("""
            WITH items AS (
                SELECT i.work_id,i.admitted_at,coalesce(i.lease_expires_at>transaction_timestamp(),false) running,
                    greatest(i.external_recheck_at,i.supervisor_retry_at,
                        CASE WHEN i.ever_leased IS NOT TRUE THEN i.first_grant_after END) ready,
                    coalesce(i.admitted_at,to_timestamp(p.virtual_time/1000000.0)) entered
                FROM bifrost_allocation.intent i
                JOIN bifrost_allocation.generation g USING (tenant,scope,generation)
                LEFT JOIN bifrost_allocation.workflow_pending p USING (tenant,invocation_id)
                WHERE i.tenant=$1 AND i.pool=$2 AND ($3::text IS NULL OR i.fairness_key=$3)
                  AND i.pruned_at IS NULL AND i.outcome_kind IS NULL
                  AND (i.work_id IS NOT NULL OR (p.invocation_id IS NOT NULL AND i.deadline>transaction_timestamp()))
            )
            SELECT transaction_timestamp(),count(*) FILTER (WHERE running)::int,count(*) FILTER (WHERE NOT running)::int,
                count(*) FILTER (WHERE NOT running AND (work_id IS NULL OR ready>transaction_timestamp()))::int,
                min(entered) FILTER (WHERE NOT running), min(ready) FILTER (WHERE NOT running AND ready>transaction_timestamp()),
                EXISTS(SELECT 1 FROM bifrost_allocation.intent WHERE tenant=$1 AND pool=$2 AND ($3 IS NULL OR fairness_key=$3))
            FROM items
            """, connection, tx);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(pool)
            .Text(key);
        OperationsObservationV1 observed;
        await using (var row = await command.ExecuteReaderAsync(token))
        {
            await row.ReadAsync(token);
            var at = FormatTime(row.GetDateTime(0));
            if (!row.GetBoolean(6)) return new() { ObservedAt = at, Status = "Unknown" };
            observed = new()
            {
                ObservedAt = at, Status = "Known", Active = row.GetInt32(1), Pending = row.GetInt32(2), Blocked = row.GetInt32(3),
                OldestPendingAt = PgRowReader.Over(row).IsNull(4) ? null : FormatTime(row.GetDateTime(4)),
                EligibleAt = PgRowReader.Over(row).IsNull(5) ? null : FormatTime(row.GetDateTime(5)),
            };
        }

        var policy = await PostgresAllocator.ReadCapacityAsync(tx, pool, tenant, key, token);
        await FencedCommit.CommitOnceAsync(tx, token);
        var blocked = Math.Max(observed.Blocked!.Value, checked((int)(policy?.Blocked ?? 0)));
        return observed with
        {
            Revision = policy?.Revision.ToString(CultureInfo.InvariantCulture), Blocked = blocked,
            Reason = blocked == 0 ? null : observed.EligibleAt is null ? "Concurrency" : "Deferred",
        };
    }

    private async Task<OperationsObservationV1> OutboxAsync(string? tenant, CancellationToken token)
    {
        var stores = this.publishers ?? new Dictionary<string, NpgsqlDataSource>();
        DateTimeOffset? observed = null;
        DateTimeOffset? oldest = null;
        int pending = 0, active = 0, quarantined = 0, drained = 0;
        foreach (var (name, database) in stores)
        {
            if (tenant is not null && tenant != name) continue;
            await using var command = database.CreateCommand("""
                SELECT statement_timestamp(),min(created_at) FILTER(WHERE state='pending'),
                    count(*) FILTER(WHERE state='pending')::int,count(*) FILTER(WHERE state='inflight')::int,
                    count(*) FILTER(WHERE state='quarantined')::int,count(*) FILTER(WHERE state='delivered')::int
                FROM bifrost_producer.delivery WHERE tenant=$1
                """);
            PgParamBuilder.For(command.Parameters).Text(name);
            await using var row = await command.ExecuteReaderAsync(token);
            await row.ReadAsync(token);
            var clock = row.GetDateTime(0);
            if (observed is null || clock < observed) observed = clock;
            if (!PgRowReader.Over(row).IsNull(1) && (oldest is null || row.GetDateTime(1) < oldest)) oldest = row.GetDateTime(1);
            checked
            {
                pending += row.GetInt32(2);
                active += row.GetInt32(3);
                quarantined += row.GetInt32(4);
                drained += row.GetInt32(5);
            }
        }

        if (observed is null) return new() { Status = "Unknown", ObservedAt = FormatTime(DateTimeOffset.UtcNow) };
        return new()
        {
            Status = "Known", ObservedAt = FormatTime(observed.Value), Pending = pending, Active = active, Drained = drained,
            Quarantined = quarantined, OldestPendingAt = oldest.HasValue ? FormatTime(oldest.Value) : null,
        };
    }
}
