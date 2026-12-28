using Bifrost.Contracts;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

public sealed partial class RetainedBifrostJournal
{
    /// <inheritdoc />
    public async ValueTask<ArchivedWorkDiscoveryPage?> SearchAsync(RemoteJobPrincipal principal, ArchivedWorkSearchV1 filter,
        ArchivedWorkPosition? after = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(filter);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.TenantId);
        if (!ArchivedWorkDiscovery.IsValid(filter) || filter.Cursor is not null)
        {
            throw new ArgumentException("Supply a bounded original pool query and a separate in-process continuation.", nameof(filter));
        }

        if (filter.SourceSchema != this.schema || principal.TenantId != filter.Tenant ||
            (after is not null && (after.Principal != principal || after.Filter != filter)) ||
            !await this.access.AllowsDiscoveryAsync(principal, filter, cancellationToken))
        {
            return null;
        }

        await using var query = this.source.CreateCommand($"""
            SELECT work_id, accepted_at, work_class, state, revision, job_type
            FROM {PgIdentifier.Quote(this.schema)}.work
            WHERE pool COLLATE pg_catalog."C" = $1 AND tenant COLLATE pg_catalog."C" = $2 AND accepted_at >= $3 AND ($11 OR accepted_at > $3)
                AND (accepted_at < $4 OR ($12 AND accepted_at = $4))
                AND ($5 IS NULL OR state = $5) AND ($6 IS NULL OR work_class = $6)
                AND ($7 IS NULL OR job_type COLLATE pg_catalog."C" = $7)
                AND ($8 IS NULL OR (accepted_at, work_id) < ($8, $9))
            ORDER BY accepted_at DESC, work_id DESC LIMIT $10
            """);
        PgParamBuilder.For(query.Parameters)
            .Text(filter.Pool)
            .Text(principal.TenantId)
            .TimestampTz(filter.AcceptedFrom)
            .TimestampTz(filter.AcceptedBefore);
        query.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)filter.State ?? DBNull.Value });
        query.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)filter.WorkClass ?? DBNull.Value });
        query.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)filter.JobType ?? DBNull.Value });
        query.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = (object?)after?.AcceptedAt ?? DBNull.Value });
        query.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = (object?)after?.WorkId ?? DBNull.Value });
        PgParamBuilder.For(query.Parameters)
            .BigInt(filter.Limit + 1)
            .Bool(filter.AcceptedFrom.UtcTicks % TimeSpan.TicksPerMicrosecond == 0)
            .Bool(filter.AcceptedBefore.UtcTicks % TimeSpan.TicksPerMicrosecond != 0);
#if NET11_0_OR_GREATER
        List<ArchivedWorkSummaryV1> items = [with(capacity: (int)Math.Min(filter.Limit, 256))];
#else
        var items = new List<ArchivedWorkSummaryV1>((int)Math.Min(filter.Limit, 256));
#endif
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (items.Count == filter.Limit)
            {
                var last = items[^1];
                return new([.. items], new(principal, filter, last.AcceptedAt, Guid.ParseExact(last.WorkId, "D")));
            }

            items.Add(new(reader.GetGuid(0).ToString("D"), await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken),
                reader.GetInt32(2), reader.GetInt32(3), reader.GetInt64(4), Text(reader, 5)));
        }

        return new([.. items], null);
    }
}
