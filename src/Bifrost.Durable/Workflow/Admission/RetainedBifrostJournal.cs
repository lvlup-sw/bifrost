using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

/// <summary>Separately authorizes event history and audit evidence for an exact archived work item.</summary>
public interface IRetainedBifrostJournalAccess
{
    /// <summary>Checks the current actor and tenant against the configured source schema, pool, work and requested audit capability.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, RetainedBifrostWork work,
        bool actionAudit, CancellationToken cancellationToken);

    /// <summary>Grants the complete summary census of the exact source, tenant, pool, time window and filters.</summary>
    ValueTask<bool> AllowsDiscoveryAsync(RemoteJobPrincipal principal, ArchivedWorkSearchV1 filter, CancellationToken cancellationToken) =>
        ValueTask.FromResult(false);
}

/// <summary>Registers an authorized reader of the application's read-only Bifrost source.</summary>
public static class RetainedBifrostJournalRegistration
{
    /// <summary>Binds each scope to the host-selected archive source and its current access policy.</summary>
    public static IServiceCollection AddBifrostRetainedBifrostJournal<TAccess>(this IServiceCollection services,
        NpgsqlDataSource source, string sourceSchema) where TAccess : class, IRetainedBifrostJournalAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddScoped<TAccess>();
        services.AddScoped(ServiceFactory.Bind((source, sourceSchema), static (provider, state) => new RetainedBifrostJournal(state.source, state.sourceSchema, provider.GetRequiredService<TAccess>())));
        services.AddScoped<IRetainedBifrostJournal>(provider => provider.GetRequiredService<RetainedBifrostJournal>());
        return services.AddScoped<IRetainedBifrostDiscovery>(provider => provider.GetRequiredService<RetainedBifrostJournal>());
    }
}

/// <summary>Reads original Bifrost inbox or portable event revisions and committed actions from a host-bound source.</summary>
public sealed partial class RetainedBifrostJournal : IRetainedBifrostJournal, IRetainedBifrostDiscovery
{
    private readonly NpgsqlDataSource source;
    private readonly string schema;
    private readonly IRetainedBifrostJournalAccess access;

    /// <summary>Binds the original read-only data source and its tenant-aware operator policy.</summary>
    public RetainedBifrostJournal(NpgsqlDataSource source, string sourceSchema, IRetainedBifrostJournalAccess access)
    {
        ArgumentNullException.ThrowIfNull(sourceSchema);

        this.source = source ?? throw new ArgumentNullException(nameof(source));
        this.access = access ?? throw new ArgumentNullException(nameof(access));
        const string prefix = "bifrost_v3_";
        if (sourceSchema != "bifrost_durable" && (sourceSchema is not { Length: > 11 and <= 63 } ||
            !sourceSchema.StartsWith(prefix, StringComparison.Ordinal) ||
            sourceSchema.AsSpan(prefix.Length).ContainsAnyExcept("abcdefghijklmnopqrstuvwxyz0123456789_")))
        {
            throw new ArgumentException("Expected the original inbox schema or a portable runtime schema.", nameof(sourceSchema));
        }

        this.schema = sourceSchema;
    }

    /// <summary>Reads committed revisions strictly after the supplied revision in original order.</summary>
    public async ValueTask<ArchivedWorkHistoryV1?> ReadHistoryAsync(RemoteJobPrincipal principal, RetainedBifrostWork work,
        long afterRevision = 0, int limit = 100, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(afterRevision);
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(limit, 200);
        if (!await this.AllowsAsync(principal, work, false, cancellationToken))
        {
            return null;
        }

        var portable = this.schema != "bifrost_durable";
        bool includeAudit = portable && await this.AllowsAsync(principal, work, true, cancellationToken);
        const string External = ", e.failure_count, e.wait_count, e.wait_reason, e.next_eligible_at, e.external_deadline, e.dependency_permit_held, e.external_stop_actor, e.external_stop_evidence";
        const string Projection = """
            SELECT w.revision, w.history_expired, e.revision, e.kind, e.recorded_at, e.attempts, e.previous_state,
                e.state, e.action_id, e.failure_code
            """;
        var schema = PgIdentifier.Quote(this.schema);
        await using var query = this.source.CreateCommand((portable ? Projection + External : Projection) + " " + $"""
            FROM {schema}.work AS w
            LEFT JOIN LATERAL (
                SELECT * FROM {schema}.work_event
                WHERE work_id = w.work_id AND revision > $4 ORDER BY revision LIMIT $5
            ) AS e ON true
            WHERE w.pool COLLATE pg_catalog."C" = $1 AND w.tenant COLLATE pg_catalog."C" = $2 AND w.work_id = $3
            ORDER BY e.revision
            """);
        Bind(query, principal, work);
        PgParamBuilder.For(query.Parameters)
            .BigInt(afterRevision)
            .Int(limit);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

#if NET11_0_OR_GREATER
        List<ArchivedWorkEventV1> events = [with(capacity: Math.Min(limit, 256))];
#else
        var events = new List<ArchivedWorkEventV1>(Math.Min(limit, 256));
#endif
        var revision = reader.GetInt64(0);
        var expired = reader.GetBoolean(1);
        do
        {
            if (PgRowReader.Over(reader).IsNull(2))
            {
                continue;
            }

            var externalEvidence = portable ? new ArchivedWorkWaitV1(reader.GetInt32(10), reader.GetInt64(11),
                reader.GetBoolean(15), Text(reader, 12), Optional<DateTimeOffset>(reader, 13), Optional<DateTimeOffset>(reader, 14),
                includeAudit ? Text(reader, 16) : null, includeAudit ? Text(reader, 17) : null) : null;
            events.Add(new(reader.GetInt64(2), reader.GetInt32(3), await reader.GetFieldValueAsync<DateTimeOffset>(4, cancellationToken),
                reader.GetInt32(5), reader.GetInt32(7), Optional<int>(reader, 6), Optional<Guid>(reader, 8)?.ToString("D"),
                Text(reader, 9), externalEvidence));
        }
        while (await reader.ReadAsync(cancellationToken));

        return new(1, this.schema, principal.TenantId, work.Pool, work.WorkId.ToString("D"), revision, expired, [.. events],
            "The original journal does not establish a pinned native executable, effect plan and replay horizon. A replacement requires the verified native work receipt.");
    }

    /// <summary>Reads the exact scope and original committed receipt for an operator action.</summary>
    public async ValueTask<ArchivedWorkActionV1?> ReadActionAsync(RemoteJobPrincipal principal, RetainedBifrostWork work,
        Guid actionId, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(actionId, Guid.Empty);
        if (!await this.AllowsAsync(principal, work, true, cancellationToken))
        {
            return null;
        }

        await using var query = this.source.CreateCommand($"""
            SELECT action_id, kind, actor, reason, evidence, expected_revision, disposition, resulting_revision, state, child_work_id
            FROM {PgIdentifier.Quote(this.schema)}.work_action
            WHERE pool COLLATE pg_catalog."C" = $1 AND tenant COLLATE pg_catalog."C" = $2 AND work_id = $3 AND action_id = $4
            """);
        Bind(query, principal, work);
        PgParamBuilder.For(query.Parameters).Uuid(actionId);
        await using var reader = await query.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? new(1, this.schema, principal.TenantId, work.Pool, work.WorkId.ToString("D"), reader.GetGuid(0).ToString("D"),
                reader.GetInt32(1), reader.GetString(2), reader.GetString(3), reader.GetInt64(7), reader.GetInt32(8),
                Text(reader, 4), Optional<long>(reader, 5), Optional<int>(reader, 6), Optional<Guid>(reader, 9)?.ToString("D"))
            : null;
    }

    private static T? Optional<T>(NpgsqlDataReader reader, int index) where T : struct =>
        PgRowReader.Over(reader).IsNull(index) ? null : reader.GetFieldValue<T>(index);

    private static string? Text(NpgsqlDataReader reader, int index) =>
        PgRowReader.Over(reader).StringOrNull(index);

    private static void Bind(NpgsqlCommand query, RemoteJobPrincipal principal, RetainedBifrostWork work)
    {
        PgParamBuilder.For(query.Parameters)
            .Text(work.Pool)
            .Text(principal.TenantId)
            .Uuid(work.WorkId);
    }

    private ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, RetainedBifrostWork work, bool audit, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(work);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.TenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(work.Pool);
        ArgumentOutOfRangeException.ThrowIfEqual(work.WorkId, Guid.Empty);
        return this.schema == work.SourceSchema ? this.access.AllowsAsync(principal, work, audit, cancellationToken) : ValueTask.FromResult(false);
    }
}
