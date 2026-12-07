using System.Data;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;
using NpgsqlTypes;

using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow;

/// <summary>Authorizes disclosure of all tenant backlog and retained work counts in a physical pool across jobs.</summary>
public interface IRemoteTenantCountAccess
{
    /// <summary>Checks the current application's aggregate read grant for this actor, tenant, job and pool.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken);
}

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Registers the tenant census with an explicit aggregate disclosure policy.</summary>
    public static IServiceCollection AddStrategosDurableTenantCounts<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteTenantCountAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddScoped<IRemoteTenantCountAccess, TAccess>();
        services.TryAddScoped<IRemoteTenantCounts>(provider => new DurableTenantCounts(DurableWorkflowRegistration.DataSource(provider),
            provider.GetRequiredService<PostgresAllocator>(), provider.GetRequiredService<WorkflowActivationCatalog>(), provider.GetRequiredService<IRemoteTenantCountAccess>()));
        return services;
    }
}

internal sealed class DurableTenantCounts(NpgsqlDataSource dataSource, PostgresAllocator allocator, WorkflowActivationCatalog catalog, IRemoteTenantCountAccess access)
    : IRemoteTenantCounts
{
    private static readonly string ReadIntentCountsSql = $"""
        SELECT count(*) FILTER (WHERE outcome_kind IS NULL AND supervisor_waiting IS FALSE AND supervisor_retry_at IS NULL AND (lease_expires_at IS NULL OR lease_expires_at <= statement_timestamp())),
               count(*) FILTER (WHERE outcome_kind IS NULL AND supervisor_waiting IS FALSE AND supervisor_retry_at IS NULL AND lease_expires_at > statement_timestamp()),
               count(*) FILTER (WHERE outcome_kind = {(short)AllocationOutcomeKind.ReviewRequired}), count(*) FILTER (WHERE outcome_kind = {(short)AllocationOutcomeKind.Succeeded}),
               count(*) FILTER (WHERE outcome_kind = {(short)AllocationOutcomeKind.Failed}), count(*) FILTER (WHERE outcome_kind = {(short)AllocationOutcomeKind.Cancelled}),
               count(*) FILTER (WHERE outcome_kind = {(short)AllocationOutcomeKind.Superseded}),
               count(*) FILTER (WHERE outcome_kind IS NULL AND supervisor_waiting),
               count(*) FILTER (WHERE outcome_kind IS NULL AND supervisor_retry_at > statement_timestamp()),
               count(*) FILTER (WHERE outcome_kind IS NULL AND supervisor_retry_at <= statement_timestamp()),
               count(*) FILTER (WHERE outcome_kind IS NULL AND supervisor_waiting IS NULL)
        FROM strategos_allocation.intent
        WHERE pool = $1 AND tenant = $2 AND work_id IS NOT NULL AND pruned_at IS NULL
        """;

    public async ValueTask<JobTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        _ = new OperationKey(physicalPool);
        var manifest = catalog.Current.Manifest;
        if (job.Service != manifest.Service || !manifest.Workers.Any(worker => worker.Job.Name == job.Job && worker.Job.Version == job.Version) ||
            !await access.AllowsAsync(principal, job, physicalPool, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
        await using var batch = new NpgsqlBatch(connection, tx);
        batch.BatchCommands.Add(allocator.CreateTenantPendingBatchCommand(tx, physicalPool, principal.TenantId));
        var query = new NpgsqlBatchCommand(ReadIntentCountsSql);
        query.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = physicalPool });
        query.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = principal.TenantId });
        batch.BatchCommands.Add(query);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        long pending = reader.GetInt64(0);
        await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        return new(1, job, principal.TenantId, physicalPool, pending, reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2),
            reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetInt64(6), reader.GetInt64(7), reader.GetInt64(8), reader.GetInt64(9), reader.GetInt64(10));
    }
}
