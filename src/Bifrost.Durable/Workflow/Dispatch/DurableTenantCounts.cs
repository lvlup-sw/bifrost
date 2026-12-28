using System.Data;

using Bifrost.Collections;
using Bifrost.Contracts;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

/// <summary>Authorizes disclosure of all tenant backlog and retained work counts in a physical pool across jobs.</summary>
public interface IRemoteTenantCountAccess
{
    /// <summary>Checks the current application's aggregate read grant for this actor, tenant, job and pool.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken);
}

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Registers the tenant census with an explicit aggregate disclosure policy.</summary>
    public static IServiceCollection AddBifrostDurableTenantCounts<TAccess>(this IServiceCollection services)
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
        FROM bifrost_allocation.intent
        WHERE pool = $1 AND tenant = $2 AND work_id IS NOT NULL AND pruned_at IS NULL
        """;

    public async ValueTask<JobTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        _ = new OperationKey(physicalPool);
        if (job.Service != catalog.Current.Manifest.Service ||
            !catalog.Activations.Any(job, static (job, activation) => activation.Manifest.Workers.Any(job, static (job, worker) => worker.Job.Name == job.Job && worker.Job.Version == job.Version)) ||
            !await access.AllowsAsync(principal, job, physicalPool, cancellationToken))
        {
            return null;
        }

        var counts = await ReadCountsAsync(dataSource, allocator, principal.TenantId, physicalPool, cancellationToken);
        return new(1, job, principal.TenantId, physicalPool, counts[0], counts[1], counts[2], counts[3], counts[4], counts[5], counts[6],
            counts[7], counts[8], counts[9], counts[10], counts[11]);
    }

    /// <summary>Reads the pending count and the eleven intent counts of one tenant and pool in one snapshot.</summary>
    internal static async Task<long[]> ReadCountsAsync(NpgsqlDataSource dataSource, PostgresAllocator allocator, string tenant,
        string physicalPool, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        await using var batch = new NpgsqlBatch(connection, tx);
        batch.BatchCommands.Add(allocator.CreateTenantPendingBatchCommand(tx, physicalPool, tenant));
        var query = new NpgsqlBatchCommand(ReadIntentCountsSql);
        query.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = physicalPool });
        query.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
        batch.BatchCommands.Add(query);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        var counts = new long[12];
        counts[0] = reader.GetInt64(0);
        await reader.NextResultAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        for (int column = 0; column < 11; column++)
        {
            counts[column + 1] = reader.GetInt64(column);
        }

        return counts;
    }
}
