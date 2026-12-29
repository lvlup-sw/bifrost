// =============================================================================
// <copyright file="WorkflowKernel.WakePlan.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// =============================================================================

using System.Transactions;
using Bifrost.Durable.Hosting;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    internal static async ValueTask<DateTimeOffset> ReadPrimaryTimeAsync(NpgsqlDataSource source, CancellationToken cancellationToken)
    {
        await using var command = source.CreateCommand("SELECT clock_timestamp() WHERE NOT pg_is_in_recovery()");
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("Schedule reconciliation requires the writable primary.");
        }

        return await reader.GetFieldValueAsync<DateTimeOffset>(0, cancellationToken);
    }

    internal static async Task<List<string>> CheckCarrierSlotsAsync(
        NpgsqlConnection connection, string[] pools, string service, CancellationToken cancellationToken)
    {
        await using var slots = new NpgsqlCommand(
            """
            SELECT s.pool, bool_or(r.service_schema = $2) IS TRUE AS previous_owner,
                   bool_or(r.active_work_id IS NULL) AS lost_release
            FROM bifrost_server.workflow_slot s
            LEFT JOIN bifrost_server.workflow_run r
              ON (r.tenant,r.workflow_name,r.workflow_version,r.scope,r.active_work_id) =
                 (s.tenant,s.workflow_name,s.workflow_version,s.scope,s.work_id)
             AND r.status = 'Running' AND r.lease_expires_at IS NOT NULL
            WHERE s.pool = ANY($1)
            GROUP BY s.pool
            """,
            connection);
        PgParamBuilder.For(slots.Parameters)
            .TextArray(pools)
            .Text(service);
        List<string> orphaned = [];
        await using var reader = await slots.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            string pool = row.String(0);
            if (row.Boolean(1))
            {
                throw new InvalidOperationException(
                    $"Pool '{pool}' still has direct workflow leases. Recover and drain the direct owner before switching to carriers.");
            }

            if (row.Boolean(2))
            {
                orphaned.Add(pool);
            }
        }

        return orphaned;
    }

    /// <summary>
    /// Releases orphaned direct workflow slots before carrier execution begins.
    /// A carrier uses allocator intents and cannot renew or take over a direct kernel lease.
    /// The first page of <c>claim_expired_leases_v2</c> releases orphaned slots before claiming up to its limit;
    /// limit zero keeps even an expired, matching lease with its owner.
    /// </summary>
    internal async Task ReleaseOrphanedSlotsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var release = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.claim_expired_leases_v2($1, $2, 0, p_service_schema => $3)", connection);
        PgParamBuilder.For(release.Parameters)
            .Text(this.DefaultPool)
            .Interval(this.StepLeaseDuration)
            .Text(this.ServiceSchema);
        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var result = await call.ReadFunctionAsync(release, cancellationToken);
        if (await result.Reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("The cleanup page must not claim a workflow step.");
        }
    }

    /// <summary>
    /// Reads the next wake plan in a suppressed transaction scope so an ambient repeatable-read transaction
    /// cannot hide a commit that precedes the suspension ticket.
    /// </summary>
    internal static async ValueTask<WorkflowWakePlan> ReadWakePlanAsync(
        WorkflowWakeScope scope, WorkflowWakePool[] pools, string? scheduleService, CancellationToken cancellationToken)
    {
        using var independent = Transaction.Current is null
            ? null
            : new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        using var poolNames = PooledUnnestColumn<string>.Rent(pools.Length);
        using var poolSlots = PooledUnnestColumn<int>.Rent(pools.Length);
        using var poolPerTenants = PooledUnnestColumn<int>.Rent(pools.Length);
        for (int i = 0; i < pools.Length; i++)
        {
            poolNames[i] = pools[i].Name;
            poolSlots[i] = pools[i].Slots;
            poolPerTenants[i] = pools[i].PerTenant;
        }

        await using var query = scope.Source.CreateCommand(
            """
            SELECT CASE WHEN isfinite(observed_at) THEN observed_at END, wake_at
            FROM bifrost_server.read_wake_plan_v1($1, $2, $3, $4, $5, $6, $7, $8)
            """);
        PgParamBuilder.For(query.Parameters)
            .Text(scope.ServiceSchema)
            .Array(NpgsqlDbType.Text, poolNames)
            .Array(NpgsqlDbType.Integer, poolSlots)
            .Array(NpgsqlDbType.Integer, poolPerTenants)
            .TextArray(scope.Queues)
            .Text(scheduleService)
            .Text(scope.SupervisorBudget)
            .Interval(scope.CheckpointGrace ?? TimeSpan.FromSeconds(2));
        await using var row = await query.ExecuteReaderAsync(cancellationToken);
        if (!await row.ReadAsync(cancellationToken))
        {
            return new WorkflowWakePlan.Unavailable("No database sample.");
        }

        var cols = PgRowReader.Over(row);
        if (cols.IsNull(0))
        {
            return new WorkflowWakePlan.Unavailable("No database sample.");
        }

        DateTime sample = row.GetDateTime(0);
        DateTime? target = cols.IsNull(1) ? null : row.GetDateTime(1);
        if (await row.ReadAsync(cancellationToken))
        {
            return new WorkflowWakePlan.Unavailable("Conflicting database samples.");
        }

        if (target is not { } due)
        {
            return new WorkflowWakePlan.Idle(sample, scope.ServiceSchema);
        }

        return due <= sample
            ? new WorkflowWakePlan.Ready(sample, scope.ServiceSchema)
            : new WorkflowWakePlan.Scheduled(sample, scope.ServiceSchema, due - sample);
    }
}
