// =============================================================================
// <copyright file="WorkflowKernel.WakePlan.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// =============================================================================

using System.Transactions;
using Bifrost.Durable.Hosting;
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
            throw new InvalidOperationException("Schedule reconciliation requires the writable primary.");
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
            """, connection);
        slots.Parameters.AddWithValue(pools);
        slots.Parameters.AddWithValue(service);
        List<string> orphaned = [];
        await using (var reader = await slots.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                string pool = reader.GetString(0);
                if (reader.GetBoolean(1))
                {
                    throw new InvalidOperationException(
                        $"Pool '{pool}' still has direct workflow leases. Recover and drain the direct owner before switching to carriers.");
                }

                if (reader.GetBoolean(2))
                {
                    orphaned.Add(pool);
                }
            }
        }

        return orphaned;
    }

    // A carrier uses allocator intents. It cannot renew or take over a direct kernel lease.
    // The first page of claim_expired_leases_v2 releases orphaned slots before claiming
    // up to its limit. Limit zero keeps even an expired, matching lease with its owner.
    internal async Task ReleaseOrphanedSlotsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var release = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.claim_expired_leases_v2($1, $2, 0, p_service_schema => $3)", connection);
        release.Parameters.AddWithValue(this.DefaultPool);
        release.Parameters.AddWithValue(this.StepLeaseDuration);
        release.Parameters.AddWithValue(this.ServiceSchema);
        await using var call = await this.EnterFenceAsync(cancellationToken);
        await using var result = await call.ReadFunctionAsync(release, cancellationToken);
        if (await result.Reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("The cleanup page must not claim a workflow step.");
        }
    }

    // An ambient repeatable-read transaction could hide a commit that precedes the suspension ticket.
    internal static async ValueTask<WorkflowWakePlan> ReadWakePlanAsync(
        WorkflowWakeScope scope, WorkflowWakePool[] pools, string? scheduleService, CancellationToken cancellationToken)
    {
        using var independent = Transaction.Current is null
            ? null
            : new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using var query = scope.Source.CreateCommand(
            """
            SELECT CASE WHEN isfinite(observed_at) THEN observed_at END, wake_at
            FROM bifrost_server.read_wake_plan_v1($1, $2, $3, $4, $5, $6, $7, $8)
            """);
        query.Parameters.AddWithValue(scope.ServiceSchema);
        query.Parameters.AddWithValue(Array.ConvertAll(pools, static pool => pool.Name));
        query.Parameters.AddWithValue(Array.ConvertAll(pools, static pool => pool.Slots));
        query.Parameters.AddWithValue(Array.ConvertAll(pools, static pool => pool.PerTenant));
        query.Parameters.AddWithValue(scope.Queues);
        query.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)scheduleService ?? DBNull.Value });
        query.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)scope.SupervisorBudget ?? DBNull.Value });
        query.Parameters.AddWithValue(scope.CheckpointGrace ?? TimeSpan.FromSeconds(2));
        await using var row = await query.ExecuteReaderAsync(cancellationToken);
        if (!await row.ReadAsync(cancellationToken) || await row.IsDBNullAsync(0, cancellationToken)) return new WorkflowWakePlan.Unavailable("No database sample.");
        var sample = row.GetDateTime(0);
        DateTime? target = await row.IsDBNullAsync(1, cancellationToken) ? null : row.GetDateTime(1);
        if (await row.ReadAsync(cancellationToken)) return new WorkflowWakePlan.Unavailable("Conflicting database samples.");
        if (target is not { } due) return new WorkflowWakePlan.Idle(sample, scope.ServiceSchema);
        return due <= sample ? new WorkflowWakePlan.Ready(sample, scope.ServiceSchema) : new WorkflowWakePlan.Scheduled(sample, scope.ServiceSchema, due - sample);
    }
}
