// =============================================================================
// <copyright file="WorkflowKernel.Recovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    private const string RotateKernelLeaseForRetrySql = """
        UPDATE bifrost_server.workflow_run
        SET lease_id = $7,
            lease_expires_at = clock_timestamp() + $8,
            attempt = attempt + 1
        WHERE tenant = $1
          AND workflow_name = $2
          AND workflow_version = $3
          AND scope = $4
          AND active_work_id = $5
          AND lease_id = $6
          AND status = 'Running'
        RETURNING lease_expires_at
        """;

    private const string YieldKernelLeaseSql = """
        UPDATE bifrost_server.workflow_run
        SET lease_id = NULL,
            lease_expires_at = $7
        WHERE tenant = $1
          AND workflow_name = $2
          AND workflow_version = $3
          AND scope = $4
          AND active_work_id = $5
          AND lease_id = $6
          AND status = 'Running'
        """;

    internal sealed record RecoveredStep(
        AllocatedWorkGrant Grant,
        Run Run,
        int Attempt,
        int Revision,
        string? CurrentNode,
        string? EffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson);

    /// <summary>Claim one page in place. Each recovered lease retains its original slot.</summary>
    internal async Task<List<RecoveredStep>> ClaimExpiredLeasesAsync(CancellationToken cancellationToken)
    {
        var taken = new List<RecoveredStep>();
        await using (var conn = await this.DataSource.OpenConnectionAsync(cancellationToken))
        {
            await using var cmd = new NpgsqlCommand(ClaimExpiredLeasesCallSql, conn);
            cmd.Parameters.AddWithValue(this.DefaultPool);
            cmd.Parameters.AddWithValue(this.StepLeaseDuration);
            cmd.Parameters.AddWithValue(64);

            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                string tenant = reader.GetString(0);
                string workflowName = reader.GetString(1);
                int workflowVersion = reader.GetInt32(2);
                string scope = reader.GetString(3);
                Guid workId = reader.GetGuid(4);
                Guid invocationId = reader.GetGuid(5);
                DateTimeOffset takenAt = await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken);
                Guid leaseId = reader.GetGuid(7);
                DateTimeOffset expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(8, cancellationToken);
                int attempt = reader.GetInt32(9);
                string deploymentId = reader.GetString(10);
                string graphDigest = reader.GetString(11);
                long generation = reader.GetInt64(12);
                int revision = reader.GetInt32(13);
                string? currentNode = await reader.IsDBNullAsync(14, cancellationToken) ? null : reader.GetString(14);
                string? effectScope = await reader.IsDBNullAsync(15, cancellationToken) ? null : reader.GetString(15);
                string state = reader.GetString(16);
                string loops = reader.GetString(17);
                string? staged = await reader.IsDBNullAsync(18, cancellationToken) ? null : reader.GetString(18);

                var grant = new AllocatedWorkGrant(
                    tenant,
                    invocationId,
                    workId,
                    takenAt,
                    new AllocationLease(workId, leaseId, expiresAt, this.SerializeCarrierStubPayload(workflowName, workflowVersion)))
                {
                    KernelLease = true,
                };
                taken.Add(new RecoveredStep(
                    grant,
                    new Run(workflowName, workflowVersion, scope, deploymentId, graphDigest, generation),
                    attempt,
                    revision,
                    currentNode,
                    effectScope,
                    state,
                    loops,
                    staged));
            }
        }

        return taken;
    }

    /// <summary>Gives back the pool place of a kernel lease; false when the run has no slot row or another lease holds it.</summary>
    internal async ValueTask<bool> ReleaseKernelSlotAsync(string tenant, Guid workId, Guid leaseId)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(CancellationToken.None);
        await using var cmd = new NpgsqlCommand(ReleaseSlotCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, TypedValue = [tenant] });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [workId] });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid, TypedValue = [leaseId] });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = false });
        return await cmd.ExecuteScalarAsync(CancellationToken.None) is int released && released > 0;
    }

    internal async ValueTask<AllocationLease?> TryRotateKernelLeaseForRetryAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        CancellationToken cancellationToken)
    {
        Guid nextLeaseId = Guid.CreateVersion7();
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(RotateKernelLeaseForRetrySql, conn);
        cmd.Parameters.AddWithValue(grant.Tenant);
        cmd.Parameters.AddWithValue(run.WorkflowName);
        cmd.Parameters.AddWithValue(run.WorkflowVersion);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(grant.WorkId);
        cmd.Parameters.AddWithValue(lease.LeaseId);
        cmd.Parameters.AddWithValue(nextLeaseId);
        cmd.Parameters.AddWithValue(this.StepLeaseDuration);
        return await cmd.ExecuteScalarAsync(cancellationToken) switch
        {
            DateTimeOffset expiresAt => new AllocationLease(grant.WorkId, nextLeaseId, expiresAt, lease.Payload),
            DateTime expiresAt => new AllocationLease(
                grant.WorkId,
                nextLeaseId,
                new DateTimeOffset(DateTime.SpecifyKind(expiresAt, DateTimeKind.Utc)),
                lease.Payload),
            _ => null,
        };
    }

    /// <summary>Marks a kernel lease as yielded: no holder, and the sweeper takes the run at <paramref name="recheckAt"/>.</summary>
    internal async ValueTask<bool> TryYieldKernelLeaseAsync(
        AllocatedWorkGrant grant,
        AllocationLease lease,
        Run run,
        DateTimeOffset recheckAt,
        CancellationToken cancellationToken)
    {
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(YieldKernelLeaseSql, conn);
        cmd.Parameters.AddWithValue(grant.Tenant);
        cmd.Parameters.AddWithValue(run.WorkflowName);
        cmd.Parameters.AddWithValue(run.WorkflowVersion);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(grant.WorkId);
        cmd.Parameters.AddWithValue(lease.LeaseId);
        cmd.Parameters.AddWithValue(recheckAt);
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }
}
