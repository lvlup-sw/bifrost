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
        string? StagedJson,
        string? RunOriginJson = null);

    /// <summary>Claims expired or due kernel leases across every registered kernel pool using keyset paging.</summary>
    internal async Task<List<RecoveredStep>> ClaimExpiredLeasesAsync(
        CancellationToken cancellationToken,
        int pageSize = 64,
        int? maxTotal = null,
        Action<RecoveredStep>? onClaimed = null)
    {
        int effectivePageSize = Math.Max(1, pageSize);
        int remaining = maxTotal ?? int.MaxValue;
        var taken = new List<RecoveredStep>();
        var pools = this.GetRegisteredPools();

        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        for (int p = 0; p < pools.Count && remaining > 0; p++)
        {
            string pool = pools[p];
            string? afterTenant = null;
            string? afterWfName = null;
            int? afterWfVer = null;
            string? afterScope = null;

            while (remaining > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                int limit = Math.Min(effectivePageSize, remaining);
                await using var cmd = new NpgsqlCommand(ClaimExpiredLeasesCallSql, conn);
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pool });
                cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
                cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = limit });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterTenant ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterWfName ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = afterWfVer is { } v ? v : DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)afterScope ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
                cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = this.ServiceSchema });

                int pageStart = taken.Count;
                int pageCount = 0;
                await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
                {
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        var step = await this.ReadClaimedStepRowAsync(reader, recovered: true, cancellationToken);
                        taken.Add(step);
                        afterTenant = step.Grant.Tenant;
                        afterWfName = step.Run.WorkflowName;
                        afterWfVer = step.Run.WorkflowVersion;
                        afterScope = step.Run.Scope;
                        pageCount++;
                    }
                }

                if (onClaimed is not null)
                {
                    for (int i = pageStart; i < taken.Count; i++)
                    {
                        onClaimed(taken[i]);
                    }
                }

                remaining -= pageCount;
                if (pageCount < limit)
                {
                    break;
                }
            }
        }

        return taken;
    }

    internal async Task<List<RecoveredStep>> ClaimQueuedLeasesOnConnectionAsync(
        NpgsqlConnection conn,
        string pool,
        WorkflowPendingLimits pendingLimits,
        AllocationLimits allocationLimits,
        int limit,
        CancellationToken cancellationToken)
    {
        var claimed = new List<RecoveredStep>();
        if (limit <= 0)
        {
            return claimed;
        }

        await using var cmd = new NpgsqlCommand(ClaimQueuedLeasesCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = pendingLimits.Pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = pendingLimits.PerTenant });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = allocationLimits.Pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = allocationLimits.PerTenant });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, TypedValue = limit });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = this.VirtualPolicy });
        cmd.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, TypedValue = !this.PrefixGenerationScope });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, TypedValue = this.ServiceSchema });

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            claimed.Add(await this.ReadClaimedStepRowAsync(reader, recovered: false, cancellationToken));
        }

        return claimed;
    }

    internal async Task<List<RecoveredStep>> ClaimQueuedLeasesAsync(
        WorkflowPendingLimits defaultPendingLimits,
        AllocationLimits defaultAllocationLimits,
        int maxTotal,
        CancellationToken cancellationToken)
    {
        var all = new List<RecoveredStep>();
        if (maxTotal <= 0)
        {
            return all;
        }

        var pools = this.GetRegisteredPools();
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        for (int p = 0; p < pools.Count && all.Count < maxTotal; p++)
        {
            string pool = pools[p];
            if (!this.TryGetRegisteredPoolLimits(pool, out var pending, out var alloc))
            {
                pending = defaultPendingLimits;
                alloc = defaultAllocationLimits;
            }

            var claimed = await this.ClaimQueuedLeasesOnConnectionAsync(
                conn,
                pool,
                pending,
                alloc,
                maxTotal - all.Count,
                cancellationToken);
            all.AddRange(claimed);
        }

        return all;
    }

    private async ValueTask<RecoveredStep> ReadClaimedStepRowAsync(
        NpgsqlDataReader reader,
        bool recovered,
        CancellationToken cancellationToken)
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
        string? runOrigin = await reader.IsDBNullAsync(19, cancellationToken) ? null : reader.GetString(19);

        var grant = new AllocatedWorkGrant(
            tenant,
            invocationId,
            workId,
            takenAt,
            new AllocationLease(workId, leaseId, expiresAt, this.SerializeCarrierStubPayload(workflowName, workflowVersion)))
        {
            RecoveredAttempt = recovered ? attempt : null,
            KernelLease = true,
        };
        return new RecoveredStep(
            grant,
            new Run(workflowName, workflowVersion, scope, deploymentId, graphDigest, generation),
            attempt,
            revision,
            currentNode,
            effectScope,
            state,
            loops,
            staged,
            runOrigin);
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
