// =============================================================================
// <copyright file="WorkflowKernel.RecoveryFloor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    internal static async Task<bool> HasExpiredLeaseCoreAsync(
        NpgsqlConnection connection,
        string pool,
        string? excludedRecoveryScopePrefix,
        CancellationToken cancellationToken = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT EXISTS (" +
            "SELECT 1 FROM bifrost_allocation.intent " +
            "WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL " +
            "AND ($2::text IS NULL OR NOT starts_with(scope, $2)) " +
            "AND lease_expires_at IS NOT NULL AND lease_expires_at <= clock_timestamp())",
            connection);
        PgParamBuilder.For(cmd.Parameters).Text(pool).Text(excludedRecoveryScopePrefix);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<(int TotalClaimed, int RecoveryClaimed)> ClaimMixedFloorGrantsCoreAsync(
        NpgsqlConnection connection,
        string pool,
        int batchCapacity,
        int recoveryFloor,
        int poolLimit,
        int perTenantLimit,
        TimeSpan leaseDuration,
        List<AllocatedWorkGrant> destination,
        string? excludedRecoveryScopePrefix,
        CancellationToken cancellationToken = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT o_class, o_tenant, o_invocation_id, o_work_id, o_lease_id, o_lease_expires_at, o_admitted_at, o_payload " +
            "FROM bifrost_allocation.claim_mixed_floor_batch($1, $2, $3, $4, $5, $6, $7)",
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Int(batchCapacity)
            .Int(recoveryFloor)
            .Interval(leaseDuration)
            .Int(poolLimit)
            .Int(perTenantLimit >= poolLimit ? null : perTenantLimit)
            .Text(excludedRecoveryScopePrefix);

        int total = 0;
        int recovery = 0;
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            var workClass = (LaneWorkClass)row.Int16(0);
            string tenant = row.String(1);
            Guid invocationId = row.Guid(2);
            Guid workId = row.Guid(3);
            Guid leaseId = row.Guid(4);
            DateTimeOffset expiresAt = row.DateTimeOffset(5);
            DateTimeOffset admittedAt = row.DateTimeOffsetOrNull(6) ?? (expiresAt - leaseDuration);
            string payload = row.StringOrEmpty(7);

            var lease = new AllocationLease(workId, leaseId, expiresAt, payload);
            var grant = new AllocatedWorkGrant(tenant, invocationId, workId, admittedAt, lease)
            {
                RecoveredAttempt = workClass == LaneWorkClass.Recovery ? 1 : 0,
            };
            destination.Add(grant);
            total++;
            if (workClass == LaneWorkClass.Recovery)
            {
                recovery++;
            }
        }

        return (total, recovery);
    }
}
