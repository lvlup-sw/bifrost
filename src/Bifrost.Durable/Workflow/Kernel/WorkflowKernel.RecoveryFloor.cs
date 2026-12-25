// =============================================================================
// <copyright file="WorkflowKernel.RecoveryFloor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    /// <summary>
    /// Executes <c>bifrost_allocation.claim_mixed_floor_batch</c> under the classified persistence owner.
    /// </summary>
    internal static async Task<IReadOnlyList<MixedFloorClaim>> ClaimMixedFloorBatchCoreAsync(
        NpgsqlTransaction transaction,
        string pool,
        int batchCapacity,
        int recoveryFloor,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfLessThan(recoveryFloor, 1, nameof(recoveryFloor));
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(recoveryFloor, batchCapacity, nameof(recoveryFloor));

        await using var cmd = new NpgsqlCommand(
            "SELECT o_class, o_tenant, o_invocation_id, o_work_id, o_lease_id, o_lease_expires_at, o_ordinary_cursor, o_admitted_at, o_payload " +
            "FROM bifrost_allocation.claim_mixed_floor_batch($1, $2, $3, $4)",
            transaction.Connection!,
            transaction);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = batchCapacity });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = recoveryFloor });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });

        var claims = new List<MixedFloorClaim>(batchCapacity);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            claims.Add(new MixedFloorClaim(
                (LaneWorkClass)reader.GetInt16(0),
                reader.GetString(1),
                reader.GetGuid(2),
                reader.GetGuid(3),
                reader.GetGuid(4),
                await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken),
                await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6),
                await reader.IsDBNullAsync(7, cancellationToken) ? default : await reader.GetFieldValueAsync<DateTimeOffset>(7, cancellationToken),
                await reader.IsDBNullAsync(8, cancellationToken) ? string.Empty : reader.GetString(8)));
        }

        return claims;
    }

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
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)excludedRecoveryScopePrefix ?? DBNull.Value });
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
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = batchCapacity });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = recoveryFloor });
        cmd.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = poolLimit });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = perTenantLimit >= poolLimit ? DBNull.Value : perTenantLimit });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)excludedRecoveryScopePrefix ?? DBNull.Value });

        int total = 0;
        int recovery = 0;
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var workClass = (LaneWorkClass)reader.GetInt16(0);
            string tenant = reader.GetString(1);
            Guid invocationId = reader.GetGuid(2);
            Guid workId = reader.GetGuid(3);
            Guid leaseId = reader.GetGuid(4);
            DateTimeOffset expiresAt = await reader.GetFieldValueAsync<DateTimeOffset>(5, cancellationToken);
            DateTimeOffset admittedAt = await reader.IsDBNullAsync(6, cancellationToken)
                ? expiresAt - leaseDuration
                : await reader.GetFieldValueAsync<DateTimeOffset>(6, cancellationToken);
            string payload = await reader.IsDBNullAsync(7, cancellationToken) ? string.Empty : reader.GetString(7);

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

    internal static async Task<string?> ReadOrdinaryCursorCoreAsync(
        NpgsqlTransaction transaction,
        string pool,
        CancellationToken cancellationToken = default)
    {
        await using var cmd = new NpgsqlCommand(
            "SELECT last_tenant FROM bifrost_allocation.pool_ordinary_cursor WHERE pool = $1",
            transaction.Connection!,
            transaction);
        cmd.Parameters.AddWithValue(pool);
        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        return result is string s ? s : null;
    }
}
