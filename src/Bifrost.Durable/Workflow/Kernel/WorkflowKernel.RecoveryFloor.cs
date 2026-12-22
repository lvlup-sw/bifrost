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
            "SELECT o_class, o_tenant, o_invocation_id, o_work_id, o_lease_id, o_lease_expires_at, o_ordinary_cursor " +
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
                await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetString(6)));
        }

        return claims;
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
