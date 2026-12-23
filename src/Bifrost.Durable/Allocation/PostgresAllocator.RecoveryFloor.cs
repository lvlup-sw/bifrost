// =============================================================================
// <copyright file="PostgresAllocator.RecoveryFloor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using Npgsql;

namespace Bifrost.Durable.Allocation;

/// <summary>A work item claimed by <see cref="PostgresAllocator.ClaimMixedFloorBatchAsync"/>.</summary>
internal sealed record MixedFloorClaim(
    LaneWorkClass WorkClass,
    string Tenant,
    Guid InvocationId,
    Guid WorkId,
    Guid LeaseId,
    DateTimeOffset LeaseExpiresAt,
    string? OrdinaryCursor,
    DateTimeOffset AdmittedAt = default,
    string Payload = "");

public sealed partial class PostgresAllocator
{
    /// <summary>
    /// Claims up to <paramref name="batchCapacity"/> items from <paramref name="pool"/> while reserving
    /// a recovery selection floor <paramref name="recoveryFloor"/> (<c>0 &lt; F &lt; B</c>) for expired leases,
    /// maintaining FIFO order per class, lending unused slots, and preserving the ordinary tenant cursor
    /// across recovery-only drains (Issue #652 Item 4).
    /// </summary>
    internal Task<IReadOnlyList<MixedFloorClaim>> ClaimMixedFloorBatchAsync(
        NpgsqlTransaction transaction,
        string pool,
        int batchCapacity,
        int recoveryFloor,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
        => WorkflowKernel.ClaimMixedFloorBatchCoreAsync(
            transaction,
            pool,
            batchCapacity,
            recoveryFloor,
            leaseDuration,
            cancellationToken);

    internal Task<string?> ReadOrdinaryCursorAsync(
        NpgsqlTransaction transaction,
        string pool,
        CancellationToken cancellationToken = default)
        => WorkflowKernel.ReadOrdinaryCursorCoreAsync(transaction, pool, cancellationToken);
}
