// =============================================================================
// <copyright file="ShardLeaseColumns.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

/// <summary>Appends matching tenant, work and lease columns for shard completion and handoff.</summary>
internal static class ShardLeaseColumns
{
    internal static void Append(
        NpgsqlParameterCollection parameters,
        PooledUnnestBatch owner,
        IReadOnlyList<(string Tenant, Guid WorkId, Guid LeaseId)> leases)
    {
        int count = leases.Count;
        using var tenants = owner.Rent<string>(count);
        using var workIds = owner.Rent<Guid>(count);
        using var leaseIds = owner.Rent<Guid>(count);
        for (int index = 0; index < count; index++)
        {
            (tenants[index], workIds[index], leaseIds[index]) = leases[index];
        }

        PgParamBuilder.For(parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Uuid, leaseIds);
    }
}
