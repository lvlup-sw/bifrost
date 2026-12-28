// =============================================================================
// <copyright file="DurableStartupWarmer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Workflow;

internal static class DurableStartupWarmer
{
    internal static async Task WarmAsync(
        IServiceProvider services,
        IReadOnlySet<string> stores,
        CancellationToken cancellationToken)
    {
        var dataSource = DurableWorkflowRegistration.DataSource(services);
        var csb = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        if (!csb.Pooling)
        {
            return;
        }

        int warmConnections = Math.Clamp(Math.Min(4, csb.MaxPoolSize / 2), 1, 4);
        await using var connections = await WorkflowConnectionScope.OpenBatchAsync(dataSource, warmConnections, cancellationToken);
        if (!stores.Contains("allocator"))
        {
            return;
        }

        var preparation = new Task[connections.Count];
        for (int index = 0; index < preparation.Length; index++)
        {
            preparation[index] = PrepareAsync(connections[index], cancellationToken);
        }

        await Task.WhenAll(preparation);
    }

    private static async Task PrepareAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await PostgresAllocator.PrepareHotStatementsAsync(connection, cancellationToken);
        await VisitAndResultStore.PrepareHotStatementsAsync(connection, cancellationToken);
    }
}
