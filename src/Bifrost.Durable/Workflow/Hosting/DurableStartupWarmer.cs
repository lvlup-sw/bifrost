// =============================================================================
// <copyright file="DurableStartupWarmer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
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
        bool warmAllocator = stores.Contains("allocator");
        var connections = new NpgsqlConnection?[warmConnections];
        try
        {
            var openTasks = new Task[warmConnections];
            for (int i = 0; i < warmConnections; i++)
            {
                int slot = i;
                openTasks[i] = Task.Run(
                    async () =>
                    {
                        connections[slot] = await dataSource.OpenConnectionAsync(cancellationToken);
                    },
                    cancellationToken);
            }

            await Task.WhenAll(openTasks);

            if (warmAllocator)
            {
                var prepareTasks = new Task[warmConnections];
                for (int i = 0; i < warmConnections; i++)
                {
                    var connection = connections[i]
                        ?? throw new InvalidOperationException("Warm-up connection slot was not initialized.");
                    prepareTasks[i] = Task.Run(
                        async () =>
                        {
                            await PostgresAllocator.PrepareHotStatementsAsync(connection, cancellationToken);
                            await VisitAndResultStore.PrepareHotStatementsAsync(connection, cancellationToken);
                        },
                        cancellationToken);
                }

                await Task.WhenAll(prepareTasks);
            }
        }
        finally
        {
            for (int i = 0; i < connections.Length; i++)
            {
                if (connections[i] is { } connection)
                {
                    await connection.DisposeAsync();
                }
            }
        }
    }
}
