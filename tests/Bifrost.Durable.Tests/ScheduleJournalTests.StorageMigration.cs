using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Schema;

using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    /// <summary>
    /// On an empty database, the workflow storage migration alone makes the schedule journal ready, so the host starts
    /// without a call to <see cref="PostgresWorkflowScheduleJournal.InitializeAsync"/>. A second run changes nothing.
    /// </summary>
    /// <returns>A task that completes after the host starts on the migrated database.</returns>
    [Test]
    public async Task WorkflowStorageMigrationAppliesTheScheduleJournalOnAnEmptyDatabase()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string database = "bifrost_migration_" + Guid.NewGuid().ToString("N");
        await using (var bootstrapScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(AllocationConnectionString, ct))
        {
            var bootstrap = bootstrapScope.Connection;
            await using var create = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database), bootstrap);
            await create.ExecuteNonQueryAsync(ct);
        }

        var connectionString = new NpgsqlConnectionStringBuilder(AllocationConnectionString) { Database = database, Pooling = false }.ConnectionString;
        try
        {
            var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Discovery.DisableConventionalDiscovery();
                options.UseBifrostWorkflowPostgresql(connectionString, new DurableWorkflowSchemas { Documents = "migration_doc", Messages = "migration_msg", Queues = "migration_queue" });
                options.Services.AddBifrostPostgresSchedules();
            }).Build();
            await using var owner = (IAsyncDisposable)host;
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);

            await using (var checkScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, ct))
            {
                var check = checkScope.Connection;
                await using var transaction = await check.BeginTransactionAsync(ct);
                var plan = await SchemaMigrator.PlanAsync("scheduler", transaction, ct);
                await Assert.That(plan.State).IsEqualTo("current");
            }

            await host.StartAsync(ct);
            var discovery = host.Services.GetRequiredService<PostgresWorkflowScheduleJournal>();
            await Assert.That((await discovery.DiscoverAsync("migration", "tenant", null, null, 10, ct)).Count).IsEqualTo(0);
            await host.StopAsync(ct);
        }
        finally
        {
            await using var bootstrapScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(AllocationConnectionString, CancellationToken.None);
            var bootstrap = bootstrapScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(database)} WITH (FORCE)", bootstrap);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }
}
