using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task DurableHealthReportsReachableCurrentStorageAndListenerState()
    {
        await using var fixture = await Fixture.StartAsync();
        var notifier = new PostgresWakeNotifier(fixture.Database, TimeSpan.FromMilliseconds(50));
        var check = new DurableHealthCheck(fixture.Database, ["allocator"], notifier);

        var idle = await check.CheckHealthAsync(new HealthCheckContext());
        await Assert.That(idle.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(idle.Data["store.allocator"]).IsEqualTo("current");
        await Assert.That(idle.Data["listener"]).IsEqualTo("not-started");

        await using var scope = notifier.AcquireScope();
        await notifier.WaitForWakeAsync("health", notifier.ReadEpoch("health"), TimeSpan.FromMilliseconds(1));
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(15)));
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(notifier.IsListening),
            TestTiming.Deadline(TimeSpan.FromSeconds(15)),
            timeout.Token);

        var listening = await check.CheckHealthAsync(new HealthCheckContext());
        await Assert.That(listening.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(listening.Data["listener"]).IsEqualTo("listening");
        await notifier.DisposeAsync();
    }

    [Test]
    public async Task DurableHealthIsUnhealthyForPendingMigrationsAndUnreachableStorage()
    {
        await using var fixture = await Fixture.StartAsync();
        var server = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value.");
        var name = "health_" + Guid.NewGuid().ToString("N");
        await using (var create = fixture.Database.CreateCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(name)))
        {
            await create.ExecuteNonQueryAsync();
        }

        try
        {
            var empty = new NpgsqlConnectionStringBuilder(server) { Database = name, Pooling = false };
            await using var emptySource = BifrostNpgsqlDataSourceDefaults.CreatePooled(empty.ConnectionString);
            var pending = await new DurableHealthCheck(emptySource, ["allocator"], null).CheckHealthAsync(new HealthCheckContext());
            await Assert.That(pending.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(pending.Data["store.allocator"]).IsEqualTo("empty");

            var missing = new NpgsqlConnectionStringBuilder(server) { Database = name + "_missing", Pooling = false };
            await using var missingSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(missing.ConnectionString);
            var unreachable = await new DurableHealthCheck(missingSource, ["allocator"], null).CheckHealthAsync(new HealthCheckContext());
            await Assert.That(unreachable.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(unreachable.Data["storage"]).IsEqualTo("unavailable");
        }
        finally
        {
            await using var drop = fixture.Database.CreateCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(name)} WITH (FORCE)");
            await drop.ExecuteNonQueryAsync();
        }
    }

    [Test]
    public async Task DurableWorkflowHostPreparesAllocatorAndCoordinatorStatementsBeforeReadiness()
    {
        await using var fixture = await Fixture.StartAsync(
            listen: true,
            configureHost: options => options.Services.AddHealthChecks().AddBifrostDurableHealth());

        await using var scope = fixture.OpenEffectScope();
        var health = await scope.ServiceProvider.GetRequiredService<HealthCheckService>().CheckHealthAsync();
        await Assert.That(health.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(health.Entries["bifrost.durable"].Data["listener"]).IsEqualTo("listening");

        var hostDataSource = DurableWorkflowRegistration.DataSource(scope.ServiceProvider);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(hostDataSource);
        var connection = connectionScope.Connection;
        await using var countPrepared = new NpgsqlCommand(
            """
            SELECT
                count(*) FILTER (WHERE statement LIKE '%bifrost_allocation.%'),
                count(*) FILTER (WHERE statement LIKE '%bifrost_allocation.visit_record%' OR statement LIKE '%bifrost_allocation.work_result%')
            FROM pg_prepared_statements
            """,
            connection);
        await using var reader = await countPrepared.ExecuteReaderAsync();
        await reader.ReadAsync();
        long allocatorPrepared = reader.GetInt64(0);
        long storePrepared = reader.GetInt64(1);

        await Assert.That(allocatorPrepared).IsGreaterThanOrEqualTo(5L);
        await Assert.That(storePrepared).IsGreaterThanOrEqualTo(2L);
    }
}
