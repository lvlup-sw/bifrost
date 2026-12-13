using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;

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
        while (!notifier.IsListening)
        {
            await Task.Delay(20, timeout.Token);
        }

        var listening = await check.CheckHealthAsync(new HealthCheckContext());
        await Assert.That(listening.Status).IsEqualTo(HealthStatus.Healthy);
        await Assert.That(listening.Data["listener"]).IsEqualTo("listening");
        await notifier.DisposeAsync();
    }

    [Test]
    public async Task DurableHealthIsUnhealthyForPendingMigrationsAndUnreachableStorage()
    {
        await using var fixture = await Fixture.StartAsync();
        var server = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!;
        var name = "health_" + Guid.NewGuid().ToString("N");
        await using (var create = fixture.Database.CreateCommand($"CREATE DATABASE {name}"))
        {
            await create.ExecuteNonQueryAsync();
        }

        try
        {
            var empty = new NpgsqlConnectionStringBuilder(server) { Database = name, Pooling = false };
            await using var emptySource = NpgsqlDataSource.Create(empty.ConnectionString);
            var pending = await new DurableHealthCheck(emptySource, ["allocator"], null).CheckHealthAsync(new HealthCheckContext());
            await Assert.That(pending.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(pending.Data["store.allocator"]).IsEqualTo("empty");

            var missing = new NpgsqlConnectionStringBuilder(server) { Database = name + "_missing", Pooling = false };
            await using var missingSource = NpgsqlDataSource.Create(missing.ConnectionString);
            var unreachable = await new DurableHealthCheck(missingSource, ["allocator"], null).CheckHealthAsync(new HealthCheckContext());
            await Assert.That(unreachable.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(unreachable.Data["storage"]).IsEqualTo("unavailable");
        }
        finally
        {
            await using var drop = fixture.Database.CreateCommand($"DROP DATABASE IF EXISTS {name} WITH (FORCE)");
            await drop.ExecuteNonQueryAsync();
        }
    }
}
