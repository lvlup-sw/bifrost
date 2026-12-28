using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Arguments("Relaxed")]
    [Arguments("Fifo")]
    public async Task HostedDispatcherWarmsInStartingAsyncBeforeReadinessAndDrainsColdPod(string policy)
    {
        await using var setupDataSource = await this.StartAsync();
        await using var setupConnectionScope = await WorkflowConnectionScope.OpenAsync(setupDataSource);
        var setupConnection = setupConnectionScope.Connection;

        string pool = $"cold-pod-{policy.ToLowerInvariant()}-{Guid.NewGuid():N}";
        string application = $"cold-pod-{Guid.NewGuid():N}"[..40];
        var limits = WarmLimits(policy);

        var coldBuilder = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(DatabaseVariable))
        {
            ApplicationName = application,
            Pooling = true,
            MaxPoolSize = 16,
            NoResetOnClose = true,
            MaxAutoPrepare = 64,
            AutoPrepareMinUsages = 2,
        };
        await using var coldDataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(coldBuilder.ConnectionString);

        long firstHandlerTick = 0;
        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .ConfigureServices(services =>
            {
                services.AddSingleton(coldDataSource);
                services.AddBifrostPostgresWorkDispatcher(
                    pool,
                    limits,
                    (_, _, _) =>
                    {
                        if (Volatile.Read(ref firstHandlerTick) == 0)
                        {
                            Interlocked.CompareExchange(ref firstHandlerTick, Stopwatch.GetTimestamp(), 0);
                        }

                        return ValueTask.FromResult(Success);
                    });
                services.AddHealthChecks().AddBifrostDurableHealth();
            })
            .Build();

        var healthChecks = host.Services.GetRequiredService<HealthCheckService>();
        var beforeStart = await healthChecks.CheckHealthAsync();
        await Assert.That(beforeStart.Status).IsEqualTo(HealthStatus.Unhealthy);
        await Assert.That(beforeStart.Entries["bifrost.durable"].Data["startup"]).IsEqualTo("warming");

        await host.StartAsync();
        try
        {
            var afterStart = await healthChecks.CheckHealthAsync();
            await Assert.That(afterStart.Status).IsEqualTo(HealthStatus.Healthy);
            await Assert.That(afterStart.Entries["bifrost.durable"].Data["listener"]).IsEqualTo("listening");

            long warmedBackends = await CountBackendsAsync(setupConnection, application);
            await Assert.That(warmedBackends).IsGreaterThanOrEqualTo(1L);

            var dispatcher = host.Services.GetRequiredKeyedService<PostgresWorkDispatcher>(pool);
            const int totalJobs = 64;
            string scopeName = $"scope-{pool}";
            var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
            long commitTick = 0;
            await using (var tx = await setupConnection.BeginTransactionAsync())
            {
                await this.allocator.SetGenerationAsync(tx, "tenant-warm", scopeName, 1);
                await SeedBacklogAsync(totalJobs, pool, limits, scopeName, deadline, tx);

                await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool);
                Volatile.Write(ref firstHandlerTick, 0);
                commitTick = Stopwatch.GetTimestamp();
                await FencedCommit.CommitOnceAsync(tx);
            }

            using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            long completed = await dispatcher.WaitForCompletedCountAsync(totalJobs, waitCts.Token);
            await Assert.That(completed).IsEqualTo(totalJobs);
            await Assert.That(Volatile.Read(ref firstHandlerTick)).IsGreaterThan(commitTick);
            await AssertPoolSettledAsync(setupConnection, pool, totalJobs);
        }
        finally
        {
            await host.StopAsync();
            await PostgresWakeNotifier.SharedFor(coldDataSource).DisposeAsync();
        }

        async ValueTask SeedBacklogAsync(
            int totalJobs,
            string pool,
            AllocationLimits limits,
            string scopeName,
            DateTimeOffset deadline,
            NpgsqlTransaction tx)
        {
            for (int i = 0; i < totalJobs; i++)
            {
                var req = new AllocationRequest(
                    "tenant-warm",
                    scopeName,
                    1,
                    Guid.CreateVersion7(),
                    pool,
                    $"op-{i}",
                    "{}",
                    deadline);
                var recorded = await this.allocator.RecordWorkflowIntentAsync(
                    tx,
                    req,
                    new WorkflowPendingLimits { Pool = 256, PerTenant = 256 },
                    i % 4,
                    limits,
                    CancellationToken.None);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }
        }
    }
}
