using System.Diagnostics;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;

using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow.Supervisor;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // The caller lost a subset of replies. Resubmit their exact keys and check every original identity.
    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [Property("Consumer", "424")]
    public async Task FiftyStartsShareRoundTrips()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        var ct = timeout.Token;
        var compiled = Compile();
        var flow = compiled.Coordinator.Workflows.First();
        var handle = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey, flow.Key.Name, flow.Key.Version, flow.StateSchema);
        var cell = await PairedStudy.RunAsync("producer-burst", async batch =>
        {
            await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
            var settings = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = true, MaxPoolSize = 32 };
            await using var traffic = new DatabaseRoundTrips(settings);
            await using var fixture = await Fixture.StartAsync(listen: true, connectionString: settings.ConnectionString,
                service: compiled, productionFastPath: true, pending: new() { Pool = 2000, PerTenant = 2000 },
                allocationLimits: new() { Pool = 2000, PerTenant = 2000 },
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: static (input, _, _) => ValueTask.FromResult(input),
                configureProducer: services =>
                {
                    services.AddSingleton<IDurableWorkflowStartPolicy>(new BurstPolicy());
                    services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "producer", ActorId = "operator" });
                    services.AddDurableWorkflowStarts(JsonSerializerOptions.Web);
                });
            var kernel = fixture.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            if (!kernel.TryGetPoolKernel(fixture.PhysicalPool, out var pool) || pool.NeedsCarrier || kernel.ManualDispatch)
            {
                throw new InvalidOperationException("The producer study requires the direct start lane.");
            }

            pool.SingleStartPerCall = !batch;
            await using var setup = fixture.Database.CreateCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
            await setup.ExecuteNonQueryAsync(ct);
            async Task<WorkflowStartResult.Accepted> StartAsync(int id)
            {
                await using var scope = fixture.OpenEffectScope();
                var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
                var response = await client.StartWorkflowAsync(handle, id, $"item-{id}", ct);
                return response as WorkflowStartResult.Accepted ?? throw new InvalidOperationException($"Rejected {id}: {response}");
            }

            Task<WorkflowStartResult.Accepted[]> BurstAsync(int n) => Task.WhenAll(Enumerable.Range(n * 50, 50).Select(StartAsync));
            await BurstAsync(0);
            await BurstAsync(1);
            var before = await PairedStudy.SnapshotAsync(fixture.Database, ct);
            var turns = traffic.Count;
            var samples = new List<double>();
            var receipts = new Dictionary<int, WorkflowStartReceipt>();
            for (int i = 2; i < 14; i++)
            {
                var start = Stopwatch.GetTimestamp();
                var accepted = await BurstAsync(i);
                samples.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                for (int j = 0; j < accepted.Length; j++)
                {
                    await Assert.That(accepted[j].Replayed).IsFalse();
                    receipts.Add(i * 50 + j, accepted[j].Receipt);
                }
            }

            var roundTrips = traffic.Count - turns;
            var cost = (await PairedStudy.SnapshotAsync(fixture.Database, ct)).Since(before);
            await Assert.That(receipts.Values.Distinct().Count()).IsEqualTo(600);
            foreach (var (key, receipt) in receipts.Where(k => k.Key % 23 == 0))
            {
                var replay = await StartAsync(key);
                await Assert.That(replay.Replayed).IsTrue();
                await Assert.That(replay.Receipt).IsEqualTo(receipt);
            }

            return new
            {
                batch, samples, cost, roundTrips, receipts = receipts.Count, rate = 600000 / samples.Sum(),
                p50 = PairedStudy.Percentile(samples, .5), p95 = PairedStudy.Percentile(samples, .95),
                p99 = PairedStudy.Percentile(samples, .99),
            };
        });
        await PairedStudy.SaveAsync("424", cell);
        await PairedStudy.BoundAsync(cell, t => t.p50, 1);
        await PairedStudy.BoundAsync(cell, t => t.roundTrips, .999);
    }

    private sealed class BurstPolicy : IDurableWorkflowStartPolicy
    {
        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service,
            VersionedKey workflow, string schema, JsonElement initialState, string delivery, CancellationToken ct) =>
            ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddHours(1))));
    }
}
