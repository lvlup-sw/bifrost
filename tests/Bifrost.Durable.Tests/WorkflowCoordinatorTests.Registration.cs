using System.Diagnostics;
using System.Text.Json;

using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Keep the reader transaction open. Another replica must not request an exclusive lock.
    [Test]
    public async Task RegistrationSkipsDdlOnCurrentStores()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var host = await Fixture.StartAsync(connectionString: db.ConnectionString);
        var catalog = host.Services.GetRequiredService<WorkflowActivationCatalog>();
        await Assert.That(catalog.Activations).IsNotEmpty();

        await using var reader = await host.Database.OpenConnectionAsync(ct);
        await using var tx = await reader.BeginTransactionAsync(ct);
        await using var read = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_server.workflow_activation", reader, tx);
        await Assert.That(await read.ExecuteScalarAsync(ct)).IsNotNull();
        await using var replica = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            Options = "-c lock_timeout=1000",
        }.ConnectionString);
        await using var connection = await replica.OpenConnectionAsync(ct);
        await EmbeddedWorkflowKernelStore.EnsureKernelActivationRecordedAsync(
            replica, connection, null, host.Documents.SchemaName, catalog.Current.Manifest, ct);
        await using var count = replica.CreateCommand(
            "SELECT count(*) FROM bifrost_server.workflow_activation WHERE service_schema = $1 AND activation_id = $2");
        count.Parameters.AddWithValue(host.Documents.SchemaName);
        count.Parameters.AddWithValue(catalog.Current.Manifest.Identity);
        await Assert.That(await count.ExecuteScalarAsync(ct)).IsEqualTo(1L);
        await tx.RollbackAsync(ct);
    }

    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [Property("Consumer", "418")]
    public async Task RegistrationDoesNotPauseExistingWork()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(12));
        var ct = timeout.Token;
        var graph = Compile();
        const int count = 160;
        const int warm = 16;
        var deployments = Enumerable.Range(0, 128).Select(index =>
        {
            var bindings = new FixtureBindings(graph.Coordinator, Digest($"release-{index}"), null);
            var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, bindings.ArtifactDigest,
                bindings.Bindings, bindings.Readers,
                [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id,
                    Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema)))],
                JsonSerializer.SerializeToElement(new { release = index }));
            return new WorkflowActivationCatalog(new WorkflowActivation(manifest, graph.Coordinator, bindings), []);
        }).ToArray();
        var cell = await PairedStudy.RunAsync("two active coordinators", async register =>
        {
            await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
            var settings = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = true, MaxPoolSize = 16 };
            var schema = "p" + Guid.NewGuid().ToString("N");
            Task<Fixture> HostAsync(string version) => Fixture.StartAsync(connectionString: settings.ConnectionString,
                providerSchema: schema, coordinatorArtifact: Digest(version), service: graph, productionFastPath: true,
                pending: new() { Pool = 2048, PerTenant = 2048 }, allocationLimits: new() { Pool = 2048, PerTenant = 2048 });
            await using var first = await HostAsync("old");
            await using var second = await HostAsync("current");
            await using var registry = NpgsqlDataSource.Create(settings.ConnectionString);
            await using var setup = registry.CreateCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
            await setup.ExecuteNonQueryAsync(ct);
            var hosts = new[] { first, second };
            var pinned = hosts.Select(host =>
            {
                using var scope = host.OpenEffectScope();
                return scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current.Manifest.Identity;
            }).ToArray();
            await Assert.That(pinned[0]).IsNotEqualTo(pinned[1]);
            var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
            for (int i = 0; i < warm; i++)
                await Task.WhenAll(hosts.Select(h => h.Coordinator.StartAsync(h.NewRun(), Json(i), inputs, ct)));
            var before = await PairedStudy.SnapshotAsync(registry, ct);
            var tick = Stopwatch.GetTimestamp();
            var left = ProduceAsync(first);
            var right = ProduceAsync(second);
            var inserted = new List<string>();
            while (register && (!left.IsCompleted || !right.IsCompleted) && inserted.Count < deployments.Length)
            {
                var next = deployments[inserted.Count];
                await using var connection = await registry.OpenConnectionAsync(ct);
                await EmbeddedWorkflowKernelStore.EnsureKernelActivationRecordedAsync(
                    registry, connection, null, first.Documents.SchemaName, next.Current.Manifest, ct);
                inserted.Add(next.Current.Manifest.Identity);
                await Task.Delay(50, ct);
            }

            var receipts = await Task.WhenAll(left, right);
            var seconds = Stopwatch.GetElapsedTime(tick).TotalSeconds;
            var cost = (await PairedStudy.SnapshotAsync(registry, ct)).Since(before);
            if (register) await Assert.That(inserted.Count).IsGreaterThan(3);
            foreach (var next in deployments.Take(inserted.Count))
            {
                var manifest = next.Current.Manifest;
                await using var read = registry.CreateCommand(
                    "SELECT canonical_json FROM bifrost_server.workflow_activation WHERE service_schema = $1 AND activation_id = $2");
                read.Parameters.AddWithValue(first.Documents.SchemaName);
                read.Parameters.AddWithValue(manifest.Identity);
                await Assert.That(await read.ExecuteScalarAsync(ct)).IsEqualTo(manifest.CanonicalJson);
            }

            var seen = new HashSet<Guid>();
            for (int i = 0; i < hosts.Length; i++)
            {
                foreach (var receipt in receipts[i])
                {
                    var stored = await hosts[i].ReadRunAsync(receipt.Run);
                    await Assert.That(stored!.Run.ActivationId).IsEqualTo(pinned[i]);
                    await Assert.That(stored.CurrentInvocation).IsEqualTo(receipt.Invocation);
                    await Assert.That(seen.Add(receipt.Invocation)).IsTrue();
                }
            }

            await Assert.That(seen.Count).IsEqualTo(2 * count);
            var samples = receipts.SelectMany(rows => rows.Select(r => r.Milliseconds)).ToArray();
            return new
            {
                register, inserted, pinned, samples, seconds, cost, rate = samples.Length / seconds,
                p50 = PairedStudy.Percentile(samples, .5), p95 = PairedStudy.Percentile(samples, .95),
                p99 = PairedStudy.Percentile(samples, .99),
            };

            async Task<List<(WorkflowRunIdentity Run, Guid Invocation, double Milliseconds)>> ProduceAsync(Fixture host)
            {
                var rows = new List<(WorkflowRunIdentity, Guid, double)>();
                for (int i = 0; i < count; i++)
                {
                    var run = host.NewRun();
                    long start = Stopwatch.GetTimestamp();
                    var admitted = await host.Coordinator.StartAsync(run, Json(i), inputs, ct)
                        ?? throw new InvalidOperationException("Start produced no initial intent.");
                    rows.Add((run, admitted.InvocationId, Stopwatch.GetElapsedTime(start).TotalMilliseconds));
                }

                return rows;
            }
        });
        await PairedStudy.SaveAsync("418", cell);
        await PairedStudy.BoundAsync(cell, t => t.p95, 1.2);
    }
}
