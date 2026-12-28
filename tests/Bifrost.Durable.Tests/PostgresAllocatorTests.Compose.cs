using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Category("Stress")]
    [Property("Consumer", "138")]
    [RequiresP1Probe]
    public async Task ComposeHonorsConnectionBudget()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var ct = timeout.Token;
        if (Environment.GetEnvironmentVariable("BIFROST_COMPOSE_REPLICA") is { } replica)
        {
            await RunReplicaAsync(replica, ct);
            return;
        }

        string name = "bifrostpool" + Guid.NewGuid().ToString("N");
        var file = Path.Combine(Path.GetTempPath(), name + ".yaml");
        const string image = "mcr.microsoft.com/dotnet/sdk:10.0";
        string[] workers = ["producer", "worker", "replacement"];
        string Service(string id) => $"""
              {id}:
                image: {image}
                container_name: {name}-{id}
                command: ["sleep", "infinity"]
                environment:
                  BIFROST_ALLOCATION_TEST_CONN: "Host=store;Username=writer;Database=postgres;Maximum Pool Size=3;Application Name={id}"
            """;
        await File.WriteAllTextAsync(file, $"""
            services:
              store:
                image: docker.io/library/postgres:16
                container_name: {name}-store
                environment:
                  POSTGRES_HOST_AUTH_METHOD: trust
                command: ["postgres", "-c", "max_connections=13", "-c", "superuser_reserved_connections=3"]
            {string.Join(Environment.NewLine, workers.Select(Service))}
            networks:
              default:
                internal: true
            """, ct);
        Task<string> ComposeAsync(CancellationToken token, params string[] args) =>
            PodmanAsync(token, ["compose", "-p", name, "-f", file, .. args]);
        Task<string> SqlAsync(string query) => PodmanAsync(ct, "exec", name + "-store", "psql", "-U", "postgres",
            "-v", "ON_ERROR_STOP=1", "-Atc", query);
        async Task RunAsync(string id, string label)
        {
            string result = await PodmanAsync(ct, "exec", "-e", $"BIFROST_COMPOSE_REPLICA={label}", name + "-" + id,
                "dotnet", "/test/Bifrost.Durable.Tests.dll", "--treenode-filter", "/*/*/PostgresAllocatorTests/ComposeHonorsConnectionBudget");
            if (!result.Contains("succeeded: 1", StringComparison.Ordinal)) throw new InvalidOperationException(result);
        }

        async Task WaitForPeakAsync(Task[] running)
        {
            while ((await SqlAsync("SELECT count(*) FROM pg_stat_activity WHERE usename='writer'")).Trim() != "9")
            {
                foreach (var child in running.Where(t => t.IsCompleted)) await child;
                await Task.Delay(100, ct);
            }
        }

        try
        {
            await ComposeAsync(ct, "up", "-d");
            await PodmanAsync(ct, "exec", name + "-store", "sh", "-ec", "until pg_isready -h 127.0.0.1 -U postgres; do sleep .2; done");
            await SqlAsync($"""
                {Bifrost.Tests.Shared.AsyncResourceStack.CreateRoleSql("writer", "LOGIN")};
                GRANT CREATE ON DATABASE postgres TO writer;
                CREATE TABLE release_replica(name text PRIMARY KEY);
                GRANT SELECT ON release_replica TO writer;
                """);
            foreach (var id in workers)
                await PodmanAsync(ct, "cp", AppContext.BaseDirectory.TrimEnd('/'), name + "-" + id + ":/test");

            var producer = RunAsync("producer", "producer");
            var worker = RunAsync("worker", "original");
            var overlap = RunAsync("replacement", "overlap");
            await WaitForPeakAsync([producer, worker, overlap]);
            await SqlAsync("INSERT INTO release_replica VALUES ('original')");
            await worker;
            await ComposeAsync(ct, "restart", "worker");
            var restarted = RunAsync("worker", "restarted");
            await WaitForPeakAsync([producer, restarted, overlap]);
            await SqlAsync("INSERT INTO release_replica VALUES ('producer'),('overlap'),('restarted')");
            await Task.WhenAll(producer, restarted, overlap);
            await Assert.That((await SqlAsync("SELECT count(*) FROM bifrost_producer.command")).Trim()).IsEqualTo("8");
        }
        finally
        {
            using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            await ComposeAsync(stop.Token, "down", "-v", "--timeout", "1");
            File.Delete(file);
        }
    }

    private static async Task RunReplicaAsync(string label, CancellationToken ct)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(DatabaseVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        var store = new ProducerStore("red", source, typeof(ReplicaContext));
        using var admission = new ProducerAdmission(source, 1, 0);
        await store.InstallAsync(ct);
        await using var reserveScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var reserve = reserveScope.Connection;
        await using var read = new NpgsqlCommand("SELECT current_setting('max_connections')::int", reserve);
        int max = (int)((await read.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."));
        admission.ValidateDeployment(3, 4, max);
        Assert.Throws<InvalidOperationException>(() => admission.ValidateDeployment(4, 4, max));
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int count = 0;
        var writes = Enumerable.Range(0, 2).Select(_ =>
            store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), WaitForReleaseAsync, ct)).ToArray();
        await ready.Task.WaitAsync(ct);
        await Assert.That(await store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), _ => Task.CompletedTask, ct))
            .IsEqualTo(ProducerAdmissionResult.Overloaded);
        await using var poll = new NpgsqlCommand("SELECT EXISTS(SELECT FROM release_replica WHERE name=$1)", reserve);
        PgParamBuilder.For(poll.Parameters).Text(label);
        while (await poll.ExecuteScalarAsync(ct) is not true) await Task.Delay(100, ct);
        release.SetResult();
        await Assert.That((await Task.WhenAll(writes)).All(r => r == ProducerAdmissionResult.Committed)).IsTrue();

        async Task WaitForReleaseAsync(ProducerSession _)
        {
            if (Interlocked.Increment(ref count) == 2) ready.SetResult();
            await release.Task.WaitAsync(ct);
        }
    }

    private sealed class ReplicaContext : DbContext;
}
