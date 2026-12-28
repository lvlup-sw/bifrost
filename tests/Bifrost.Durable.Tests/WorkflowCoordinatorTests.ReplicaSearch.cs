using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string SearchReplica = "BIFROST_TEST_SEARCH_REPLICA";

    [Test]
    [Property("Consumer", "305")]
    public async Task ReplicasShareReadState()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var token = timeout.Token;
        if (Environment.GetEnvironmentVariable(SearchReplica) is { } setting)
        {
            var config = JsonSerializer.Deserialize<SearchHost>(setting) ?? throw new InvalidOperationException("Expected non-null value.");
            await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
            var replica = new OperationsStore(db, config.Schema, config.Key);
            await using var server = await OperationsHostAsync(replica, config.Tenant);
            await using var ready = new StreamWriter(Console.OpenStandardOutput());
            await ready.WriteLineAsync("READY " + server.Urls.Single());
            await ready.FlushAsync(token);
            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            return;
        }

        await using var fixture = await Fixture.StartAsync();
        var source = fixture.Database;
        var seed = await SearchSeedAsync(fixture);
        var pending = await fixture.StageDispatchAsync(fixture.NewRun(seed.Run.Tenant), Json(1),
            Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token);
        var shared = new SearchHost(fixture.Documents.Options.DatabaseSchemaName, seed.Run.Tenant, RandomNumberGenerator.GetBytes(32));
        var store = new OperationsStore(source, shared.Schema, shared.Key);
        await store.InstallAsync(token);
        var known = await SeedRunsAsync(fixture, source, store, seed, 12);
        known.Add(seed);
        await using var primary = await OperationsHostAsync(store, shared.Tenant);
        var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true };
        start.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/" + nameof(ReplicasShareReadState));
        start.Environment[SearchReplica] = JsonSerializer.Serialize(shared);
        using var child = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            string? address = null;
            while (await child.StandardOutput.ReadLineAsync(token) is { } line)
            {
                if (!line.StartsWith("READY ", StringComparison.Ordinal))
                {
                    continue;
                }

                address = line[6..];
                break;
            }

            var handler = new ReplicaBalancer(new(primary.Urls.Single()), new(TestValue.Required(address)));
            using var http = new HttpClient(handler) { BaseAddress = new Uri("http://load-balancer.invalid/") };
            var client = new BifrostClient(http);
            var query = new RunSearchV1 { Limit = 3 };
            var first = await client.SearchRunsAsync(query, token);
            var second = await client.SearchRunsAsync(query with { Cursor = first.Cursor }, token);
            var operation = new OperationsQueryV1 { View = "Operation", Id = pending.InvocationId.ToString("D") };
            var one = await client.ObserveAsync(operation, token);
            var two = await client.ObserveAsync(operation, token);
            await Assert.That(one.Status).IsEqualTo("Pending");
            await Assert.That(one with { ObservedAt = two.ObservedAt }).IsEqualTo(two);
            var resume = query with { Cursor = second.Cursor };
            http.DefaultRequestHeaders.Add("test-actor", "unauthorized");
            await DeniedAsync(client, resume);
            http.DefaultRequestHeaders.Remove("test-actor");
            await SeedRunsAsync(fixture, source, store, seed, 2);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, token);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync(token);
            await using var barrier = new NpgsqlCommand("LOCK TABLE bifrost_allocation.operations_run IN ACCESS EXCLUSIVE MODE", connection, tx);
            await barrier.ExecuteNonQueryAsync(token);
            var interrupted = client.SearchRunsAsync(resume, token);
            await using var blocked = source.CreateCommand("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))");
            PgParamBuilder.For(blocked.Parameters).Int(connection.ProcessID);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async ct => await blocked.ExecuteScalarAsync(ct) is true,
                TimeSpan.FromSeconds(30),
                token);
            child.Kill(entireProcessTree: true);
            await child.WaitForExitAsync(token);
            handler.RemoveReplica();
            await FencedCommit.CommitOnceAsync(tx, token);
            try
            {
                await interrupted;
                throw new InvalidOperationException("The interrupted server returned a page.");
            }
            catch (HttpRequestException error) when (error.StatusCode is null)
            {
                await Assert.That(child.HasExited).IsTrue();
            }

            var pages = new List<RunSearchPageV1> { first, second };
            while (pages[^1].Cursor is { } cursor)
            {
                pages.Add(await client.SearchRunsAsync(query with { Cursor = cursor }, token));
            }

            await Assert.That(pages.All(page => page.ObservedAt == first.ObservedAt)).IsTrue();
            await Assert.That(pages.SelectMany(page => page.Runs).Select(run => Guid.Parse(run.RunId)).ToArray())
                .IsEquivalentTo(known.Select(run => run.Id).ToArray());
            http.DefaultRequestHeaders.Add("test-deny", "1");
            await DeniedAsync(client, resume, HttpStatusCode.Forbidden);
        }
        finally
        {
            if (!child.HasExited) child.Kill(entireProcessTree: true);
            await child.WaitForExitAsync();
        }
    }

    private sealed record SearchHost(string Schema, string Tenant, byte[] Key);

    internal sealed class ReplicaBalancer(Uri first, Uri second) : DelegatingHandler(new HttpClientHandler())
    {
        private int counter;
        private bool removed;

        public void RemoveReplica() => this.removed = true;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var target = this.removed || Interlocked.Increment(ref this.counter) % 2 == 1 ? first : second;
            request.RequestUri = new Uri(target, (request.RequestUri ?? throw new InvalidOperationException("Expected non-null value.")).PathAndQuery);
            return base.SendAsync(request, cancellationToken);
        }
    }
}
